//! What observes the changes of a transaction on the writer.

use super::write_transaction::{HostEdit, WriteTransaction};
use super::{stream_capture, HostSql};
use crate::authorization::HostError;
use crate::authorization::Policy;
use crate::authorization::PolicyError;
use crate::change_capture::KeptColumns;
use crate::net_changes::Captured;
use crate::UnrecordedTables;

impl<P: Policy> HostSql<P> {
    /// Run `run` with a session if this writer observes its commits.
    pub(super) fn with_change_capture<T, E: From<PolicyError<P>>>(
        &self,
        run: impl FnOnce(Option<ChangeCapture<'_, P>>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.with_observation(|observation| {
            let capture =
                observation.map(|(handle, _)| ChangeCapture::begin(self, handle)).transpose()?;
            run(capture)
        })
    }

    /// Run `run` in a write transaction, whose failures are `E`: a failed
    /// rollback joins the run's own error.
    pub fn transaction<T, E: crate::RollbackJoin<P::Failure, P::Refusal>>(
        &mut self,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.transaction_captured(false, None, run)
    }

    /// Run `run` in a write transaction, as [`Self::transaction`] does, and
    /// change rows of the host tables with `edit` in its commit: every read
    /// sees both or neither, and each live query that either could change
    /// runs again once. `edit` runs after `run`, whose statements read the
    /// rows as the transaction began. When the transaction rolls back, the
    /// rows stay as they were. Panics on a connection whose setup registered
    /// no host tables.
    pub fn transaction_with_host_rows<T, E: crate::RollbackJoin<P::Failure, P::Refusal>>(
        &mut self,
        run: impl FnOnce(&Self) -> Result<T, E>,
        edit: impl FnOnce(&mut crate::HostRows<'_>),
    ) -> Result<T, E> {
        self.transaction_captured(false, Some(Box::new(edit)), run)
    }

    /// Run a streamed write and bound what its capture keeps for live queries.
    pub fn stream_transaction<T, E: crate::RollbackJoin<P::Failure, P::Refusal>>(
        &mut self,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.transaction_captured(true, None, run)
    }

    fn transaction_captured<T, E: crate::RollbackJoin<P::Failure, P::Refusal>>(
        &mut self,
        streaming: bool,
        edit: Option<HostEdit<'_>>,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut transaction = WriteTransaction::begin(self, streaming)?;
        // A pre-update hook records a streamed transaction. For other writes,
        // a writer that observes commits uses a session for the whole write.
        let stream =
            streaming.then(|| stream_capture::StreamCapture::begin(&mut transaction)).transpose();
        let outcome = stream.map_err(E::from).and_then(|stream| {
            transaction.within(|database| match stream {
                Some(stream) => run_observed(database, Observing::Stream(stream), run),
                None => database.with_change_capture(|capture| {
                    let observing = match capture {
                        Some(session) => Observing::Session(session),
                        None => Observing::Nothing,
                    };
                    run_observed(database, observing, run)
                }),
            })
        });
        transaction.commit_with_host_rows(outcome, edit)
    }
}

/// What records a write transaction's changes for live queries.
enum Observing<'a, P: Policy> {
    Stream(stream_capture::StreamCapture),
    Session(ChangeCapture<'a, P>),
    Nothing,
}

fn run_observed<P: Policy, T, E: From<PolicyError<P>>>(
    database: &HostSql<P>,
    observing: Observing<'_, P>,
    run: impl FnOnce(&HostSql<P>) -> Result<T, E>,
) -> Result<(T, Captured), E> {
    let result = run(database)?;
    database.require_transaction()?;
    let changes = match observing {
        Observing::Session(mut session) => session.take_changes()?,
        Observing::Stream(stream) => match stream.changes() {
            stream_capture::StreamChanges::Rows(rows) => rows,
            stream_capture::StreamChanges::Tables(tables) => {
                crate::change_capture::table_changes(database, tables)?
            }
        },
        Observing::Nothing => Captured::default(),
    };
    Ok((result, changes))
}

// rusqlite does not expose the session ROWID option. Keep raw handles here,
// inside the SQLite owner; the borrow prevents the connection outliving capture.
pub(super) struct ChangeCapture<'a, P: Policy> {
    session: *mut rusqlite::ffi::sqlite3_session,
    database: &'a HostSql<P>,
    /// The session's filter reads the handle's unrecorded tables through a
    /// pointer, so the capture borrows the handle until it deletes the session.
    handle: &'a crate::Handle<P::Failure>,
}

impl<'a, P: Policy> ChangeCapture<'a, P> {
    /// Begins recording the transaction's changes. A table with no primary
    /// key refuses the capture, since a session can't tell its rows apart
    /// (`table_shapes.rs`).
    fn begin(
        database: &'a HostSql<P>,
        handle: &'a crate::Handle<P::Failure>,
    ) -> Result<Self, PolicyError<P>> {
        database.table_shapes()?;
        let mut session = std::ptr::null_mut();
        // SAFETY: the borrowed owner retains its connection until this guard drops.
        sqlite_ok(unsafe {
            rusqlite::ffi::sqlite3session_create(
                database.connection.handle(),
                c"main".as_ptr(),
                &mut session,
            )
        })?;
        let capture = Self { session, database, handle };
        // SAFETY: the filter reads only its table name and its context, the
        // handle's unrecorded tables, which outlive the session; null attaches
        // every current and subsequently created main table the filter admits.
        unsafe {
            rusqlite::ffi::sqlite3session_table_filter(
                session,
                Some(recorded_table),
                std::sync::Arc::as_ptr(handle.unrecorded()).cast_mut().cast(),
            );
        }
        sqlite_ok(unsafe { rusqlite::ffi::sqlite3session_attach(session, std::ptr::null()) })?;
        Ok(capture)
    }

    pub(super) fn take_changes(&mut self) -> Result<Captured, PolicyError<P>> {
        let _scope = self.database.authorization.internal();
        let copied = self.changeset()?;
        let kept = self.kept_columns();
        let changes = crate::change_capture::changes(self.database, &copied, &kept)?;
        Ok(changes)
    }

    pub(super) fn kept_columns(&self) -> KeptColumns {
        self.handle.kept_columns()
    }
}

impl<P: Policy> ChangeCapture<'_, P> {
    /// The session's changeset so far, inside the transaction it captures.
    fn changeset(&mut self) -> Result<Vec<u8>, PolicyError<P>> {
        self.database.require_transaction()?;
        let mut length = 0;
        let mut bytes = std::ptr::null_mut();
        // SAFETY: this guard exclusively owns the live session; SQLite allocates
        // the result, which we copy then free even when reporting a failure.
        let result = unsafe {
            rusqlite::ffi::sqlite3session_changeset(self.session, &mut length, &mut bytes)
        };
        let copied = if result == rusqlite::ffi::SQLITE_OK && length > 0 {
            // SAFETY: successful changeset generation returned length initialized bytes.
            unsafe { std::slice::from_raw_parts(bytes.cast::<u8>(), length as usize) }.to_vec()
        } else {
            Vec::new()
        };
        // SAFETY: SQLite allocated this buffer and sqlite3_free accepts null.
        unsafe { rusqlite::ffi::sqlite3_free(bytes) };
        sqlite_ok(result)?;
        Ok(copied)
    }
}

impl<P: Policy> Drop for ChangeCapture<'_, P> {
    fn drop(&mut self) {
        // SAFETY: the guard owns this session and still borrows its live connection.
        unsafe { rusqlite::ffi::sqlite3session_delete(self.session) };
    }
}

/// The session records changes only to the tables a live query can read.
unsafe extern "C" fn recorded_table(
    unrecorded: *mut std::ffi::c_void,
    table: *const std::ffi::c_char,
) -> std::ffi::c_int {
    // SAFETY: the context is the `UnrecordedTables` the capture holds, which
    // outlives its session.
    let unrecorded = unsafe { &*unrecorded.cast::<UnrecordedTables>() };
    // SAFETY: SQLite passes the table's NUL-terminated name for this call.
    let table = unsafe { std::ffi::CStr::from_ptr(table) };
    table.to_str().map_or(1, |name| {
        // Dropping an index deletes its statistics, which aren't data.
        std::ffi::c_int::from(
            name != crate::sqlite_settings::STATISTICS_TABLE && unrecorded.recorded(name),
        )
    })
}

fn sqlite_ok<F: HostError, R: HostError>(code: std::ffi::c_int) -> Result<(), crate::Error<F, R>> {
    if code == rusqlite::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None).into())
    }
}

#[cfg(test)]
#[path = "transaction_capture_tests.rs"]
mod tests;
