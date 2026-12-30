//! A connection's transactions that end by rolling back: a read of one
//! snapshot, and checks whose scratch writes are discarded.

use super::HostSql;
use crate::authorization::Policy;
use crate::authorization::PolicyError;

impl<P: Policy> HostSql<P> {
    /// A one-shot read of one snapshot. Nothing runs it again, so it records
    /// nothing of what it reads, and narrows nothing (SPEC.md section 3).
    pub fn read_snapshot<F, R, E>(&self, read: F) -> Result<R, E>
    where
        F: FnOnce(&Self) -> Result<R, E>,
        E: From<PolicyError<P>>,
    {
        self.read_transaction(|| {
            let _reading = self.authorization.reading();
            read(self)
        })
    }

    /// Run `read` in a read transaction, which rolls back however `read`
    /// ends.
    pub fn read_transaction<R, E: From<PolicyError<P>>>(
        &self,
        read: impl FnOnce() -> Result<R, E>,
    ) -> Result<R, E> {
        self.batch("BEGIN DEFERRED")?;
        let mut guard = SqlTransaction { database: self, active: true };
        // A read runs no DDL.
        let cookie = self.keep_schema_cookie();
        // BEGIN alone does not fix a WAL snapshot. Pin it before invoking a
        // consumer that can wait while a writer commits. Reading the schema
        // table also brings this connection's copy of the schema, and the
        // planner's statistics SQLite loads with it, up to the snapshot's,
        // before the read prepares a statement. No commit runs between the
        // pin and taking the host tables' rows, so the read sees both as of
        // one moment (`snapshot_rows.rs`).
        let result = (|| {
            {
                let _ordered = self.commit_order.reading();
                self.query_row("SELECT count(*) FROM main.sqlite_schema", [], |r| {
                    r.get::<_, i64>(0)
                })?;
                self.take_host_rows();
            }
            read()
        })();
        drop(cookie);
        guard.active = false;
        match self.roll_back() {
            Ok(()) => result,
            // A failed read keeps its own cause; the handle now refuses calls.
            Err(rollback) => Err(match result {
                Ok(_) => crate::Error::from(rollback).into(),
                Err(error) => {
                    tracing::error!(%rollback, "ending a failed read's snapshot failed");
                    error
                }
            }),
        }
    }

    /// Run checks that write scratch state, such as temporary tables, in a
    /// transaction that always rolls back, so nothing they write is kept or
    /// observed. It takes no write lock until something writes the main schema.
    pub fn discarded_transaction<T, E: crate::RollbackJoin<P::Failure, P::Refusal>>(
        &self,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.batch("BEGIN DEFERRED")?;
        let mut guard = SqlTransaction { database: self, active: true };
        let result = run(self);
        guard.active = false;
        match self.roll_back() {
            Ok(()) => result,
            Err(rollback) => Err(match result {
                Ok(_) => E::from(crate::Error::from(rollback)),
                Err(error) => error.with_rollback(rollback),
            }),
        }
    }

    /// Run `run` in a savepoint of the open transaction, which rolls back
    /// however `run` ends, so nothing `run` changes is kept, its changes of
    /// the schema included. The transaction goes on, unless `run` ended it.
    pub fn discarded_savepoint<T, E: From<PolicyError<P>>>(
        &self,
        run: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.require_transaction()?;
        self.batch("SAVEPOINT _sqlive_discarded")?;
        let result = run(self);
        if !self.connection.is_autocommit() {
            self.forget_schema_cookie();
            // A savepoint left open would commit what `run` changed.
            self.rolled_back_unless_done(|| {
                self.batch("ROLLBACK TO _sqlive_discarded; RELEASE _sqlive_discarded")
            })?;
        } else if result.is_ok() {
            return Err(crate::Error::TransactionEnded.into());
        }
        result
    }

    /// Run `change`, which leaves the open write transaction unfit to commit
    /// until it succeeds. When it fails or panics, the transaction rolls back,
    /// so a caller that drops the failure has none to commit.
    pub(super) fn rolled_back_unless_done<T, E>(
        &self,
        change: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let mut guard = SqlTransaction { database: self, active: true };
        let result = change();
        guard.active = result.is_err();
        result
    }

    /// Roll back the open transaction unless SQLite already ended it. When
    /// ROLLBACK fails, this connection may still be inside the transaction: a
    /// writer would treat its uncommitted changes as committed and a reader
    /// would keep reading its old snapshot, so the handle refuses every later
    /// call until the host opens the database again (SPEC.md section 2).
    pub(super) fn roll_back(&self) -> rusqlite::Result<()> {
        self.forget_host_rows();
        if self.connection.is_autocommit() {
            return Ok(());
        }
        let result = {
            let _scope = self.authorization.internal();
            self.connection.execute_batch("ROLLBACK")
        };
        if result.is_err() {
            if let Some(serving) = &self.serving {
                serving.handle.fail_engine(crate::EngineFailure::Rollback);
            }
        }
        result
    }
}

/// A read, a discarded transaction or a discarded savepoint, rolled back with
/// the transaction if its callback panics, or a write's while its tables lack
/// their indexes or triggers, rolled back unless they come back
/// (`rolled_back_unless_done`).
struct SqlTransaction<'a, P: Policy> {
    database: &'a HostSql<P>,
    active: bool,
}

// Still active while a callback's panic unwinds, when a second panic would
// abort the process, or as a fill fails. The panic or the failure propagates;
// a failed rollback is logged and fails the handle, so every later call
// reports it.
impl<P: Policy> Drop for SqlTransaction<'_, P> {
    fn drop(&mut self) {
        if self.active {
            if let Err(rollback) = self.database.roll_back() {
                tracing::error!(%rollback, "rolling back a failed or panicking transaction failed");
            }
        }
    }
}
