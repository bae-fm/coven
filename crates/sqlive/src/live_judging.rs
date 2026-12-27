//! A connection's part in live queries' judging of writes (SPEC.md section 7):
//! a live query's run, which judges the writes that committed while it ran, a
//! write's judging before it commits, and the lookups both run in their own
//! transaction.

use super::HostSql;
use crate::authorization::Policy;
use crate::authorization::PolicyError;
use crate::{Judging, Lookups, NoAnswer, ReadSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

impl<P: Policy> HostSql<P> {
    /// A live query's run on one snapshot: each of `statements` in turn,
    /// whose rows go to `each` with the statement's place in the list. What
    /// the statements read goes to `judge` before the snapshot ends, which
    /// judges the writes that committed during the run by lookups in that
    /// snapshot (SPEC.md section 3). A schema with a table that has no
    /// primary key refuses the run. A run whose snapshot doesn't begin read
    /// nothing, and gives `judge` nothing.
    pub fn live_read(
        &self,
        judge: &mut dyn FnMut(ReadSet, &mut Lookups<'_>) -> rusqlite::Result<()>,
        statements: &[crate::LiveStatement<'_>],
        mut each: impl FnMut(usize, &rusqlite::Row<'_>) -> rusqlite::Result<()>,
    ) -> Result<(), PolicyError<P>> {
        self.read_transaction(|| {
            let _reading = self.authorization.live_reading();
            // A table with no primary key refuses the read before it starts.
            // The shapes are metadata, so the run doesn't record reading them.
            let shapes = self.authorization.unrecorded(|| self.table_shapes());
            let result = shapes.and_then(|_| {
                statements.iter().enumerate().try_for_each(|(index, statement)| {
                    self.live_rows(statement, |row| each(index, row))
                })
            });
            let reads = self.authorization.reads();
            let judged = judge(reads, &mut |judging| self.ask_judged(judging));
            result?;
            judged.map_err(crate::Error::from)?;
            Ok(())
        })
    }

    /// Judge a write's changes for every waiting live query, in the
    /// write's own transaction before it commits: a lookup reads the rows
    /// the write leaves (SPEC.md section 7).
    pub(super) fn judge(
        &self,
        handle: &crate::Handle<P::Failure>,
        changes: Vec<crate::RowChange>,
    ) -> Result<crate::Judged, PolicyError<P>> {
        let _reading = self.authorization.reading();
        let judged =
            handle.judge(changes, crate::committing(), &mut |judging| self.ask_judged(judging))?;
        #[cfg(any(test, feature = "test-utils"))]
        self.record_work(|work| work.judged_queries += judged.judgments());
        Ok(judged)
    }

    /// Judge `changes` to the host tables, which no write made, for every
    /// waiting live query, in a read transaction of this connection, and
    /// report them. A transaction or lookup that fails, or a panic, fails
    /// the handle: the rows have changed, so a live query left unjudged
    /// could miss the change.
    pub(crate) fn report_host_changes(&self, changes: Vec<crate::RowChange>) {
        let serving = self.serving.as_ref().expect("a judge's connection serves a handle");
        let handle = &serving.handle;
        let told =
            panic_as_error::caught_sync("tell the live queries of the host's changes", || {
                let judged: Result<crate::Judged, PolicyError<P>> = self.read_transaction(|| {
                    let _reading = self.authorization.reading();
                    Ok(handle.judge(changes, None, &mut |judging| self.ask_judged(judging))?)
                });
                match judged {
                    Ok(judged) => handle.commit(judged, None),
                    Err(error) => handle.fail_engine(crate::EngineFailure::HostJudge(error)),
                }
            });
        if let Err(bug) = told {
            handle.fail_with_bug(bug);
        }
    }

    /// Answer one question about a changed row, read in this connection's
    /// transaction, a write's own or a live query's run, as sqlive's own
    /// SQL, without recording its reads. A question reads what a statement
    /// the authorizer allowed reads, but it can name alone a table that
    /// statement reached only through a view, which the policy may refuse
    /// app SQL (SPEC.md section 7).
    fn ask_judged(&self, judging: Judging<'_>) -> Result<bool, NoAnswer> {
        self.authorization.unrecorded(|| self.ask(judging))
    }

    /// Answer one question about a changed row.
    fn ask(&self, judging: Judging<'_>) -> Result<bool, NoAnswer> {
        match judging {
            Judging::Partner(lookup, value) => {
                let (sql, parameters) = lookup.sql(value);
                self.run_limited(sql, &parameters)
            }
            // A question asked ahead of a lookup only spares it, so it fails
            // no write.
            Judging::First(lookup, value) => {
                let (sql, parameters) = lookup.sql(value);
                error_as_match(self.run_limited(sql, &parameters))
            }
            Judging::Row(sql, parameters) => error_as_match(self.run_limited(sql, parameters)),
        }
    }

    /// Whether `sql` finds a row. A question that runs past `LOOKUP_STEPS`
    /// stops with no answer (SPEC.md section 7).
    fn run_limited(&self, sql: &str, parameters: &[crate::SqlValue]) -> Result<bool, NoAnswer> {
        let mut statement = self.connection.prepare_cached(sql)?;
        for (index, value) in parameters.iter().enumerate() {
            statement.raw_bind_parameter(index + 1, value)?;
        }
        statement.reset_status(rusqlite::StatementStatus::VmStep);
        let outer = self.steps.arm(self.steps.every);
        let found = self.counting_steps(&mut statement, super::StepsOf::Lookup, |statement| {
            statement.raw_query().next().map(|row| row.is_some())
        });
        let stopped = self.steps.disarm(outer);
        match found {
            Err(rusqlite::Error::SqliteFailure(error, _))
                if error.code == rusqlite::ErrorCode::OperationInterrupted && stopped =>
            {
                #[cfg(any(test, feature = "test-utils"))]
                self.record_work(|work| work.stopped_questions += 1);
                Err(NoAnswer::Stopped)
            }
            found => found.map_err(NoAnswer::Failed),
        }
    }
}

/// What a question found, where an error SQLite gives for it, as for malformed
/// JSON a condition reads or an overflow, says nothing of whether the row
/// passes: it counts as a match.
fn error_as_match(found: Result<bool, NoAnswer>) -> Result<bool, NoAnswer> {
    match found {
        Err(NoAnswer::Failed(
            rusqlite::Error::SqliteFailure(..) | rusqlite::Error::SqlInputError { .. },
        )) => Ok(true),
        found => found,
    }
}

/// What stops a statement that runs past the steps it is armed with: a lookup
/// past `LOOKUP_STEPS`, or in a test an app's read past the steps the test
/// sets. The connection's progress handler, set once as it opens, runs every
/// `every` steps of any statement and interrupts one only while the limit is armed.
pub(super) struct StepLimit {
    every: usize,
    state: Arc<LimitState>,
}

struct LimitState {
    /// How many more times the handler runs before it interrupts the
    /// statement, or `UNARMED`.
    left: AtomicUsize,
    stopped: AtomicBool,
}

/// `LimitState::left` of the statement that an armed one runs inside, such as a
/// read whose rows the app maps with a read of its own.
#[must_use]
pub(super) struct OuterLimit(usize);

/// `LimitState::left` while no statement is limited.
const UNARMED: usize = usize::MAX;

impl StepLimit {
    pub(super) fn install(
        connection: &mut rusqlite::Connection,
        every: i32,
    ) -> rusqlite::Result<Self> {
        let state = Arc::new(LimitState {
            left: AtomicUsize::new(UNARMED),
            stopped: AtomicBool::new(false),
        });
        let handler = Arc::clone(&state);
        connection.progress_handler(
            every,
            Some(move || match handler.left.load(Ordering::Relaxed) {
                UNARMED => false,
                0 | 1 => {
                    handler.stopped.store(true, Ordering::Relaxed);
                    true
                }
                left => {
                    handler.left.store(left - 1, Ordering::Relaxed);
                    false
                }
            }),
        )?;
        let every = usize::try_from(every).expect("a limit's steps are positive");
        Ok(Self { every, state })
    }

    /// Stop the statement that runs next once it has run `steps` more, rounded
    /// up to a multiple of `every`. The statement's own count of steps starts
    /// at zero (`reset_status`), because SQLite calls the handler as that count
    /// passes each multiple of `every`. Returns the limit of the statement that
    /// this one runs inside, for `disarm`.
    pub(super) fn arm(&self, steps: usize) -> OuterLimit {
        self.state.stopped.store(false, Ordering::Relaxed);
        OuterLimit(self.state.left.swap(steps.div_ceil(self.every), Ordering::Relaxed))
    }

    /// Whether the statement armed since was stopped. The statement it ran
    /// inside, if one is limited, goes on with the limit it had.
    pub(super) fn disarm(&self, outer: OuterLimit) -> bool {
        self.state.left.store(outer.0, Ordering::Relaxed);
        self.state.stopped.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
#[path = "live_judging_tests.rs"]
mod tests;
