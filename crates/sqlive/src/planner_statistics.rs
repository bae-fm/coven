//! The query planner's statistics while a database stays open
//! (SPEC.md section 10).
//!
//! sqlive gathers the statistics as a writable database opens and as it closes
//! (`optimize`, sqlite_settings.rs). A table can fill from empty within one
//! session, as a library's first scan fills its candidates, and SQLite
//! would plan every statement on it without statistics until the next open.
//! So each time the writer's commits have changed [`CHECKED_CHANGES`] rows
//! since the last check, they wake a thread of the database's own (upkeep.rs),
//! which asks SQLite, on a connection of its own, which tables
//! `PRAGMA optimize` would analyze: one whose size changed tenfold since its
//! statistics, or one with an index that has none. A table it names that
//! holds fewer than `SMALL_TABLE` rows would keep none, so only a larger one
//! starts a run, which gathers the statistics as an open does.
//!
//! The thread holds the writer through the check and the run. Each takes
//! SQLite's write lock, the check too: `PRAGMA optimize` begins a write when
//! it looks at two tables or more, though it analyzes none. SQLite refuses at
//! once a transaction that has read and then asks for that lock while another
//! connection holds it.

use crate::authorization::{Policy, PolicyError};
use crate::connection::HostSql;
use crate::database::Connections;
use crate::upkeep::{Upkeep, UpkeepThread, Wake};
use panic_as_error::locks::lock_unpoisoned;
use std::cell::Cell;
use std::sync::{Arc, Mutex, Weak};

/// The rows the writer's commits change between two checks. A check took
/// about 80 µs on a coven store of four 20,000-row tables beside coven's own,
/// under 0.1 µs for each row changed since the last; and a table has
/// statistics within this many changed rows of reaching the size that
/// calls for them.
pub(crate) const CHECKED_CHANGES: u64 = 1_000;

/// The upkeep of the planner's statistics of a database.
pub(crate) struct PlannerStatistics<P: Policy> {
    /// The thread's own connection, held through each check and run, opened
    /// at its first wake.
    connection: crate::lazy_connection::LazyConnection<P>,
    /// The writer, held only during a check and its run, so the database's
    /// close can take it back once the thread stops.
    writer: Weak<Mutex<HostSql<P>>>,
    /// Where a test hears of each run, told once it committed.
    #[cfg(any(test, feature = "test-utils"))]
    runs: Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
}

impl<P: Policy> UpkeepThread<PlannerStatistics<P>> {
    /// Keep the planner's statistics of `writer`'s database from its commits
    /// on, on a writable connection of its own to the same database, set up
    /// as the database's other connections are, which the first wake opens
    /// through `connections`, failing `handle` if a check or run fails.
    pub(crate) fn start(
        connections: Arc<Connections<P>>,
        leave_checkpoints: bool,
        writer: &Arc<Mutex<HostSql<P>>>,
        handle: crate::Handle<P::Failure>,
    ) -> Result<Self, PolicyError<P>> {
        let statistics = Self::spawn(
            PlannerStatistics {
                connection: crate::lazy_connection::LazyConnection::new(
                    connections,
                    crate::lazy_connection::Role::Statistics { leave_checkpoints },
                ),
                writer: Arc::downgrade(writer),
                #[cfg(any(test, feature = "test-utils"))]
                runs: Mutex::new(None),
            },
            handle,
        )?;
        {
            let mut writer = lock_unpoisoned(writer);
            let wake = ChangeWake::new(statistics.wake(), &writer);
            writer.signal_changes(wake);
        }
        Ok(statistics)
    }

    /// Stop, after any check or run in progress, and close the connection.
    pub(crate) fn stop(self) -> Result<(), PolicyError<P>> {
        self.join().connection.close()
    }
}

impl<P: Policy> Upkeep for PlannerStatistics<P> {
    type Policy = P;

    const THREAD: &'static str = "sqlive planner statistics";

    /// One wake's check, and the run it calls for. A database whose open failed
    /// may let its writer go before the thread stops; there is then nothing
    /// to keep statistics for.
    fn run(&self) -> Result<(), PolicyError<P>> {
        self.connection.with(|connection| {
            let Some(writer) = self.writer.upgrade() else {
                return Ok(());
            };
            let mut writer = lock_unpoisoned(&writer);
            if !connection.statistics_wanted()? {
                return Ok(());
            }
            // The run moves the schema cookie without changing a table, so
            // the writer keeps the shapes it read: the next write reads none.
            writer.keeping_table_shapes(|| connection.gather_statistics_for_every_connection())?;
            drop(writer);
            tracing::debug!("gathered the planner's statistics");
            #[cfg(any(test, feature = "test-utils"))]
            self.report();
            Ok(())
        })
    }

    fn failure(error: PolicyError<P>) -> crate::EngineFailure<P::Failure, P::Refusal> {
        crate::EngineFailure::Statistics(error)
    }
}

impl<P: Policy> PlannerStatistics<P> {
    /// Tell a test that asked of each run.
    #[cfg(any(test, feature = "test-utils"))]
    fn report(&self) {
        if let Some(runs) = lock_unpoisoned(&self.runs).as_ref() {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a test that stopped listening has no use for it"
            )]
            let _ = runs.send(());
        }
    }
}

/// Wakes the statistics thread from the writer's commits, once they have
/// changed [`CHECKED_CHANGES`] rows since the last wake.
pub(crate) struct ChangeWake {
    wake: Wake,
    /// The writer's count of changed rows at the last wake.
    woken_at: Cell<u64>,
}

impl ChangeWake {
    fn new<P: Policy>(wake: Wake, writer: &HostSql<P>) -> Self {
        Self { wake, woken_at: Cell::new(writer.changed_rows()) }
    }

    /// The writer committed, having changed `changed` rows since it opened.
    pub(crate) fn committed(&self, changed: u64) {
        if changed.saturating_sub(self.woken_at.get()) >= CHECKED_CHANGES {
            self.woken_at.set(changed);
            self.wake.wake();
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl<P: Policy> UpkeepThread<PlannerStatistics<P>> {
    /// Return a receiver that gets a message after each later run commits.
    pub(crate) fn report_runs(&self) -> tokio::sync::mpsc::UnboundedReceiver<()> {
        let (runs, reported) = tokio::sync::mpsc::unbounded_channel();
        *lock_unpoisoned(&self.upkeep().runs) = Some(runs);
        reported
    }

    /// Replace every table's statistics with those of its rows now, after any
    /// check or run in progress. A run keeps a table's earlier statistics
    /// until its size changes tenfold, judged by the counts its connection
    /// read, so what it leaves depends on the runs before it. This one starts
    /// with none, on a connection that has read none.
    pub(crate) fn replace(&self) -> Result<(), PolicyError<P>> {
        let statistics = self.upkeep();
        let writer = statistics.writer.upgrade().expect("the database is open");
        statistics.connection.with(|connection| {
            let _writes = lock_unpoisoned(&writer);
            connection.delete_statistics()
        })?;
        statistics.connection.reopen()?;
        statistics.connection.with(|connection| {
            lock_unpoisoned(&writer)
                .keeping_table_shapes(|| connection.gather_statistics_for_every_connection())
        })
    }

    /// Pass the thread's connection to `visit`, after any check or run in
    /// progress.
    pub(crate) fn with_connection(&self, visit: impl FnOnce(&HostSql<P>)) {
        self.upkeep().connection.visit(visit);
    }
}

#[cfg(test)]
impl<P: Policy> UpkeepThread<PlannerStatistics<P>> {
    /// Run one wake on the calling thread, running `step` between the steps of
    /// each statement its connection runs.
    pub(crate) fn run_with_steps(
        &self,
        step: impl FnMut() + Send + 'static,
    ) -> Result<(), PolicyError<P>> {
        self.upkeep().connection.with(|connection| {
            connection.between_steps(step);
            Ok(())
        })?;
        self.upkeep().run()
    }
}

#[cfg(test)]
#[path = "planner_statistics_tests.rs"]
mod tests;
