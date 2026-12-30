//! Test-only accounting shared by a database's writer and readers. The
//! connections count the work SQLite does for them, and coven counts its own
//! work beside it; a test reads the two together.

use coven_foundation::locks::lock_unpoisoned;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Local database work observed at its execution boundaries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkCounts {
    /// Successful acquisitions of the writer connection, including read-only work.
    pub writer_holds: usize,
    /// Successful durable transaction commits, including unchanged transactions.
    pub commits: usize,
    /// Snapshot bodies the loader parsed, for loading, verification or
    /// file-reference checks.
    pub snapshot_reads: usize,
    /// Rows whose published state an applied slot kept or put back beside
    /// this device's unsent writes (§6.2).
    pub published_rows: usize,
    /// Rows a removal view evaluated: its present rows staged, with their
    /// CHECKs, unique values and references read (§9.3).
    pub evaluated_rows: usize,
    /// Reads of what a transaction can't change: the schema version, SQLite's
    /// schema cookie, and synced columns' and foreign keys' registered ids.
    pub constant_reads: usize,
    /// The CPU time that the threads applying slots used inside those calls,
    /// whatever ran on them: `coven_foundation::test_work::thread_cpu`'s
    /// unit.
    pub apply_cpu: u64,
    /// SQLite virtual machine steps the app's statements ran in `query` and
    /// `query_row`, in reads, live queries' runs, writes and migrations.
    pub app_read_steps: usize,
    /// The app's statements that return rows, run in `query` and `query_row`,
    /// one per run.
    pub app_read_statements: usize,
    /// SQLite virtual machine steps the app's statements ran in `execute` and
    /// `execute_batch`, triggers' included, in writes and migrations.
    pub app_write_steps: usize,
    /// Steps of coven's lookups judging whether a write changed rows a live
    /// query joins: each asks whether a partner row in its scope holds a
    /// changed row's value (§4).
    pub lookup_steps: usize,
    /// Footprints built for live queries' statements: what each statement
    /// lets its live query narrow (§4).
    pub footprints_built: usize,
    /// How much of their statements those plans read, all together.
    pub footprint_size: sqlive::FootprintSize,
    /// How long building those plans took, all together.
    pub footprint_time: std::time::Duration,
}

/// The work coven counts beside its connections'.
#[derive(Clone, Copy, Debug, Default)]
pub struct StoreWork {
    /// Writer holds taken.
    pub writer_holds: usize,
    /// Snapshot bodies parsed.
    pub snapshot_reads: usize,
    /// Rows whose published state an applied slot kept or put back.
    pub published_rows: usize,
    /// Rows a removal view evaluated.
    pub evaluated_rows: usize,
    /// CPU time of the threads applying slots.
    pub apply_cpu: u64,
    /// Reads of the schema version and of synced columns' and foreign
    /// keys' registered ids.
    pub(crate) constant_reads: usize,
}

/// Injected counter; clones observe the same database, never other test databases.
#[derive(Clone)]
pub struct WorkCounter {
    connections: sqlive::ConnectionWorkCounter,
    store: Arc<Mutex<StoreWork>>,
}

impl WorkCounter {
    /// A counter no database has counted on yet, for a test to give one.
    pub fn new() -> Self {
        Self {
            connections: sqlive::ConnectionWorkCounter::new(),
            store: Arc::new(Mutex::new(StoreWork::default())),
        }
    }

    /// Start another measurement after the preceding work has completed. The
    /// count of each write's work goes on (`take_writes`).
    pub fn take(&self) -> WorkCounts {
        let connections = self.connections.take();
        let store = std::mem::take(&mut *lock_unpoisoned(&self.store));
        WorkCounts {
            writer_holds: store.writer_holds,
            commits: connections.commits,
            snapshot_reads: store.snapshot_reads,
            published_rows: store.published_rows,
            evaluated_rows: store.evaluated_rows,
            constant_reads: store.constant_reads + connections.cookie_reads,
            apply_cpu: store.apply_cpu,
            app_read_steps: connections.app_read_steps,
            app_read_statements: connections.app_read_statements,
            app_write_steps: connections.app_write_steps,
            lookup_steps: connections.lookup_steps,
            footprints_built: connections.footprints_built,
            footprint_size: connections.footprint_size,
            footprint_time: connections.footprint_time,
        }
    }

    /// The work of each write that the app ran to its end with `execute`,
    /// `query` or `query_row` since the last take of the writes, by its SQL,
    /// starting that count again. The other counts go on.
    pub fn take_writes(&self) -> BTreeMap<String, sqlive::WriteWork> {
        self.connections.take_writes()
    }

    /// Have `connection` count its work here from now on.
    pub fn track(&self, connection: &crate::sqlite::StoreSql) {
        connection.test_track_work(self.connections.clone());
    }

    /// Count work coven did beside its connections.
    pub fn record(&self, update: impl FnOnce(&mut StoreWork)) {
        update(&mut lock_unpoisoned(&self.store));
    }
}
