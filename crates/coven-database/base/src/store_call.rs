//! Coven's state for one call on a connection: this device, this build, the
//! transaction's constants and the test records. Coven makes one at the
//! start of each call and passes it beside the connection, so the constants
//! live as long as the call.

#[cfg(any(test, feature = "test-utils"))]
use crate::judgement::ChangeVerdict;
use crate::transaction_constants::TransactionConstants;
use crate::BuildId;
use coven_foundation::id_source::DeviceId;

/// Coven's state for one call on a connection, beside the connection.
pub struct StoreCall<'a> {
    /// This device, on the store's writer once it observes commits; none on
    /// every other connection.
    device: Option<DeviceId>,
    /// The build that opened the store, on the store's writer; none on every
    /// other connection, which saves and retries no pending record.
    build: Option<BuildId>,
    constants: TransactionConstants,
    /// The change the running transaction makes to the records it takes
    /// off this device's bytes, which a reset may undo (§17.11).
    reset_change: std::cell::Cell<Option<ResetChange>>,
    #[cfg_attr(
        not(any(test, feature = "test-utils")),
        expect(dead_code, reason = "only tests read what coven's work records")
    )]
    tests: &'a TestRecords,
}

/// What coven's tests read back of a store's work across calls: each queued
/// write's record and judgement, the merge's loads of each table, and the
/// counter coven counts its own work in. Coven's connections share one; in a
/// build without tests it holds nothing.
pub struct TestRecords {
    #[cfg(any(test, feature = "test-utils"))]
    work: std::sync::Mutex<Option<crate::work_counts::WorkCounter>>,
    /// The callback a test set, which a write calls at each of coven's and
    /// sqlive's write checkpoints it passes (`test_on_write_checkpoint`).
    #[cfg(any(test, feature = "test-utils"))]
    write_checkpoints: std::sync::Arc<std::sync::Mutex<Option<WriteCheckpoints>>>,
    /// Each queued write's record and judgement, also of a refused one, for
    /// tests of its classification.
    #[cfg(any(test, feature = "test-utils"))]
    judged: std::sync::Mutex<Vec<(coven_format::write::WriteRecord, crate::judgement::Judgement)>>,
    /// What this device decided last of each change it judged.
    #[cfg(any(test, feature = "test-utils"))]
    verdicts: std::sync::Mutex<
        std::collections::BTreeMap<coven_format::write_sources::ChangeId, ChangeVerdict>,
    >,
    #[cfg(any(test, feature = "test-utils"))]
    merge_loads: std::sync::Mutex<std::collections::BTreeMap<String, usize>>,
}

impl TestRecords {
    /// Records with nothing tracked yet.
    pub fn new() -> Self {
        Self {
            #[cfg(any(test, feature = "test-utils"))]
            work: std::sync::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            write_checkpoints: std::sync::Arc::default(),
            #[cfg(any(test, feature = "test-utils"))]
            judged: std::sync::Mutex::new(Vec::new()),
            #[cfg(any(test, feature = "test-utils"))]
            verdicts: std::sync::Mutex::default(),
            #[cfg(any(test, feature = "test-utils"))]
            merge_loads: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }

    /// Count coven's work in `counter` from now on.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn track_work(&self, counter: crate::work_counts::WorkCounter) {
        *coven_foundation::locks::lock_unpoisoned(&self.work) = Some(counter);
    }

    /// Add to coven's work count, when a test tracks it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_work(&self, update: impl FnOnce(&mut crate::work_counts::StoreWork)) {
        if let Some(counter) = coven_foundation::locks::lock_unpoisoned(&self.work).as_ref() {
            counter.record(update);
        }
    }

    /// Run `apply`, which applies a slot on this thread, counting the CPU
    /// time the thread uses for it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn timing_apply<R>(&self, apply: impl FnOnce() -> R) -> R {
        let before = coven_foundation::test_work::thread_cpu();
        let applied = apply();
        let used = coven_foundation::test_work::thread_cpu() - before;
        self.record_work(|work| work.apply_cpu += used);
        applied
    }

    /// Run `apply`, which applies a slot: a build without tests counts
    /// nothing.
    #[cfg(not(any(test, feature = "test-utils")))]
    pub fn timing_apply<R>(&self, apply: impl FnOnce() -> R) -> R {
        apply()
    }

    /// Call `callback` at each point a write on `writer` passes from now on:
    /// sqlive's as it commits, and coven's after.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_write_checkpoint(
        &self,
        writer: &crate::sqlite::StoreSql,
        callback: impl Fn(WriteCheckpoint) + Send + 'static,
    ) {
        *coven_foundation::locks::lock_unpoisoned(&self.write_checkpoints) =
            Some(Box::new(callback));
        let checkpoints = std::sync::Arc::clone(&self.write_checkpoints);
        writer.on_commit_point(move |point| {
            if let Some(callback) = coven_foundation::locks::lock_unpoisoned(&checkpoints).as_ref()
            {
                callback(point.into());
            }
        });
    }

    /// Tell the test's callback, if any, that a write passed `point`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_checkpoint(&self, point: WriteCheckpoint) {
        if let Some(callback) =
            coven_foundation::locks::lock_unpoisoned(&self.write_checkpoints).as_ref()
        {
            callback(point);
        }
    }
}

/// The callback a test sets, which a write calls with each write checkpoint
/// it passes. A callback that panics leaves the slot unchanged, so coven
/// takes the slot's lock even when that panic poisoned it.
#[cfg(any(test, feature = "test-utils"))]
pub type WriteCheckpoints = Box<dyn Fn(WriteCheckpoint) + Send>;

/// Run `run` with the state of one call on a connection that serves no open
/// store's calls: no device, no build, and test records of its own.
pub fn outside_store<R>(run: impl FnOnce(&StoreCall<'_>) -> R) -> R {
    run(&StoreCall::new(None, None, &TestRecords::new()))
}

impl<'a> StoreCall<'a> {
    /// The state of one call: this device and build, and the test records.
    pub fn new(device: Option<DeviceId>, build: Option<BuildId>, tests: &'a TestRecords) -> Self {
        Self {
            device,
            build,
            constants: TransactionConstants::default(),
            reset_change: std::cell::Cell::new(None),
            tests,
        }
    }

    /// The change the running transaction makes to the records it takes
    /// off this device's bytes, if it changes any.
    pub fn reset_change(&self) -> Option<ResetChange> {
        self.reset_change.get()
    }

    /// The running transaction is this device's write, or applies slots,
    /// or has ended (`None`).
    pub fn set_reset_change(&self, change: Option<ResetChange>) {
        self.reset_change.set(change);
    }

    /// The constants the running transaction read.
    pub fn constants(&self) -> &TransactionConstants {
        &self.constants
    }

    /// This device, on the store's writer once it observes commits.
    pub fn local_device(&self) -> Option<DeviceId> {
        self.device
    }

    /// The build that opened the store, which the calls that save or retry
    /// pending records run on the writer to read.
    pub fn build(&self) -> BuildId {
        self.build.expect("only a store's writer saves or retries pending records")
    }

    /// Add to coven's work count, when a test tracks it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_work(&self, update: impl FnOnce(&mut crate::work_counts::StoreWork)) {
        self.tests.record_work(update);
    }

    /// Tell the test's callback, if any, that a write passed `point`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_checkpoint(&self, point: WriteCheckpoint) {
        self.tests.write_checkpoint(point);
    }

    /// Call `callback` at each point a write on `writer` passes from now on.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_write_checkpoint(
        &self,
        writer: &crate::sqlite::StoreSql,
        callback: impl Fn(WriteCheckpoint) + Send + 'static,
    ) {
        self.tests.on_write_checkpoint(writer, callback);
    }

    /// The last queued write's record and judgement, also of a refused one.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn take_judged(
        &self,
    ) -> Option<(coven_format::write::WriteRecord, crate::judgement::Judgement)> {
        coven_foundation::locks::lock_unpoisoned(&self.tests.judged).pop()
    }

    /// Keep a write's record and judgement.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn judged(&self, judged: (coven_format::write::WriteRecord, crate::judgement::Judgement)) {
        coven_foundation::locks::lock_unpoisoned(&self.tests.judged).push(judged);
    }

    /// Keep what this device decided of `change`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn decided(&self, change: coven_format::write_sources::ChangeId, verdict: ChangeVerdict) {
        coven_foundation::locks::lock_unpoisoned(&self.tests.verdicts).insert(change, verdict);
    }

    /// What this device decided of `change` since the store opened.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn verdict(&self, change: &coven_format::write_sources::ChangeId) -> Option<ChangeVerdict> {
        coven_foundation::locks::lock_unpoisoned(&self.tests.verdicts).get(change).cloned()
    }

    /// Count one merge load of `table`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_merge_load(&self, table: &str) {
        *coven_foundation::locks::lock_unpoisoned(&self.tests.merge_loads)
            .entry(table.into())
            .or_default() += 1;
    }

    /// The merge's loads of each table so far.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn merge_loads(&self) -> std::collections::BTreeMap<String, usize> {
        coven_foundation::locks::lock_unpoisoned(&self.tests.merge_loads).clone()
    }
}

/// The change a transaction makes to the records it takes off this
/// device's bytes: this device's own write, by number, or the slot the
/// transaction applies through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetChange {
    /// This device's own write with this number.
    Write(u64),
    /// The slot this number names.
    Slot(u64),
}

#[cfg(any(test, feature = "test-utils"))]
/// Boundaries after a local write's durable commit, for process-crash tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteCheckpoint {
    /// Live queries have judged the write, before SQLite commits it.
    Judged,
    /// SQLite has committed, before notifying queries and sync.
    Committed,
    /// Commit observers have been notified.
    Observed,
    /// The write has released its staged-file reservations.
    StagingReleased,
    /// An obsolete file's bytes have been removed, after the writer that
    /// released them; its pending-removal row is about to be deleted.
    FileRemoved,
    /// The obsolete file's pending-removal row has been deleted.
    FileRemovalRecorded,
    /// Post-commit file cleanup has committed the deletion of those rows.
    Finished,
}

#[cfg(any(test, feature = "test-utils"))]
impl From<sqlive::CommitPoint> for WriteCheckpoint {
    fn from(point: sqlive::CommitPoint) -> Self {
        match point {
            sqlive::CommitPoint::Judged => Self::Judged,
            sqlive::CommitPoint::Committed => Self::Committed,
            sqlive::CommitPoint::Observed => Self::Observed,
        }
    }
}
