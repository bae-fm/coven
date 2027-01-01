//! The installation's actual progress, shared with transfer workers.

use crate::{DeviceIdEvidence, PendingRecord, SyncError, SyncFailure};
use coven_database::{DeviceStop, PassMove, Removal, ToldStop};
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::{
    ComputerStop, ComputerStopKind, ObjectPath, PublicationGate, StorageError, StorageFailure,
};
use std::collections::BTreeSet;
use std::sync::Mutex;
use tokio::sync::watch;

/// Current sync activity. Reaching the read end says nothing about pending files.
#[derive(Clone, Debug)]
pub enum SequenceStatus {
    /// No pass has established this session's applied end.
    Opening,
    /// The pass reached the read end at this slot.
    Synced {
        /// Last applied slot.
        through: u64,
    },
    /// A required slot prevents all later reading, reloading and sending.
    Blocked(Box<PendingRecord>),
    /// This installation cannot resume from its current identity.
    Stopped(SyncFailure),
}

/// Hears each change of this installation's sync activity (`SequenceState::watch`).
pub struct SequenceStatusWatch(watch::Receiver<SequenceStatus>);

impl SequenceStatusWatch {
    /// Resolves at the next change; an error once the sequence state is gone.
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.0.changed().await
    }
}

/// Hears what the running pass moves: each time the last thing it moved
/// changes between a slot it read that it hadn't and one it claimed
/// (`SequenceState::pass_begins`).
pub struct PassMoves(watch::Receiver<Option<PassMove>>);

impl PassMoves {
    /// Resolves with what the pass moved, at each move the loop hasn't heard.
    /// The loop waiting holds the sequence state the pass moves.
    pub async fn moved(&mut self) -> PassMove {
        loop {
            self.0.changed().await.expect("the sequence state outlives its pass");
            if let Some(moved) = *self.0.borrow_and_update() {
                return moved;
            }
        }
    }
}

/// A provider check's object while permitted (`SequenceState::permit_provider_check`):
/// removes it when dropped, a dropped future included.
#[must_use = "dropping the permit ends it at once"]
pub struct ProviderCheckPermit<'a> {
    checks: &'a Mutex<BTreeSet<ObjectPath>>,
    path: &'a ObjectPath,
}

impl Drop for ProviderCheckPermit<'_> {
    fn drop(&mut self) {
        lock_unpoisoned(self.checks).remove(self.path);
    }
}

/// The sync loop's report and the ask for a pass that it has not read.
struct LoopOwes {
    owes: Option<std::sync::Arc<crate::PassOwes>>,
    /// Whether another part of the sync asked for a pass that the loop has
    /// not read: the wake itself, whatever the count of asks.
    asked: bool,
}

/// Shared state of this open installation. It carries no time-based permission.
pub struct SequenceState {
    status: watch::Sender<SequenceStatus>,
    /// What the running pass moved last, a slot it read that it hadn't or one
    /// it claimed: what the sync state shows as syncing (§19.1).
    moving: watch::Sender<Option<PassMove>>,
    registered: Mutex<bool>,
    /// What the current sync loop owes (the last one to register) and
    /// whether the loop's wake is asked and unread. They sit under one lock
    /// because the loop reads the ask and plans in one step.
    owes: Mutex<LoopOwes>,
    /// Tells the loop that `owes.asked` may be set. A stored permit with the
    /// ask already read wakes the loop for nothing.
    wake: tokio::sync::Notify,
    /// The intervals apps hold for idle passes, across connections.
    often: crate::sync_often::SyncOften,
    /// Fresh objects a storage setup's provider check writes while it runs,
    /// which a connection may publish whatever the sync state (§20.8, E5).
    checks: Mutex<BTreeSet<ObjectPath>>,
}

impl SequenceState {
    /// Start before a read pass has established the local binding.
    pub fn new() -> Self {
        Self {
            status: watch::channel(SequenceStatus::Opening).0,
            moving: watch::channel(None).0,
            registered: Mutex::new(false),
            owes: Mutex::new(LoopOwes { owes: None, asked: false }),
            wake: tokio::sync::Notify::new(),
            often: crate::sync_often::SyncOften::new(),
            checks: Mutex::new(BTreeSet::new()),
        }
    }
    /// Permit the provider check's own object until the permit drops, however
    /// the check ends.
    pub fn permit_provider_check<'a>(&'a self, path: &'a ObjectPath) -> ProviderCheckPermit<'a> {
        lock_unpoisoned(&self.checks).insert(path.clone());
        ProviderCheckPermit { checks: &self.checks, path }
    }
    /// The sync activity now: progress, or what blocks or stopped it.
    pub fn status(&self) -> SequenceStatus {
        self.status.borrow().clone()
    }
    /// Hear each change of the sync activity, for work that waits until sync
    /// allows it.
    pub fn watch(&self) -> SequenceStatusWatch {
        SequenceStatusWatch(self.status.subscribe())
    }
    /// Observe progress and blocked causes, for a test to wait on.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn subscribe(&self) -> watch::Receiver<SequenceStatus> {
        self.status.subscribe()
    }
    /// A pass begins, having moved nothing yet: hear its moves.
    pub fn pass_begins(&self) -> PassMoves {
        self.moving.send_replace(None);
        PassMoves(self.moving.subscribe())
    }
    /// The running pass read a slot it hadn't, or claimed one.
    pub fn moved(&self, moved: PassMove) {
        self.moving.send_if_modified(|moving| moving.replace(moved) != Some(moved));
    }
    /// `owes` is what the sync loop that now serves this installation owes.
    pub fn register_loop(&self, owes: std::sync::Arc<crate::PassOwes>) {
        lock_unpoisoned(&self.owes).owes = Some(owes);
    }
    /// Whether a sync pass is owed or running: a write that the loop has not
    /// taken, a request for a pass that it has not read, or a pass it may
    /// begin now. False while sync is stopped or paused, and while a cooldown
    /// or a retry's backoff holds the pass.
    pub fn pass_owed(&self) -> bool {
        let state = lock_unpoisoned(&self.owes);
        state.owes.as_ref().is_some_and(|owes| owes.owed(state.asked))
    }
    /// Ask the running loop for a pass, retained until it waits.
    pub fn request_pass(&self) {
        lock_unpoisoned(&self.owes).asked = true;
        self.wake.notify_one();
    }
    /// The loop may have a pass requested for app work outside the database:
    /// it then calls `take_request`.
    pub async fn pass_requested(&self) {
        self.wake.notified().await;
    }
    /// The loop reads the ask for a pass and plans as `plan` says, in one
    /// step, so that an ask that comes meanwhile stays owed. Whether there
    /// was an ask: not when an earlier read already took it.
    pub fn take_request(&self, owes: &crate::PassOwes, plan: crate::LoopPlan) -> bool {
        let mut state = lock_unpoisoned(&self.owes);
        let asked = std::mem::take(&mut state.asked);
        if asked {
            owes.plan(plan);
        }
        asked
    }
    /// Run idle passes at most `interval` apart, instead of every 30
    /// seconds, or 5 minutes through a relay, until the guard drops. With several held, the shortest wins.
    /// Connection backoff and provider cooldowns still hold every pass.
    pub fn sync_often(&self, interval: std::time::Duration) -> crate::SyncOftenGuard {
        self.often.hold(interval)
    }
    /// The wait between idle passes, and its changes.
    pub fn idle_interval(&self) -> crate::HeldIntervals {
        self.often.subscribe()
    }
    /// Publish `status` as the sequence sync's status.
    pub fn set(&self, status: SequenceStatus) {
        self.status.send_replace(status);
    }
    /// Record whether this device is registered with the store.
    pub fn registered(&self, registered: bool) {
        *lock_unpoisoned(&self.registered) = registered;
    }
    /// Whether files may sync: the status is synced and this device is registered.
    pub fn files_allowed(&self) -> bool {
        matches!(&*self.status.borrow(), SequenceStatus::Synced { .. })
            && *lock_unpoisoned(&self.registered)
    }
    /// Return the error the status calls for, or nothing while synced.
    pub fn check(&self) -> Result<(), SyncError> {
        match &*self.status.borrow() {
            SequenceStatus::Synced { .. } => Ok(()),
            SequenceStatus::Blocked(record) => Err(SyncError::Pending(record.clone())),
            SequenceStatus::Stopped(SyncFailure::DeviceIdInUse(evidence)) => {
                Err(SyncError::DeviceIdInUse(*evidence))
            }
            SequenceStatus::Stopped(SyncFailure::Removed(removal)) => {
                Err(SyncError::Removed(*removal))
            }
            SequenceStatus::Stopped(SyncFailure::MemberKeysReplaced { member, by }) => {
                Err(SyncError::MemberKeysReplaced { member: *member, by: by.clone() })
            }
            SequenceStatus::Stopped(failure) => Err(SyncError::Failed {
                failure: crate::LocalFailure::Operation,
                source: std::sync::Arc::new(failure.clone()),
            }),
            SequenceStatus::Opening => Err(StorageFailure::CatchUpRequired.into()),
        }
    }
    /// Set the status to the stop that the computer that keeps the store told
    /// this device of `member`, and return its error. The stop's slot is one
    /// that this device has not applied (§14.1).
    pub fn stop_told(
        &self,
        told: ToldStop,
        member: coven_foundation::id_source::MemberId,
    ) -> SyncError {
        match told.stop {
            DeviceStop::Removed(removal) => {
                self.set(SequenceStatus::Stopped(SyncFailure::Removed(removal)));
                SyncError::Removed(removal)
            }
            DeviceStop::Replaced | DeviceStop::Copied => self.stop_copy(DeviceIdEvidence::Replaced),
            DeviceStop::MemberKeysReplaced => {
                self.set(SequenceStatus::Stopped(SyncFailure::MemberKeysReplaced {
                    member,
                    by: None,
                }));
                SyncError::MemberKeysReplaced { member, by: None }
            }
        }
    }
    /// Set the status to stopped because another copy uses this device's id, and return that error.
    pub fn stop_copy(&self, evidence: DeviceIdEvidence) -> SyncError {
        self.set(SequenceStatus::Stopped(SyncFailure::DeviceIdInUse(evidence)));
        SyncError::DeviceIdInUse(evidence)
    }
}

/// What stopped this device, and the slot that did, as the computer that keeps
/// the store answers `stop`.
pub fn told_stop(stop: ComputerStop) -> ToldStop {
    ToldStop {
        stop: match stop.kind {
            ComputerStopKind::DeviceRemoved => DeviceStop::Removed(Removal::Device),
            ComputerStopKind::MemberRemoved => DeviceStop::Removed(Removal::Member),
            ComputerStopKind::DeviceReplaced => DeviceStop::Replaced,
            ComputerStopKind::MemberKeysReplaced { .. } => DeviceStop::MemberKeysReplaced,
        },
        slot: stop.slot.into(),
    }
}

impl PublicationGate for SequenceState {
    fn check(&self, path: &ObjectPath) -> Result<(), StorageError> {
        if lock_unpoisoned(&self.checks).contains(path) {
            return Ok(());
        }
        // A join request is the bootstrap step before any sequence state
        // exists; the stuck-device rule governs only sequence-derived sends.
        if path.join_request_invite().is_some() {
            return Ok(());
        }
        if self.check().is_err()
            || (path.object_id().is_some() && !*lock_unpoisoned(&self.registered))
        {
            Err(StorageFailure::CatchUpRequired.into())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
#[path = "sequence_state_tests.rs"]
mod tests;
