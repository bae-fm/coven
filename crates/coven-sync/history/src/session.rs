//! What one installation has applied of the sequence, behind the lock that
//! serializes every read and write of it (§5, §12.1).

use crate::sequence_history::stuck_key_scan::StuckScan;
use crate::SequenceHistory;
use coven_foundation::id_source::KeyId;
use coven_merge::Slot;
use coven_storage::StoredObject;
use coven_sync_base::PendingRecord;
use coven_sync_objects::{
    floor_object::FloorObject,
    history::History,
    snapshot_object::{Naming, RoutedKey},
};
use std::sync::Arc;

/// What the scans for this member's store keys keep while they haven't given
/// their caller the keys it needs: how far they got together with what they
/// read on the way. A position without what was read before it answers
/// wrongly (§13.1). None of the floor's copies is kept: each scan reads the
/// floor again.
#[derive(Clone)]
pub struct CopyScan {
    /// The next slot to inspect.
    pub next: Slot,
    /// The sealing key of the newest floor read, or while no floor has been
    /// read, that of the first slot read.
    pub sealed_with: Option<KeyId>,
    /// What the slots' copies say of this member.
    pub naming: Naming,
    /// The store and circle keys the slots' copies opened.
    pub opened: Vec<RoutedKey>,
}

impl CopyScan {
    /// Nothing read yet.
    fn unread() -> Self {
        Self { next: Slot::FIRST, sealed_with: None, naming: Naming::default(), opened: Vec::new() }
    }
}

/// The applied history and the position and records that belong to it. Its
/// fields are private: a facet reads the history, the slot applied and the
/// floor, and each write is a named method here.
pub struct Session {
    history: Arc<History>,
    through: u64,
    /// The last slot a claim of this device found taken, or 0 before any.
    claimed_taken: u64,
    floor: Option<FloorObject>,
    /// The floor revision `read_forward` last authenticated. Reading it back
    /// unchanged needs no second check: the history through its `at`, which
    /// the check reads, never changes once applied.
    checked_floor: Option<StoredObject>,
    blocked: Option<PendingRecord>,
    /// What a member without store keys has read in search of its copies.
    copy_scan: CopyScan,
    /// How far the scan for the circle key a stuck slot waits on got, while
    /// this owner is open (§5.4, §12.1).
    stuck_scan: Option<StuckScan>,
    /// Committed originals wait for store keys before their history is
    /// reconstructed: custody held none when this owner opened.
    locked: bool,
}

impl Session {
    /// The session of an owner that has applied `history` through `through`.
    pub fn new(
        history: History,
        through: u64,
        blocked: Option<PendingRecord>,
        locked: bool,
    ) -> Self {
        Self {
            history: Arc::new(history),
            through,
            claimed_taken: 0,
            floor: None,
            checked_floor: None,
            blocked,
            copy_scan: CopyScan::unread(),
            stuck_scan: None,
            locked,
        }
    }

    /// The history applied, and the first slot that its floor keeps, as the
    /// installation publishes them.
    pub(crate) fn published(&self) -> (Arc<History>, u64) {
        let first = self.floor.as_ref().map_or(1, |floor| floor.header.first.get());
        (self.history.clone(), first)
    }

    /// The history applied through [`Self::through`].
    pub fn history(&self) -> &History {
        &self.history
    }

    /// The last slot applied.
    pub fn through(&self) -> u64 {
        self.through
    }

    /// Whether a claimed slot found taken has not applied. Reading and
    /// applying it are the pass's work, so a pass's failure that leaves it so
    /// is no operation's: the pass fails with it (§11.4).
    pub fn claim_unapplied(&self) -> bool {
        self.claimed_taken > self.through
    }

    /// The floor the last read found, if one was loaded.
    pub fn floor(&self) -> Option<&FloorObject> {
        self.floor.as_ref()
    }

    /// The floor revision `read_forward` last authenticated.
    pub fn checked_floor(&self) -> Option<&StoredObject> {
        self.checked_floor.as_ref()
    }

    /// The record of the slot the sequence is stopped at, if it is.
    pub fn blocked(&self) -> Option<&PendingRecord> {
        self.blocked.as_ref()
    }

    /// What the scan for store keys has read.
    pub fn copy_scan(&self) -> &CopyScan {
        &self.copy_scan
    }

    /// How far the scan for a stuck slot's circle key got.
    pub fn stuck_scan(&self) -> Option<StuckScan> {
        self.stuck_scan
    }

    /// Whether committed originals still wait for store keys.
    pub fn locked(&self) -> bool {
        self.locked
    }

    /// A claim's `slot` is taken, by this device's entry or another's: the
    /// create answered so, a read found it occupied, or the floor passed it.
    pub fn found_claim_taken(&mut self, slot: Slot) {
        self.claimed_taken = self.claimed_taken.max(slot.get());
    }

    /// The applied history, for a test that stages a state the slots never
    /// applied.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn history_mut(&mut self) -> &mut History {
        Arc::make_mut(&mut self.history)
    }

    /// `object` is the floor revision a read authenticated.
    pub fn checked(&mut self, object: StoredObject) {
        self.checked_floor = Some(object);
    }

    /// The sequence stopped at the slot `record` names.
    pub fn stopped_at(&mut self, record: PendingRecord) {
        self.blocked = Some(record);
    }

    /// The sequence is no longer stopped at a slot.
    pub fn resumed(&mut self) {
        self.blocked = None;
    }

    /// The scan for store keys starts no earlier than `slot`. What it has
    /// read stays kept.
    pub fn scan_from(&mut self, slot: Slot) {
        self.copy_scan.next = self.copy_scan.next.max(slot);
    }

    /// A scan for store keys ended without the keys its caller needs, having
    /// read `scan`.
    pub fn keep_copy_scan(&mut self, scan: CopyScan) {
        self.copy_scan = scan;
    }

    /// This member got another pair: what the scan for store keys read, it
    /// read for the pairs held before.
    pub fn drop_copy_scan(&mut self) {
        self.copy_scan = CopyScan::unread();
    }

    /// The scan for a stuck slot's circle key got as far as `scan` says.
    pub fn stuck_scan_at(&mut self, scan: StuckScan) {
        self.stuck_scan = Some(scan);
    }
}

/// Each change of the history and the floor, which the installation's owner
/// makes so that the server of the computer that keeps the store reads it at
/// once (§20.2).
impl SequenceHistory {
    /// A slot applied: `history` is the history through slot `through`.
    pub fn applied(&self, session: &mut Session, history: History, through: u64) {
        session.history = Arc::new(history);
        session.through = through;
        self.publish(session);
    }

    /// A reload installed `history` through `through` and the floor it read.
    pub fn reloaded(
        &self,
        session: &mut Session,
        history: History,
        through: u64,
        floor: Option<FloorObject>,
    ) {
        session.floor = floor;
        self.applied(session, history, through);
    }

    /// The announcements at `slots` are forgotten, as their original slots
    /// go.
    pub fn forgot(&self, session: &mut Session, slots: &std::collections::BTreeSet<Slot>) {
        Arc::make_mut(&mut session.history).forget(slots);
        self.publish(session);
    }

    /// The floor the reads found, or none.
    pub fn found_floor(&self, session: &mut Session, floor: Option<FloorObject>) {
        session.floor = floor;
        self.publish(session);
    }

    /// Store keys came into custody: `history` is the one reconstructed from
    /// the committed originals.
    pub fn unlocked(&self, session: &mut Session, history: History) {
        session.history = Arc::new(history);
        session.locked = false;
        self.publish(session);
    }
}
