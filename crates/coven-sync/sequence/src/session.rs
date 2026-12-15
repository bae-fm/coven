//! What one installation has applied of the sequence, behind the lock that
//! serializes every read and write of it (§5, §12.1).

use crate::sequence_sync::stuck_key_scan::StuckScan;
use coven_merge::Slot;
use coven_storage::StoredObject;
use coven_sync_base::PendingRecord;
use coven_sync_objects::{floor_object::FloorObject, history::History};

/// The applied history and the position and records that belong to it. Its
/// fields are private: a facet reads the history, the slot applied and the
/// floor, and each write is a named method here.
pub(crate) struct Session {
    history: History,
    through: u64,
    floor: Option<FloorObject>,
    /// The floor revision `read_forward` last authenticated. Reading it back
    /// unchanged needs no second check: the history through its `at`, which
    /// the check reads, never changes once applied.
    checked_floor: Option<StoredObject>,
    blocked: Option<PendingRecord>,
    /// The next slot a member without store keys inspects for its copies.
    scanned: Slot,
    /// How far the scan for the circle key a stuck slot waits on got, while
    /// this owner is open (§5.4, §12.1).
    stuck_scan: Option<StuckScan>,
    /// Committed originals wait for store keys before their history is
    /// reconstructed: custody held none when this owner opened.
    locked: bool,
}

impl Session {
    /// The session of an owner that has applied `history` through `through`.
    pub(crate) fn new(
        history: History,
        through: u64,
        blocked: Option<PendingRecord>,
        locked: bool,
    ) -> Self {
        Self {
            history,
            through,
            floor: None,
            checked_floor: None,
            blocked,
            scanned: Slot::FIRST,
            stuck_scan: None,
            locked,
        }
    }

    /// The history applied through [`Self::through`].
    pub(crate) fn history(&self) -> &History {
        &self.history
    }

    /// The last slot applied.
    pub(crate) fn through(&self) -> u64 {
        self.through
    }

    /// The floor the last read found, if one was loaded.
    pub(crate) fn floor(&self) -> Option<&FloorObject> {
        self.floor.as_ref()
    }

    /// The floor revision `read_forward` last authenticated.
    pub(crate) fn checked_floor(&self) -> Option<&StoredObject> {
        self.checked_floor.as_ref()
    }

    /// The record of the slot the sequence is stopped at, if it is.
    pub(crate) fn blocked(&self) -> Option<&PendingRecord> {
        self.blocked.as_ref()
    }

    /// The next slot the scan for store keys inspects.
    pub(crate) fn scanned(&self) -> Slot {
        self.scanned
    }

    /// How far the scan for a stuck slot's circle key got.
    pub(crate) fn stuck_scan(&self) -> Option<StuckScan> {
        self.stuck_scan
    }

    /// Whether committed originals still wait for store keys.
    pub(crate) fn locked(&self) -> bool {
        self.locked
    }

    /// A slot applied: `history` is the history through slot `through`.
    pub(crate) fn applied(&mut self, history: History, through: u64) {
        self.history = history;
        self.through = through;
    }

    /// A reload installed `history` through `through` and the floor it read.
    pub(crate) fn reloaded(&mut self, history: History, through: u64, floor: Option<FloorObject>) {
        self.applied(history, through);
        self.floor = floor;
    }

    /// The applied history, for a test that stages a state the slots never
    /// applied.
    #[cfg(test)]
    pub(crate) fn history_mut(&mut self) -> &mut History {
        &mut self.history
    }

    /// The announcements at `slots` are forgotten, as their original slots
    /// go.
    pub(crate) fn forgot(&mut self, slots: &std::collections::BTreeSet<Slot>) {
        self.history.forget(slots);
    }

    /// The floor the reads found, or none.
    pub(crate) fn found_floor(&mut self, floor: Option<FloorObject>) {
        self.floor = floor;
    }

    /// `object` is the floor revision a read authenticated.
    pub(crate) fn checked(&mut self, object: StoredObject) {
        self.checked_floor = Some(object);
    }

    /// The sequence stopped at the slot `record` names.
    pub(crate) fn stopped_at(&mut self, record: PendingRecord) {
        self.blocked = Some(record);
    }

    /// The sequence is no longer stopped at a slot.
    pub(crate) fn resumed(&mut self) {
        self.blocked = None;
    }

    /// Store keys came into custody: `history` is the one reconstructed from
    /// the committed originals.
    pub(crate) fn unlocked(&mut self, history: History) {
        self.history = history;
        self.locked = false;
    }

    /// The scan for store keys starts no earlier than `slot`.
    pub(crate) fn scan_from(&mut self, slot: Slot) {
        self.scanned = self.scanned.max(slot);
    }

    /// The scan for store keys got as far as `slot`.
    pub(crate) fn scanned_to(&mut self, slot: Slot) {
        self.scanned = slot;
    }

    /// The scan for a stuck slot's circle key got as far as `scan` says.
    pub(crate) fn stuck_scan_at(&mut self, scan: StuckScan) {
        self.stuck_scan = Some(scan);
    }
}
