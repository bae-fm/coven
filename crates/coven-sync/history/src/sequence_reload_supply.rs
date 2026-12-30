//! The floor as the start of a load that a slot requires (§16.5).
use super::{ReloadStart, SequenceHistory};
use crate::next_slot;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::{Audience, Slot};
use coven_sync_base::{
    PendingReason, PendingRecord, PendingSubject, Prerequisite, Refusal, SyncError,
};
use coven_sync_objects::{floor_object::FloorObject, history::History};
use std::collections::BTreeSet;

/// A floor that supplies a start to a load required by a slot, and what changes for
/// the member's audiences between the two.
pub struct FloorSupply<'a> {
    floor: &'a FloorObject,
    /// The slot that requires the load.
    slot: Slot,
    /// The slot the load goes on to: the floor's `at`, or `slot` when that is later.
    pub target: u64,
    /// The history through `target`.
    pub history: History,
    /// The audiences raised or reset after `slot`, and those that the member starts
    /// to read after it: nothing that the device has of them counts at `target`.
    pub replaced: BTreeSet<Audience>,
}

impl SequenceHistory {
    /// `floor` as a start for a load that `slot`, the last one in `history`, requires.
    pub async fn floor_supply<'a>(
        &self,
        floor: &'a FloorObject,
        history: &History,
        slot: Slot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<FloorSupply<'a>, SyncError> {
        let before = history.state.readable_audiences(&member.member());
        let target = floor.header.at.max(slot.get());
        let mut history = history.clone();
        let mut replaced = BTreeSet::new();
        if target > slot.get() {
            replaced = self.advance_history(&mut history, slot.get(), target, ring, member).await?;
        }
        self.authenticate_floor(floor, &history, ring, member).await?;
        // A circle made on the way with this member in it is one that no slot adds
        // them to.
        let after = history.state.readable_audiences(&member.member());
        replaced.extend(after.into_iter().filter(|audience| !before.contains(audience)));
        Ok(FloorSupply { floor, slot, target, history, replaced })
    }
}

impl FloorSupply<'_> {
    /// Whether the member reads `audience` at the target.
    pub fn reads(&self, audience: &Audience, member: &MemberIdentity) -> bool {
        coven_sync_base::effects::belongs(&self.history.state, audience, &member.member())
    }

    /// The start of `audience`, which the slot requires and whose newest snapshot up to
    /// the slot is `own`: `own` where it serves, or the floor's. None for a circle that
    /// the member leaves on the way, which has nothing left to load.
    pub async fn required(
        &self,
        sync: &SequenceHistory,
        audience: &Audience,
        own: Option<&SnapshotAnnouncement>,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<ReloadStart>, SyncError> {
        if !self.reads(audience, member) {
            return Ok(None);
        }
        if self.replaced.contains(audience) {
            return self.start(sync, audience, ring).await.map(Some);
        }
        if let Some(own) = own {
            if own.covers.saturating_add(1) >= self.floor.header.first.get() {
                return Ok(Some(ReloadStart::Stored(sync.select(own.clone(), ring, None).await?)));
            }
        }
        // A raise or reset is replaced only by a snapshot announced after it, which
        // covers it.
        let boundary = self.history.boundaries.iter().any(|coverage| {
            coverage.boundary.entry() == self.slot
                && coverage.boundary.snapshot().audience == *audience
        });
        if boundary && self.named(audience).is_none_or(|named| named.covers < self.slot.get()) {
            return Err(match own {
                Some(own) => coven_sync_base::write_object::damaged(
                    &sync.path(next_slot(own.covers)?),
                    Refusal::Parse { cause: None },
                ),
                None => SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Slot(self.slot),
                    PendingReason::Waits(Prerequisite::Reload(audience.clone())),
                ))),
            });
        }
        match (self.named(audience), own) {
            (None, Some(own)) => Err(coven_sync_base::write_object::damaged(
                &sync.path(next_slot(own.covers)?),
                Refusal::Parse { cause: None },
            )),
            _ => self.start(sync, audience, ring).await.map(Some),
        }
    }

    /// The floor's snapshot of `audience`, or an empty start. The floor names every
    /// audience that holds a part or a snapshot, so an unnamed circle holds nothing up to
    /// its `at` (§16.4).
    pub async fn start(
        &self,
        sync: &SequenceHistory,
        audience: &Audience,
        ring: &StoreKeyring,
    ) -> Result<ReloadStart, SyncError> {
        match self.named(audience) {
            Some(named) => Ok(ReloadStart::Stored(sync.select(named.clone(), ring, None).await?)),
            None => Ok(ReloadStart::Empty(audience.clone(), self.floor.header.at)),
        }
    }

    fn named(&self, audience: &Audience) -> Option<&SnapshotAnnouncement> {
        self.floor
            .announcements
            .iter()
            .filter_map(|original| self.history.announcements.get(&original.slot))
            .find(|announcement| announcement.snapshot.audience == *audience)
    }
}
