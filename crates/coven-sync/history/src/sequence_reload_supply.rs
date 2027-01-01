//! The floor as the start of a load that a slot requires (§16.5).
use super::{Advanced, ReloadStart, SequenceHistory};
use crate::next_slot;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::LoadStagings;
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::{Audience, Slot};
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, Prerequisite, SyncError};
use coven_sync_objects::{floor_object::FloorObject, history::History};
use std::collections::BTreeSet;

/// What asking the floor to supply a load's starts found.
pub(crate) enum Supplied<'a> {
    Supply(FloorSupply<'a>),
    /// Storage has no object at this slot, between the load's slot and the
    /// floor's `at`.
    Missing(Slot),
    /// The floor didn't check out against the history through its `at`.
    FloorFailed(SyncError),
}

/// A floor that supplies a start to a load required by a slot, and what changes for
/// the member's audiences between the two.
pub(crate) struct FloorSupply<'a> {
    floor: &'a FloorObject,
    /// The slot that requires the load.
    slot: Slot,
    /// The slot the load goes on to: the floor's `at`, or `slot` when that is later.
    pub(crate) target: u64,
    /// The history through `target`.
    pub(crate) history: History,
    /// The audiences raised or reset after `slot`, and those that the member starts
    /// to read after it: nothing that the device has of them counts at `target`.
    pub(crate) replaced: BTreeSet<Audience>,
}

impl SequenceHistory {
    /// `floor` as a start for a load that `slot`, the last one in `history`, requires.
    pub(crate) async fn floor_supply<'a>(
        &self,
        floor: &'a FloorObject,
        history: &History,
        slot: Slot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Supplied<'a>, SyncError> {
        let before = history.state.readable_audiences(&member.member());
        let target = floor.header.at.max(slot.get());
        let mut history = history.clone();
        let mut replaced = BTreeSet::new();
        if target > slot.get() {
            match self.advance_history(&mut history, None, slot.get(), target, ring, member).await?
            {
                Advanced::Read(reloads) => replaced = reloads,
                Advanced::Missing(slot) => return Ok(Supplied::Missing(slot)),
            }
        }
        if let Err(error) = self.authenticate_floor(floor, &history, ring, member).await {
            return Ok(Supplied::FloorFailed(error));
        }
        // A circle made on the way with this member in it is one that no slot adds
        // them to.
        let after = history.state.readable_audiences(&member.member());
        replaced.extend(after.into_iter().filter(|audience| !before.contains(audience)));
        Ok(Supplied::Supply(FloorSupply { floor, slot, target, history, replaced }))
    }
}

impl FloorSupply<'_> {
    /// Whether the member reads `audience` at the target.
    pub(crate) fn reads(&self, audience: &Audience, member: &MemberIdentity) -> bool {
        coven_sync_base::effects::belongs(&self.history.state, audience, &member.member())
    }

    /// The start of `audience`, which the slot requires and whose newest snapshot up to
    /// the slot is `own`: `own` where it serves, or the floor's. None for a circle that
    /// the member leaves on the way, which has nothing left to load. The inner error is
    /// a slot that the start needs and the floor deleted.
    pub(crate) async fn required(
        &self,
        sync: &SequenceHistory,
        load: &LoadStagings,
        audience: &Audience,
        own: Option<&SnapshotAnnouncement>,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Result<Option<ReloadStart>, Slot>, SyncError> {
        if !self.reads(audience, member) {
            return Ok(Ok(None));
        }
        if self.replaced.contains(audience) {
            return self.start(sync, load, audience, ring).await.map(|start| Ok(Some(start)));
        }
        if let Some(own) = own {
            if own.covers.saturating_add(1) >= self.floor.header.first.get() {
                let selected = sync.select(own.clone(), ring, load, None).await?;
                return Ok(Ok(Some(ReloadStart::Stored(selected))));
            }
        }
        // A raise or reset is replaced only by a snapshot announced after it, which
        // covers it.
        let boundary = self.history.boundaries.iter().any(|coverage| {
            coverage.boundary.entry() == self.slot
                && coverage.boundary.snapshot().audience == *audience
        });
        if boundary && self.named(audience).is_none_or(|named| named.covers < self.slot.get()) {
            return match own {
                Some(own) => Ok(Err(next_slot(own.covers)?)),
                None => Err(SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Slot(self.slot),
                    PendingReason::Waits(Prerequisite::Reload(audience.clone())),
                )))),
            };
        }
        match (self.named(audience), own) {
            (None, Some(own)) => Ok(Err(next_slot(own.covers)?)),
            _ => self.start(sync, load, audience, ring).await.map(|start| Ok(Some(start))),
        }
    }

    /// The floor's snapshot of `audience`, or an empty start. The floor names every
    /// audience that holds a part or a snapshot, so an unnamed circle holds nothing up to
    /// its `at` (§16.4).
    pub(crate) async fn start(
        &self,
        sync: &SequenceHistory,
        load: &LoadStagings,
        audience: &Audience,
        ring: &StoreKeyring,
    ) -> Result<ReloadStart, SyncError> {
        match self.named(audience) {
            Some(named) => {
                Ok(ReloadStart::Stored(sync.select(named.clone(), ring, load, None).await?))
            }
            None => Ok(ReloadStart::Empty(audience.clone(), self.floor.header.at)),
        }
    }

    fn named(&self, audience: &Audience) -> Option<&SnapshotAnnouncement> {
        self.floor
            .announcements
            .iter()
            .filter_map(|original| self.history.announcements.get(&original.slot))
            .find(|announcement| announcement.audience == *audience)
    }
}
