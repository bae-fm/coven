//! Taking each slot of the sequence into history, in order (§10, §12, §16).

use super::{History, KeyCopy};
use crate::{
    chunk_reader::PartPlaintext,
    slot_object::{self, ReceivedSlot, SlotBody},
    snapshot_object,
};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{IncomingSlot, SlotContent};
use coven_format::{
    floor::OriginalSlot,
    sealed_slot::SlotKind,
    sequence::{Purpose, SlotFrame},
};
use coven_foundation::id_source::StoreId;
use coven_merge::{Audience, Slot};
use coven_sync_base::SyncError;

impl History {
    /// The history the `originals` make, with the keys they route to `member` added to `ring`.
    pub fn restore(
        originals: &[OriginalSlot],
        store: StoreId,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Self, SyncError> {
        Self::restore_while(originals, store, ring, member, |_, _| true)
    }

    /// `restore`, consuming the originals in order until `go_on` refuses the
    /// history one has just made and the slot it consumed as.
    pub fn restore_while(
        originals: &[OriginalSlot],
        store: StoreId,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        mut go_on: impl FnMut(
            &Self,
            &IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>,
        ) -> bool,
    ) -> Result<Self, SyncError> {
        for original in originals {
            snapshot_object::open_routing(original, store, ring, member)?;
        }
        let mut history = Self::default();
        for original in originals {
            let path = original.path(store);
            let received =
                slot_object::open_bounded(original.object.clone(), &path, ring, &history)?;
            let incoming = history.consume(received, member.member());
            if !go_on(&history, &incoming) {
                break;
            }
        }
        history.acquire(ring, member)?;
        Ok(history)
    }

    /// The audience an admin change makes this member read anew: the store on
    /// the member's admission, the boundary's audience on a raise or reset, a
    /// circle the member is added to. One change names at most one.
    fn reload_of(
        &self,
        effect: &coven_database::AdminEffect,
        member: &coven_foundation::id_source::MemberId,
    ) -> Option<Audience> {
        use coven_format::admin::StoreChange::{AddCircleMember, AdmitMember, RaiseSchema, Reset};
        match &effect.change {
            AdmitMember { .. }
                if self.state.store.is_some()
                    && !coven_sync_base::effects::belongs(
                        &self.state,
                        &Audience::Store,
                        member,
                    )
                    && coven_sync_base::effects::belongs(
                        &effect.state,
                        &Audience::Store,
                        member,
                    ) =>
            {
                Some(Audience::Store)
            }
            RaiseSchema { .. } | Reset { .. } => effect
                .boundary
                .as_ref()
                .map(|boundary| boundary.snapshot().audience.clone())
                .filter(|audience| {
                    coven_sync_base::effects::belongs(&effect.state, audience, member)
                }),
            AddCircleMember { circle, .. }
                if self.state.circles.contains_key(circle)
                    && effect.state.readable_circles(member).contains(circle)
                    && !self.state.readable_circles(member).contains(circle) =>
            {
                Some(Audience::Circle(*circle))
            }
            _ => None,
        }
    }

    /// Take `effect`, admitted at `slot`, into history, and leave in it the
    /// state a device of `member` installs: history takes the effect's own
    /// state, and a device of the member a store's removal removes installs
    /// it keeping their circles (§14.1).
    pub(crate) fn take_admin(
        &mut self,
        slot: Slot,
        header: &coven_format::sequence::SlotHeader,
        effect: &mut coven_database::AdminEffect,
        member: &coven_foundation::id_source::MemberId,
    ) {
        effect.reload = self.reload_of(effect, member);
        let kept = coven_sync_base::circle_effects::KeptCircles::through(
            member,
            &effect.change,
            &self.state,
        );
        self.accept_admin(slot, header, effect);
        if let Some(kept) = kept {
            kept.install(&mut effect.state);
        }
    }

    /// Take a received slot into history and return it as the database applies it.
    pub fn consume(
        &mut self,
        received: ReceivedSlot,
        member: coven_foundation::id_source::MemberId,
    ) -> IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>> {
        let (received, body) = received.into_parts();
        let slot = received.slot();
        let content = match body {
            SlotBody::Writes { size, writes } => SlotContent::Writes { size, writes },
            SlotBody::Bounded { frame: SlotFrame::Admin(change), original } => {
                // An admission's copies stand in history whether or not its
                // entry counts: a refused one still disclosed them (§12.2).
                let validated = match &received.prefix.kind {
                    SlotKind::Admission { copies, own } => self.validate_admission(
                        &received.header,
                        slot,
                        &change,
                        copies,
                        own.as_ref(),
                    ),
                    _ => self.validate(&received.header, slot, &change),
                };
                self.copies.extend(KeyCopy::all(&received.path, &received.prefix));
                let effect = match validated {
                    Ok(mut effect) => {
                        if let Some(effect) = &mut effect {
                            self.take_admin(slot, &received.header, effect, &member);
                        }
                        effect
                    }
                    Err(reason) => {
                        tracing::debug!(?slot, ?reason, "consumed refused administrative slot");
                        None
                    }
                };
                SlotContent::Admin { original, effect }
            }
            SlotBody::Bounded { frame: SlotFrame::KeyCopy, original } => {
                self.copies.extend(KeyCopy::all(&received.path, &received.prefix));
                SlotContent::KeyCopy(original)
            }
            SlotBody::Bounded { frame: SlotFrame::Announcement(announcement), original } => {
                let accepted = if self.announcement_allowed(slot, &received.header, &announcement) {
                    self.announcements.insert(slot, announcement.clone());
                    Some(announcement)
                } else {
                    tracing::debug!(?slot, "consumed stale or unauthorized snapshot announcement");
                    None
                };
                SlotContent::Announcement { original, accepted }
            }
        };
        IncomingSlot { slot, header: received.header, digest: received.digest, content }
    }

    /// Whether the announcement at `slot` counts.
    pub fn announcement_allowed(
        &self,
        slot: Slot,
        header: &coven_format::sequence::SlotHeader,
        announcement: &coven_format::sequence::SnapshotAnnouncement,
    ) -> bool {
        if !coven_sync_base::effects::belongs(
            &self.state,
            &announcement.snapshot.audience,
            &header.author,
        ) || !self.state.device_acts_for(&header.device, &header.author)
            || announcement.snapshot.device != header.device
            || announcement.covers >= slot.get()
        {
            return false;
        }
        let previous = self
            .announcements
            .values()
            .filter(|prior| prior.snapshot.audience == announcement.snapshot.audience)
            .map(|prior| prior.covers)
            .max();
        let boundary = self
            .boundaries
            .iter()
            .filter(|prior| prior.boundary.snapshot().audience == announcement.snapshot.audience)
            .map(|prior| prior.boundary.entry().get())
            .max();
        // Covering the latest raise, the audience's version at the coverage
        // is its version now (§16.3).
        let reached = match announcement.purpose {
            Purpose::Raise(version) => version,
            Purpose::Ordinary | Purpose::Reset => {
                self.state.reached(&announcement.snapshot.audience)
            }
        };
        previous.is_none_or(|covers| announcement.covers >= covers)
            && boundary.is_none_or(|at| announcement.covers >= at)
            && announcement.breaking_version <= reached
    }
}
