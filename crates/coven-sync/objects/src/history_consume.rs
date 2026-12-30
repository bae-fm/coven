//! Taking each slot of the sequence into history, in order (§10, §12, §16).

use super::{History, KeyCopy};
use crate::{
    chunk_reader::PartPlaintext,
    slot_object::{self, ReceivedSlot, SlotBody, SlotEnvelope},
    snapshot_object,
};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{AdminEffect, IncomingSlot, SlotContent};
use coven_format::{
    admin::StoreChange,
    sealed_slot::SlotKind,
    sequence::{Purpose, SlotFrame, SnapshotFile},
    snapshot_rows::{AdminSlot, KeptSlot},
};
use coven_foundation::id_source::StoreId;
use coven_merge::{Audience, Slot};
use coven_sync_base::{effects, write_object::damaged, OperationRejection, Refusal, SyncError};

impl History {
    /// The history the `kept` slots make, with the keys they route to `member` added to `ring`.
    pub fn restore(
        kept: &[KeptSlot],
        store: StoreId,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Self, SyncError> {
        Self::restore_while(kept, store, ring, member, |_, _| true)
    }

    /// `restore`, taking the slots in order until `go_on` refuses the
    /// history one has just made and the slot it consumed as.
    pub fn restore_while(
        kept: &[KeptSlot],
        store: StoreId,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        mut go_on: impl FnMut(
            &Self,
            &IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>,
        ) -> bool,
    ) -> Result<Self, SyncError> {
        for slot in kept {
            snapshot_object::open_routing(slot.original(), store, ring, member)?;
        }
        let mut history = Self::default();
        for slot in kept {
            let original = slot.original();
            let path = original.path(store);
            let received =
                slot_object::open_bounded(original.object.clone(), &path, ring, &history)?;
            let incoming = history.take_kept(slot, received, member.member())?;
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
        effect: &AdminEffect,
        member: &coven_foundation::id_source::MemberId,
    ) -> Option<Audience> {
        use coven_format::admin::StoreChange::{AddCircleMember, AdmitMember, RaiseSchema, Reset};
        match &effect.change {
            AdmitMember { .. }
                if self.state.store.is_some()
                    && !effects::belongs(&self.state, &Audience::Store, member)
                    && effects::belongs(&effect.state, &Audience::Store, member) =>
            {
                Some(Audience::Store)
            }
            RaiseSchema { .. } | Reset { .. } => effect
                .boundary
                .as_ref()
                .map(|boundary| boundary.snapshot().audience.clone())
                .filter(|audience| effects::belongs(&effect.state, audience, member)),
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
        effect: &mut AdminEffect,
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
                let judged = self.judge(&received, &change);
                let effect = self.take_judged(&received, judged, &member);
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

    /// Take `kept`, opened as `received`, into history with the answer that the
    /// devices gave it. Which announcements a device has forgotten can change
    /// what it would answer now for a raise, a reset or an announcement, so
    /// those take the stored answer. Another entry's answer follows from the
    /// entries before it, and a stored one that differs is damage.
    fn take_kept(
        &mut self,
        kept: &KeptSlot,
        received: ReceivedSlot,
        member: coven_foundation::id_source::MemberId,
    ) -> Result<IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>, SyncError> {
        let (received, body) = received.into_parts();
        let slot = received.slot();
        let damage = || damaged(&received.path, Refusal::Parse { cause: None });
        let SlotBody::Bounded { frame, original } = body else {
            return Err(damage());
        };
        let content = match (kept, frame) {
            (KeptSlot::Admin(AdminSlot { applied, .. }), SlotFrame::Admin(change)) => {
                let judged = match &change {
                    StoreChange::RaiseSchema { .. } | StoreChange::Reset { .. } if *applied => {
                        effects::change_effect(
                            &self.state,
                            &received.header,
                            slot,
                            &change,
                            &self.announcements,
                        )
                    }
                    StoreChange::RaiseSchema { .. } | StoreChange::Reset { .. } => Ok(None),
                    _ => self.judge(&received, &change),
                };
                if matches!(judged, Ok(Some(_))) != *applied {
                    return Err(damage());
                }
                let effect = self.take_judged(&received, judged, &member);
                SlotContent::Admin { original, effect }
            }
            (KeptSlot::KeyCopy(_), SlotFrame::KeyCopy) => {
                self.copies.extend(KeyCopy::all(&received.path, &received.prefix));
                SlotContent::KeyCopy(original)
            }
            (KeptSlot::Announcement(_), SlotFrame::Announcement(announcement)) => {
                self.announcements.insert(slot, announcement.clone());
                SlotContent::Announcement { original, accepted: Some(announcement) }
            }
            _ => return Err(damage()),
        };
        Ok(IncomingSlot { slot, header: received.header, digest: received.digest, content })
    }

    /// The effect of `received`'s entry `change` on this history.
    fn judge(
        &self,
        received: &SlotEnvelope,
        change: &StoreChange,
    ) -> Result<Option<AdminEffect>, OperationRejection> {
        match &received.prefix.kind {
            SlotKind::Admission { copies, own } => self.validate_admission(
                &received.header,
                received.slot(),
                change,
                copies,
                own.as_ref(),
            ),
            _ => self.validate(&received.header, received.slot(), change),
        }
    }

    /// Take the entry of `received` with its answer, and its copies. An
    /// admission's copies stand in history whether or not its entry counts: a
    /// refused one still disclosed them (§12.2).
    fn take_judged(
        &mut self,
        received: &SlotEnvelope,
        judged: Result<Option<AdminEffect>, OperationRejection>,
        member: &coven_foundation::id_source::MemberId,
    ) -> Option<AdminEffect> {
        let slot = received.slot();
        self.copies.extend(KeyCopy::all(&received.path, &received.prefix));
        match judged {
            Ok(mut effect) => {
                if let Some(effect) = &mut effect {
                    self.take_admin(slot, &received.header, effect, member);
                }
                effect
            }
            Err(reason) => {
                tracing::debug!(?slot, ?reason, "consumed refused administrative slot");
                None
            }
        }
    }

    /// Whether the announcement at `slot` counts. The file of a raise or a
    /// reset is the announcing device's own. Those of an ordinary snapshot
    /// cover each slot, and each is in the audience's newest usable
    /// announcement, or is the announcing device's and goes through the
    /// audience's last raise or reset (`SnapshotNames.fits`).
    pub fn announcement_allowed(
        &self,
        slot: Slot,
        header: &coven_format::sequence::SlotHeader,
        announcement: &coven_format::sequence::SnapshotAnnouncement,
    ) -> bool {
        if !effects::belongs(&self.state, &announcement.audience, &header.author)
            || !self.state.device_acts_for(&header.device, &header.author)
            || announcement.covers >= slot.get()
            || !announcement.complete()
        {
            return false;
        }
        let previous = self
            .announcements
            .values()
            .filter(|prior| prior.audience == announcement.audience)
            .map(|prior| prior.covers)
            .max();
        let boundary = self
            .last_boundary(&announcement.audience, u64::MAX)
            .map(|boundary| boundary.entry().get());
        let own = |file: &SnapshotFile| {
            file.device == header.device && boundary.is_none_or(|at| file.through >= at)
        };
        let fits = match announcement.prepared() {
            Some(file) => own(file),
            None => {
                let named = self
                    .newest_usable(&announcement.audience)
                    .map_or(&[][..], |(_, newest)| newest.files());
                announcement.files().iter().all(|file| named.contains(file) || own(file))
            }
        };
        // Covering the latest raise, the audience's version at the coverage
        // is its version now (§16.3).
        let reached = match announcement.purpose() {
            Purpose::Raise(version) => version,
            Purpose::Ordinary | Purpose::Reset => self.state.reached(&announcement.audience),
        };
        fits && previous.is_none_or(|covers| announcement.covers >= covers)
            && boundary.is_none_or(|at| announcement.covers >= at)
            && announcement.breaking_version <= reached
    }
}
