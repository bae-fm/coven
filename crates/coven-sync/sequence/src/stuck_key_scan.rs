//! The key scan's read of one slot, and the scan for the circle key a stuck
//! slot waits on (§5.4, §12.1).

use super::{next_slot, SequenceHistory, Session, SlotReads};
use coven_crypto::MemberIdentity;
use coven_format::{floor::OriginalSlot, sealed_slot::SlotObjectPrefix};
use coven_foundation::id_source::{CircleId, KeyId};
use coven_merge::{Audience, Slot, SlotRange};
use coven_sync_base::{object_input::ObjectInput, SyncError};
use coven_sync_objects::{slot_object, snapshot_object::RoutedKey};

/// What the key scan reads of one slot.
pub(crate) struct ScannedSlot {
    pub(crate) prefix: SlotObjectPrefix,
    /// The slot's bytes, when one of its boxes is sealed to a pair this
    /// member holds.
    pub(crate) copy: Option<OriginalSlot>,
}

/// How far the scan for the circle key a stuck slot waits on got.
#[derive(Clone, Copy)]
pub(crate) struct StuckScan {
    /// The first slot the scan read: the one after the stop, or the floor's
    /// first kept slot once retention has deleted the stop.
    start: Slot,
    /// The circle key it waits on.
    key: KeyId,
    /// The next slot the scan reads.
    next: Slot,
}

impl SequenceHistory {
    /// Read what the key scan looks at in `slot`, whose bytes `input` holds:
    /// its clear prefix, and its whole bytes when a box in it, a key copy's
    /// or an admission's, is sealed to a pair this member holds (D9).
    pub(crate) async fn scan_slot(
        &self,
        input: ObjectInput,
        slot: Slot,
        member: &MemberIdentity,
    ) -> Result<ScannedSlot, SyncError> {
        let path = self.path(slot);
        let read = async {
            let prefix = slot_object::clear_prefix(input.local_bytes().await?, &path)?;
            let copy = if prefix.kind.boxes().any(|(_, copy)| copy.routing.held_by(member)) {
                let object = slot_object::read_exact(
                    &mut input.local_bytes().await?,
                    (input.object().size).min(coven_format::sequence::MAX_BOUNDED_SLOT as u64)
                        as usize,
                    &path,
                )?;
                Some(OriginalSlot { slot, object })
            } else {
                None
            };
            Ok::<_, SyncError>(ScannedSlot { prefix, copy })
        }
        .await;
        // The scan is done with the slot's bytes, read or refused: they stay
        // for the reader that applies the slot, but count against the input
        // budget only as bytes it may evict (§21.1).
        input.release().await?;
        read
    }

    /// Scan the slots from `start` for a copy of `circle`'s key `key`, sealed
    /// to this member's pair, which a stuck slot waits on: from the slot
    /// after the stop, or from the floor's first kept slot once retention has
    /// deleted it. A copy found comes with the slot that carries it.
    /// Reading in order never reaches a copy in a later slot, so this scan is
    /// what ends the wait. `hash` is the key's applied commitment: the copy's
    /// key is checked against it, so the key it gives is accepted at once
    /// (§5.4, §12.1).
    ///
    /// The scan reads each slot's clear prefix and applies nothing. It goes
    /// on from where an earlier scan for the same stop and key got, since
    /// slots never change. At a slot whose prefix is damaged, or whose copy of
    /// the key doesn't open or match, it stops without reading past it, and
    /// the next scan starts there. A failed read fails it.
    pub(crate) async fn scan_for_stuck_key(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        start: Slot,
        circle: CircleId,
        key: KeyId,
        hash: &[u8; 32],
    ) -> Result<Option<(Slot, RoutedKey)>, SyncError> {
        let started = self.clock.elapsed();
        let from = match session.stuck_scan() {
            Some(scan) if scan.start == start && scan.key == key => scan.next,
            _ => start,
        };
        let mut next = from;
        let mut reads = SlotReads::new(self, SlotRange::new(next, u64::MAX));
        let found = loop {
            let opened = async {
                let Some(input) = reads.next().await? else {
                    return Ok(None);
                };
                let read = self.scan_slot(input, next, member).await?;
                let wanted = read.prefix.kind.boxes().any(|(_, copy)| {
                    copy.routing.audience == Audience::Circle(circle) && copy.routing.key == key
                });
                let opened = match read.copy.filter(|_| wanted) {
                    Some(original) => coven_sync_objects::snapshot_object::routed(
                        &original,
                        self.store(),
                        member,
                    )?
                    .0
                    .into_iter()
                    .find(|opened| {
                        matches!(opened, RoutedKey::Circle(found)
                                    if found.circle() == circle && found.id() == key)
                    }),
                    None => None,
                };
                if let Some(opened) = &opened {
                    opened.check_hash(hash).map_err(|error| {
                        coven_sync_base::write_object::damaged(
                            &self.path(next),
                            coven_sync_base::Refusal::WrongIdentity {
                                cause: Some(std::sync::Arc::new(error)),
                            },
                        )
                    })?;
                }
                Ok::<_, SyncError>(Some(opened))
            }
            .await;
            match opened {
                // The end of the sequence.
                Ok(None) => break None,
                Ok(Some(opened)) => {
                    let at = next;
                    next = next_slot(next.get())?;
                    if let Some(opened) = opened {
                        break Some((at, opened));
                    }
                }
                Err(error @ SyncError::Damaged(_)) => {
                    tracing::warn!(
                        slot = next.get(),
                        "the scan for a stuck slot's circle key stops at a damaged slot: {error}"
                    );
                    break None;
                }
                Err(error) => {
                    session.stuck_scan_at(StuckScan { start, key, next });
                    return Err(error);
                }
            }
        };
        session.stuck_scan_at(StuckScan { start, key, next });
        tracing::info!(
            start = start.get(),
            found = found.is_some(),
            scanned_slots = next.get() - from.get(),
            time = ?(self.clock.elapsed() - started),
            "scanned ahead for the circle key a stuck slot needs"
        );
        Ok(found)
    }
}
