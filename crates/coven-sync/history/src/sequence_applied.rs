//! What the device applied at the slots that a floor, a load or a rebuild reads
//! again. A history that it takes goes on from that one, and otherwise it
//! refuses the object that differs (§16.4).

use crate::SequenceHistory;
use coven_format::{
    floor::OriginalSlot,
    path::ObjectPath,
    sealed_slot::{BoundedSlot, SlotKind},
};
use coven_merge::Slot;
use coven_sync_base::{
    object_input::{corrupted, ObjectInput},
    write_object::{checked, wrong_identity},
    SyncError,
};
use coven_sync_objects::slot_object;
use std::io::Read;

/// Whether histories are compared by a slot of `kind`: an admin entry, a raise
/// or reset among them, an admission or a key copy. A device doesn't keep a
/// refused announcement and forgets the others at its own times (§16.8), and it
/// keeps no original of a writes slot.
fn compared(kind: &SlotKind) -> bool {
    match kind {
        SlotKind::Admin | SlotKind::Admission { .. } | SlotKind::KeyCopy(_) => true,
        SlotKind::Writes | SlotKind::Announcement => false,
    }
}

/// The admin entries, admissions and key copies that the device applied, each
/// as the original it keeps.
pub(crate) struct AppliedOriginals {
    /// The device's applied slot.
    through: u64,
    /// Its compared originals through that slot, in slot order.
    originals: Vec<OriginalSlot>,
}

impl AppliedOriginals {
    /// The device's originals through slot `end`.
    fn up_to(&self, end: u64) -> &[OriginalSlot] {
        &self.originals[..self.originals.partition_point(|original| original.slot.get() <= end)]
    }

    /// Refuse the object at `path` unless `originals`, the history in a
    /// snapshot that covers the slots through `covers`, has through the applied
    /// slot exactly the device's originals through the lower of the two. A
    /// snapshot needs no second read: its digest shows that these are the
    /// announced bytes (§19.1).
    pub(crate) fn check_snapshot(
        &self,
        originals: &[OriginalSlot],
        covers: u64,
        path: &ObjectPath,
    ) -> Result<(), SyncError> {
        let mut theirs = Vec::new();
        for original in originals.iter().filter(|original| original.slot.get() <= self.through) {
            if compared(&checked(path, BoundedSlot::decode(&original.object))?.prefix.kind) {
                theirs.push(original);
            }
        }
        if !theirs.into_iter().eq(self.up_to(covers.min(self.through))) {
            return Err(wrong_identity(path));
        }
        Ok(())
    }

    /// Whether `input`, the slot `number` at `path` as this load read it, is
    /// what the device applied there; a slot past the applied one is. It
    /// compares the stored bytes, which needs no key: a replaced slot can be
    /// under a key, or by an author, that the device doesn't have.
    pub(crate) async fn continues(
        &self,
        number: Slot,
        input: &ObjectInput,
        path: &ObjectPath,
    ) -> Result<bool, SyncError> {
        if number.get() > self.through {
            return Ok(true);
        }
        match self.originals.binary_search_by_key(&number, |original| original.slot) {
            Ok(at) => {
                let ours = &self.originals[at].object;
                if input.object().size != ours.len() as u64 {
                    return Ok(false);
                }
                let mut theirs = Vec::with_capacity(ours.len());
                input.local_bytes().await?.read_to_end(&mut theirs).map_err(SyncError::disk)?;
                Ok(theirs == *ours)
            }
            // The device has no original there, so the slot isn't of a kind
            // that it compares. Opening it refuses one with no clear prefix.
            Err(_) => match slot_object::clear_prefix(input.local_bytes().await?, path) {
                Ok(prefix) => Ok(!compared(&prefix.kind)),
                Err(SyncError::Damaged(_)) => Ok(true),
                Err(error) => Err(error),
            },
        }
    }
}

impl SequenceHistory {
    /// What the device applied, to compare a history that it reads with.
    #[expect(
        clippy::map_err_ignore,
        reason = "an original that the device kept and can't decode is DamagedDatabase"
    )]
    pub(crate) async fn applied_originals(&self) -> Result<AppliedOriginals, SyncError> {
        // The applied slot first: a slot applied between the two reads is past it.
        let through = self.database.applied_slot().await?;
        let mut originals = Vec::new();
        for original in self.database.original_slots().await? {
            let slot = BoundedSlot::decode(&original.object)
                .map_err(|_| coven_database::DbError::DamagedDatabase)?;
            if original.slot.get() <= through && compared(&slot.prefix.kind) {
                originals.push(original);
            }
        }
        Ok(AppliedOriginals { through, originals })
    }

    /// The refusal of the slot at `path`, which `input` was read from and isn't
    /// what the device applied there (§16.4). The slot is read again, and the
    /// refusal stands only when that read returns the same bytes (§19.1): other
    /// bytes, or another object, fail with `Corrupted`. Whatever it returns,
    /// the device forgets its copies of the slots from `first`, the lowest
    /// that this load read: what replaced one slot in storage can have replaced
    /// others. A failure to forget them is the error returned here; the
    /// refusal, or the failure of the second read, is the value.
    pub(crate) async fn refuse_parted(
        &self,
        input: ObjectInput,
        path: &ObjectPath,
        first: Slot,
    ) -> Result<SyncError, SyncError> {
        let refused = match input.same_as_object_stored(self.storage.as_ref()).await {
            Ok(true) => wrong_identity(path),
            Ok(false) => corrupted(path),
            Err(error) => error.absent_at(path),
        };
        drop(input);
        match self.database.forget_slot_inputs_from(first).await {
            Ok(()) => Ok(refused),
            Err(cleanup) => Err(SyncError::cleanup(refused, cleanup.into())),
        }
    }
}
