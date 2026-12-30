//! What the device applied at the slots that a floor, a load or a rebuild reads
//! again. A history that it takes goes on from that one, and otherwise it
//! refuses the object that differs (§16.4).

use crate::{ReadFile, SequenceHistory, SnapshotContents};
use coven_format::{
    path::ObjectPath, sealed_slot::SlotKind, sequence::SnapshotFile, snapshot_rows::KeptSlot,
};
use coven_merge::Slot;
use coven_sync_base::{
    object_input::{corrupted, ObjectInput},
    write_object::wrong_identity,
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

/// Whether histories are compared by `kept`, as [`compared`] says of its kind.
fn compares(kept: &KeptSlot) -> bool {
    match kept {
        KeptSlot::Admin(_) | KeptSlot::KeyCopy(_) => true,
        KeptSlot::Announcement(_) => false,
    }
}

/// The admin entries, admissions and key copies that the device applied, as it
/// keeps them: the signed bytes, and whether an entry took effect.
pub(crate) struct AppliedSlots {
    /// The device's applied slot.
    through: u64,
    /// Its compared slots through that one, in slot order.
    kept: Vec<KeptSlot>,
}

impl AppliedSlots {
    /// The device's compared slots through slot `end`.
    fn up_to(&self, end: u64) -> &[KeptSlot] {
        &self.kept[..self.kept.partition_point(|kept| kept.original().slot.get() <= end)]
    }

    /// The first file of `snapshot` whose history doesn't have, of the slots
    /// through the applied one that the file is of, exactly the device's slots,
    /// with the same answers. A file needs no second read: its digest shows that
    /// these are the announced bytes (§19.1).
    pub(crate) fn differs<'a>(&self, snapshot: &'a SnapshotContents) -> Option<&'a ReadFile> {
        snapshot.files().iter().find(|read| !self.agrees(read.kept(), &read.file))
    }

    /// Refuse the first file of `snapshot` that [`Self::differs`] finds.
    pub(crate) fn check_snapshot(&self, snapshot: &SnapshotContents) -> Result<(), SyncError> {
        match self.differs(snapshot) {
            Some(read) => Err(wrong_identity(&read.path)),
            None => Ok(()),
        }
    }

    fn agrees(&self, kept: &[KeptSlot], file: &SnapshotFile) -> bool {
        let theirs =
            kept.iter().filter(|kept| kept.original().slot.get() <= self.through && compares(kept));
        let ours = self
            .up_to(file.through.min(self.through))
            .iter()
            .filter(|kept| kept.original().slot.get() > file.after);
        theirs.eq(ours)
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
        match self.kept.binary_search_by_key(&number, |kept| kept.original().slot) {
            Ok(at) => {
                let ours = &self.kept[at].original().object;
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
    pub(crate) async fn applied_slots(&self) -> Result<AppliedSlots, SyncError> {
        // The applied slot first: a slot applied between the two reads is past it.
        let through = self.database.applied_slot().await?;
        let mut kept = self.database.kept_slots().await?;
        kept.retain(|kept| kept.original().slot.get() <= through && compares(kept));
        Ok(AppliedSlots { through, kept })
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

#[cfg(test)]
#[path = "sequence_applied_tests.rs"]
mod tests;
