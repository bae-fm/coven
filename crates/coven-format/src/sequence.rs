//! Plaintext slot headers and snapshot announcements (D9).

use crate::admin::{SnapshotFileId, StoreChange};
use crate::error::{require, Error, Rule};
use crate::path::ObjectPath;
use crate::value::{positive, Slot};
use crate::wire::{decode_frame, decode_frame_value, wire_struct, Decoder, Encoder, Wire};
use coven_foundation::id_source::{DeviceId, KeyId, MemberId};
use coven_merge::Audience;
use std::collections::BTreeSet;

/// Complete limit for an admin, key-copy or announcement slot (D2).
pub const MAX_BOUNDED_SLOT: usize = 4 * 1024 * 1024;

/// The author and claim identity sealed under the store key in every slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotHeader {
    /// The claiming device.
    pub device: DeviceId,
    /// Positive number from this device's counter across every slot kind.
    pub claim: u64,
    /// The member whose credential signs the slot.
    pub author: MemberId,
    /// The immediately preceding slot, zero for creation.
    pub after: u64,
}
wire_struct!(SlotHeader, device, claim, author, after);
impl SlotHeader {
    /// The encoded frame's length: its prefix, then device, claim, author
    /// and predecessor.
    pub const ENCODED_LEN: usize = crate::FRAME_PREFIX_LEN + 8 + 8 + 16 + 8;

    /// Encode the kind-14 frame, checking its path binding.
    pub fn encode(&self, path: &ObjectPath) -> Result<Vec<u8>, Error> {
        self.validate_at(path)?;
        crate::encode_frame(crate::kinds::SLOT_HEADER, self)
    }

    /// Decode exactly the kind-14 frame and check its path binding.
    pub fn decode(bytes: &[u8], path: &ObjectPath) -> Result<Self, Error> {
        let header: Self = decode_frame_value(bytes, crate::kinds::SLOT_HEADER, "slot header")?;
        header.validate_at(path)?;
        Ok(header)
    }

    /// A header's predecessor must be exactly one less than its path's slot.
    pub fn validate_at(&self, path: &ObjectPath) -> Result<(), Error> {
        positive(self.claim)?;
        require(
            path.slot_number().is_some_and(|slot| slot.get() - 1 == self.after),
            "slot predecessor",
            Rule::Coverage,
        )
    }

    /// Check an opened inner write against its containing slot. The consumer
    /// resolves its historical signer and its source writes separately.
    pub fn check_write(&self, write: &crate::write::WriteHeader) -> Result<(), Error> {
        write.validate()?;
        require(write.position.device == self.device, "slot write device", Rule::WriteDevice)?;
        require(write.read_through <= self.after, "slot write read-through", Rule::Coverage)
    }
}

/// The state a snapshot supplies; preparations require an activating admin slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    /// State at the existing schema and reset.
    Ordinary,
    /// Prepared state at a positive new app schema version.
    Raise(u32),
    /// Prepared replacement state for a reset.
    Reset,
}
impl Purpose {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if let Self::Raise(version) = self {
            require(*version > 0, "snapshot raise version", Rule::RaiseVersion)?;
        }
        Ok(())
    }
}
impl Wire for Purpose {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        self.validate()?;
        match self {
            Self::Ordinary => 0u8.put(out),
            Self::Raise(version) => {
                1u8.put(out)?;
                version.put(out)
            }
            Self::Reset => 2u8.put(out),
        }
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        let purpose = match u8::get(input)? {
            0 => Self::Ordinary,
            1 => Self::Raise(u32::get(input)?),
            2 => Self::Reset,
            tag => return Err(Error::UnknownTag { field: "snapshot purpose", tag }),
        };
        purpose.validate()?;
        Ok(purpose)
    }
}

/// One file of a snapshot, as an announcement names it. With the announcement's
/// audience, `device` and `number` are the file's storage path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotFile {
    /// The device that wrote it.
    pub device: DeviceId,
    /// Its positive number among that device's snapshot files.
    pub number: u64,
    /// The slot before the first one whose changes it has.
    pub after: u64,
    /// The last slot whose changes it has.
    pub through: u64,
    /// The key of its audience that seals it.
    pub key: KeyId,
    /// The length of the sealed object.
    pub size: u64,
    /// How many rows it lists.
    pub rows: u64,
    /// SHA-256 of the complete sealed object.
    pub digest: [u8; 32],
}
wire_struct!(SnapshotFile, device, number, after, through, key, size, rows, digest);
impl SnapshotFile {
    fn validate(&self) -> Result<(), Error> {
        positive(self.number)?;
        positive(self.size)?;
        require(self.after < self.through, "snapshot file slots", Rule::Coverage)
    }
    /// The order of an announcement's files.
    pub(crate) fn place(&self) -> (u64, u64, DeviceId, u64) {
        (self.through, self.after, self.device, self.number)
    }
}

/// The files of an announced snapshot, by what the snapshot is for. The one file
/// of a raise or a reset is whole: it has each slot through the coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotContent {
    /// State at the existing schema and reset, in files that cover each slot
    /// together. They are sorted by their last slot, then by the slot they start
    /// after, their device and their number.
    Ordinary(Vec<SnapshotFile>),
    /// Prepared state at a positive new app schema version.
    Raise {
        /// The version.
        version: u32,
        /// The prepared state.
        file: SnapshotFile,
        /// The root of what the raise's signer attests (D7.5); absent when it
        /// attests nothing.
        attests: Option<[u8; 32]>,
    },
    /// Prepared replacement state for a reset.
    Reset(SnapshotFile),
}
impl Wire for SnapshotContent {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        match self {
            Self::Ordinary(files) => {
                0u8.put(out)?;
                files.put(out)
            }
            Self::Raise { version, file, attests } => {
                1u8.put(out)?;
                version.put(out)?;
                file.put(out)?;
                attests.put(out)
            }
            Self::Reset(file) => {
                2u8.put(out)?;
                file.put(out)
            }
        }
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        Ok(match u8::get(input)? {
            0 => Self::Ordinary(Wire::get(input)?),
            1 => Self::Raise {
                version: Wire::get(input)?,
                file: Wire::get(input)?,
                attests: Wire::get(input)?,
            },
            2 => Self::Reset(Wire::get(input)?),
            tag => return Err(Error::UnknownTag { field: "snapshot content", tag }),
        })
    }
}

/// A claimed announcement of a complete snapshot of one audience: the immutable
/// files that it is made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotAnnouncement {
    /// The audience whose rows the snapshot has.
    pub audience: Audience,
    /// Last included slot; strictly below the announcing slot.
    pub covers: u64,
    /// The version of the newest breaking migration the state went through,
    /// zero if none. Applying the announcement refuses one its audience has
    /// not been raised to by the coverage (§16.3).
    pub breaking_version: u32,
    /// Its files.
    pub content: SnapshotContent,
}
wire_struct!(SnapshotAnnouncement, audience, covers, breaking_version, content);
impl SnapshotAnnouncement {
    /// Encode the announcement at its claimed slot.
    pub fn encode(&self, slot: Slot) -> Result<Vec<u8>, Error> {
        self.validate_at(slot)?;
        crate::encode_frame(crate::kinds::SNAPSHOT_ANNOUNCEMENT, self)
    }
    /// Decode exactly one announcement and check coverage precedes its slot.
    pub fn decode(bytes: &[u8], slot: Slot) -> Result<Self, Error> {
        let announcement: Self = decode_frame_value(
            bytes,
            crate::kinds::SNAPSHOT_ANNOUNCEMENT,
            "snapshot announcement",
        )?;
        announcement.validate_at(slot)?;
        Ok(announcement)
    }
    fn validate_at(&self, slot: Slot) -> Result<(), Error> {
        positive(self.covers)?;
        require(self.covers < slot.get(), "announcement coverage", Rule::Coverage)?;
        self.purpose().validate()?;
        for file in self.files() {
            file.validate()?;
        }
        match self.prepared() {
            Some(file) => require(
                file.after == 0 && file.through == self.covers,
                "prepared snapshot slots",
                Rule::Coverage,
            ),
            None => {
                require(!self.files().is_empty(), "announced files", Rule::Required)?;
                require(
                    self.files().is_sorted_by(|a, b| a.place() < b.place()),
                    "announced files",
                    Rule::Order,
                )?;
                let mut ids = BTreeSet::new();
                let distinct =
                    self.files().iter().all(|file| ids.insert((file.device, file.number)));
                require(distinct, "announced files", Rule::Order)?;
                let size =
                    self.files().iter().try_fold(0, |sum: u64, file| sum.checked_add(file.size));
                require(size.is_some(), "announced sizes", Rule::StreamLength)
            }
        }
    }

    /// What the snapshot is for.
    pub fn purpose(&self) -> Purpose {
        match self.content {
            SnapshotContent::Ordinary(_) => Purpose::Ordinary,
            SnapshotContent::Raise { version, .. } => Purpose::Raise(version),
            SnapshotContent::Reset(_) => Purpose::Reset,
        }
    }

    /// The files that together are the snapshot.
    pub fn files(&self) -> &[SnapshotFile] {
        match &self.content {
            SnapshotContent::Ordinary(files) => files,
            SnapshotContent::Raise { file, .. } | SnapshotContent::Reset(file) => {
                std::slice::from_ref(file)
            }
        }
    }

    /// The one file of a snapshot prepared for a raise or a reset.
    pub fn prepared(&self) -> Option<&SnapshotFile> {
        match &self.content {
            SnapshotContent::Ordinary(_) => None,
            SnapshotContent::Raise { file, .. } | SnapshotContent::Reset(file) => Some(file),
        }
    }

    /// The identity of the prepared file.
    pub fn prepared_id(&self) -> Option<SnapshotFileId> {
        self.prepared().map(|file| self.id(file))
    }

    /// The root of what a raise's signer attests (D7.5).
    pub fn attests(&self) -> Option<[u8; 32]> {
        match self.content {
            SnapshotContent::Raise { attests, .. } => attests,
            SnapshotContent::Ordinary(_) | SnapshotContent::Reset(_) => None,
        }
    }

    /// The identity of `file`, one of the snapshot's.
    pub fn id(&self, file: &SnapshotFile) -> SnapshotFileId {
        SnapshotFileId { audience: self.audience.clone(), device: file.device, number: file.number }
    }

    /// The identities of the snapshot's files, in their order.
    pub fn ids(&self) -> impl Iterator<Item = SnapshotFileId> + '_ {
        self.files().iter().map(|file| self.id(file))
    }

    /// The end of its whole file, the one that reaches furthest if there are
    /// several. A complete snapshot has one.
    pub fn whole_through(&self) -> Option<u64> {
        self.files().iter().filter(|file| file.after == 0).map(|file| file.through).max()
    }

    /// Whether the files cover each slot from 1 through the coverage, and none
    /// reaches past it (`SnapshotNames.spans`).
    pub fn complete(&self) -> bool {
        // Sorted by their last slots, so going back from the last file, the
        // next one reaches furthest of those left.
        let mut from = self.covers;
        for file in self.files().iter().rev() {
            if file.through > self.covers || file.through < from {
                return false;
            }
            from = from.min(file.after);
        }
        from == 0
    }
}

/// The second frame of a bounded slot. Writes use a streamed body instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlotFrame {
    /// The admin operation.
    Admin(StoreChange),
    /// Acknowledges the key box in the clear prefix.
    KeyCopy,
    /// Announces a snapshot whose files were uploaded before the claim.
    Announcement(SnapshotAnnouncement),
}
impl SlotFrame {
    /// Encode both plaintext frames, checking path-dependent facts.
    pub fn encode(&self, header: &SlotHeader, path: &ObjectPath) -> Result<Vec<u8>, Error> {
        let mut bytes = header.encode(path)?;
        let slot = path.slot_number().expect("header checked slot path");
        let frame = match self {
            Self::Admin(change) => {
                check_admin(change, header, path)?;
                change.encode()?
            }
            Self::KeyCopy => crate::encode_frame_with(crate::kinds::KEY_COPY_ACK, |_| Ok(()))?,
            Self::Announcement(announcement) => announcement.encode(slot)?,
        };
        bytes.extend_from_slice(&frame);
        Ok(bytes)
    }

    /// Decode both frames. The clear prefix's kind must also match this result.
    pub fn decode(bytes: &[u8], path: &ObjectPath) -> Result<(SlotHeader, Self), Error> {
        let length = crate::frame_length(bytes)?;
        let header = SlotHeader::decode(bytes.get(..length).ok_or(Error::Truncated)?, path)?;
        let frame = bytes.get(length..).ok_or(Error::Truncated)?;
        let (kind, input) = decode_frame(frame)?;
        let body = match kind {
            crate::kinds::ADMIN => {
                let change = StoreChange::decode(frame)?;
                check_admin(&change, &header, path)?;
                Self::Admin(change)
            }
            crate::kinds::SNAPSHOT_ANNOUNCEMENT => Self::Announcement(
                SnapshotAnnouncement::decode(frame, path.slot_number().expect("checked path"))?,
            ),
            crate::kinds::KEY_COPY_ACK => {
                input.finish()?;
                Self::KeyCopy
            }
            tag => return Err(Error::UnknownTag { field: "slot frame", tag }),
        };
        Ok((header, body))
    }
}

fn check_admin(change: &StoreChange, header: &SlotHeader, path: &ObjectPath) -> Result<(), Error> {
    match change {
        StoreChange::CreateStore { store, .. } => {
            require(header.after == 0 && *store == path.store(), "creation slot", Rule::Store)
        }
        StoreChange::AddDevice { replaces, .. } => {
            require(*replaces != Some(header.device), "replacement device", Rule::DeviceReplacement)
        }
        StoreChange::AdmitMember { device, .. } | StoreChange::RecoverMember { device, .. } => {
            require(*device != header.device, "admitted device", Rule::AdmittedDevice)
        }
        StoreChange::RaiseSchema { announcement, .. } | StoreChange::Reset { announcement } => {
            require(announcement.get() <= header.after, "activation announcement", Rule::Coverage)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "sequence_tests.rs"]
mod tests;
