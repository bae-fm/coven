//! New ids, including each install's 64-bit device id (§10).

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A store's identity, independent of its name and location on disk.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoreId(
    /// The store's UUID.
    pub Uuid,
);

impl std::fmt::Display for StoreId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A circle's identity, independent of its name or current key (§15.5).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CircleId(
    /// The circle's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for CircleId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A store or circle key's identity, named by the entry introducing it (§12.1).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KeyId(
    /// The key's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for KeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A member's identity, independent of their keys, which never changes (§10).
/// coven takes it from the id source when the first device creates the store
/// or an admin makes the invite that admits the member.
/// Device ownership, circle membership and slot authors name it; a key
/// replacement keeps it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemberId(
    /// The member's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for MemberId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::str::FromStr for MemberId {
    type Err = InvalidMemberId;
    /// Only the canonical lowercase hyphenated spelling (D10); a member
    /// spelling never encodes a public key.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        canonical_uuid(value).map(Self).map_err(|_not_canonical| InvalidMemberId)
    }
}

/// Text that is not a member id's canonical lowercase hyphenated UUID (D10).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidMemberId;

impl std::fmt::Display for InvalidMemberId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("not a canonical member id")
    }
}

impl std::error::Error for InvalidMemberId {}

/// The UUID `text` spells in its one canonical form, lowercase and
/// hyphenated (D10). Any other spelling of the same UUID names nothing.
pub fn canonical_uuid(text: &str) -> Result<Uuid, NotCanonicalUuid> {
    match Uuid::try_parse(text) {
        Ok(id) if id.hyphenated().to_string() == text => Ok(id),
        _ => Err(NotCanonicalUuid),
    }
}

/// Text that is not a UUID's canonical lowercase hyphenated spelling (D10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("not a canonical lowercase hyphenated UUID")]
pub struct NotCanonicalUuid;

/// An invitation's identity, independent of its one-time secret (§13.2).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InviteId(
    /// The invite's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for InviteId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A file record's identity, independent of its content and of where its
/// bytes are stored (§17.2). coven takes it from the id source when the app
/// stages the file, or when a write moves a row that names a file to another
/// audience and gives it a new file there.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FileId(
    /// The file's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for FileId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A stored object's id, the last part of its path
/// `<store>/files/<uploader>/<object>` (§17.5). coven takes it from the id
/// source when a write queues the upload of bytes this device holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObjectId(
    /// The object's UUID, supplied by the id source.
    pub Uuid,
);

impl std::fmt::Display for ObjectId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// One install of the app, by its 64-bit device id (§10).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DeviceId(
    /// The install's 64-bit id.
    pub u64,
);

/// The source of new ids, supplied when creating or opening a store.
pub trait IdSource: Send + Sync {
    /// A fresh UUID. Distinct calls must yield distinct ids.
    fn new_id(&self) -> Uuid;

    /// A fresh device id derived from this source, without another randomness
    /// source. Every install and restored copy receives a new device id (§10.4).
    ///
    /// Uses 62 payload bits from the UUID's last eight bytes and two from its
    /// eighth byte: all 64 are random in UUIDv4 and UUIDv7. The version,
    /// variant and UUIDv7 timestamp contribute no bits.
    fn new_device_id(&self) -> DeviceId {
        let (high, low) = self.new_id().as_u64_pair();
        DeviceId((low & 0x3fff_ffff_ffff_ffff) | ((high & 3) << 62))
    }
}

/// A shared source of new ids.
pub type IdSourceRef = Arc<dyn IdSource>;

/// Random UUIDv4 ids, independent of the clock (E1). WebAssembly has no random
/// source of its own: a service there takes ids from the host that runs it.
#[cfg(not(target_arch = "wasm32"))]
pub struct UuidIds;

#[cfg(not(target_arch = "wasm32"))]
impl IdSource for UuidIds {
    fn new_id(&self) -> Uuid {
        Uuid::new_v4()
    }
}

/// A deterministic sequence of UUIDs and device ids, starting at one.
///
/// One source shares its sequence across both methods. It panics on exhaustion
/// instead of wrapping and reusing an id. Separate sources repeat the sequence.
#[cfg(feature = "test-utils")]
pub struct SequentialIds(std::sync::atomic::AtomicU64);

#[cfg(feature = "test-utils")]
impl SequentialIds {
    /// A sequence whose first UUID's payload and first device id are one.
    pub fn new() -> Self {
        Self(std::sync::atomic::AtomicU64::new(1))
    }

    /// How many ids this sequence has made.
    pub fn made(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::Relaxed) - 1
    }

    /// Go on as a sequence that has made `made` ids: the next id is the one
    /// after them. Panics when this sequence has made more, since it would
    /// make some of them again.
    pub fn skip_to(&self, made: u64) {
        let before = self.0.fetch_max(made + 1, std::sync::atomic::Ordering::Relaxed);
        assert!(before <= made + 1, "the sequence has made {} ids, past {made}", before - 1);
    }
}

#[cfg(feature = "test-utils")]
impl IdSource for SequentialIds {
    fn new_id(&self) -> Uuid {
        use std::sync::atomic::Ordering;
        let n = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("sequential id source exhausted");
        // Preserve all 64 sequence bits in the payload positions used above.
        Uuid::from_u64_pair(0x7000 | (n >> 62), 0x8000_0000_0000_0000 | (n & 0x3fff_ffff_ffff_ffff))
    }
}

#[cfg(test)]
#[path = "id_source_tests.rs"]
mod tests;
