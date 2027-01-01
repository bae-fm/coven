//! Canonical object names and listing prefixes from format.md D10.
//!
//! Crate-to-crate API: coven's format, storage and sync code build paths and
//! prefixes here. Native provider adapters map these validated paths into
//! their provider's object names.

use coven_foundation::id_source::{DeviceId, InviteId, ObjectId, StoreId};
use coven_merge::Audience;
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

/// One validated encrypted-object path in the layout of §§5, 10, 12, 13, 16 and 17.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ObjectPath(String);

impl ObjectPath {
    /// One create-once slot in the store's shared sequence (§5).
    pub fn slot(store: StoreId, number: NonZeroU64) -> Self {
        Self(format!("{store}/seq/{number}"))
    }
    /// The positive number of a sequence slot.
    pub fn slot_number(&self) -> Option<crate::value::Slot> {
        self.relative()
            .strip_prefix("seq/")
            .map(|number| number.parse::<NonZeroU64>().expect("validated slot").into())
    }
    /// The store's conditionally replaced floor pointer (§16.4).
    pub fn floor(store: StoreId) -> Self {
        Self(format!("{store}/floor"))
    }
    /// One floor body, created once at a number of its writing device's own
    /// (§16.4).
    pub fn floor_body(store: StoreId, device: DeviceId, number: NonZeroU64) -> Self {
        Self(format!("{store}/floors/{}/{number}", device.0))
    }
    /// The writer and number a floor body's path names.
    pub fn floor_body_id(&self) -> Option<(DeviceId, NonZeroU64)> {
        match self.relative().split('/').collect::<Vec<_>>().as_slice() {
            ["floors", device, number] => Some((
                DeviceId(device.parse().expect("validated device id")),
                number.parse().expect("validated number"),
            )),
            _ => None,
        }
    }
    /// The snapshot file that a snapshot path names.
    pub fn snapshot_file_id(&self) -> Option<crate::admin::SnapshotFileId> {
        let rest = self.relative().strip_prefix("snapshots/")?;
        let (audience, rest) = rest.split_once('/').expect("validated snapshot path");
        let (device, number) = rest.split_once('/').expect("validated snapshot path");
        let audience: Audience = audience.parse().expect("validated audience");
        Some(crate::admin::SnapshotFileId {
            audience,
            device: DeviceId(device.parse().expect("validated device")),
            number: number.parse().expect("validated number"),
        })
    }
    /// A snapshot written by a device (§16).
    pub fn snapshot(
        store: StoreId,
        audience: Audience,
        device: DeviceId,
        number: NonZeroU64,
    ) -> Self {
        Self(format!("{store}/snapshots/{}/{}/{number}", audience, device.0))
    }
    /// A stored object: encrypted file bytes named by their object id (§17.5).
    pub fn file(store: StoreId, device: DeviceId, object: ObjectId) -> Self {
        Self(format!("{store}/files/{}/{object}", device.0))
    }
    /// An encrypted join request under the device that made its invite and
    /// the invite's id (§13.2).
    pub fn join_request(store: StoreId, inviting: DeviceId, invite: InviteId) -> Self {
        Self(format!("{store}/join-requests/{}/{invite}", inviting.0))
    }
    /// The marker of a device gone for good, beside the join requests to
    /// its invites (§13.2).
    pub fn device_gone(store: StoreId, device: DeviceId) -> Self {
        Self(format!("{store}/join-requests/{}/{GONE}", device.0))
    }
    /// The invite named by a join request's path.
    pub fn join_request_invite(&self) -> Option<InviteId> {
        match self.relative().split('/').collect::<Vec<_>>().as_slice() {
            ["join-requests", _, GONE] => None,
            ["join-requests", _, invite] => {
                Some(InviteId(invite.parse().expect("validated invite id")))
            }
            _ => None,
        }
    }
    /// Parse a listed or recorded path without permitting traversal or other layouts.
    pub fn parse(value: &str) -> Result<Self, PathError> {
        value.to_owned().try_into()
    }
    /// The store whose objects this path names.
    pub fn store(&self) -> StoreId {
        store_id(&self.0)
    }
    fn relative(&self) -> &str {
        self.0.split_once('/').expect("validated store path").1
    }
    /// The path bound into the object's encryption by the caller.
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// Only the floor pointer can be replaced (D10).
    pub fn is_replaceable(&self) -> bool {
        self.relative() == "floor"
    }
    /// The device named by a snapshot, floor body or uploaded file path.
    pub fn device(&self) -> Option<DeviceId> {
        let parts: Vec<_> = self.relative().split('/').collect();
        match parts.as_slice() {
            ["files", device, _] | ["floors", device, _] | ["snapshots", _, device, _] => {
                Some(DeviceId(device.parse().expect("validated device id")))
            }
            _ => None,
        }
    }

    /// The device whose folder of join requests this path is in, and whether
    /// it is that device's gone marker (§13.2).
    pub fn join_request_device(&self) -> Option<(DeviceId, bool)> {
        match self.relative().split('/').collect::<Vec<_>>().as_slice() {
            ["join-requests", device, last] => {
                Some((DeviceId(device.parse().expect("validated device id")), *last == GONE))
            }
            _ => None,
        }
    }

    /// The stored object's id, the last part of a stored file's path.
    pub fn object_id(&self) -> Option<ObjectId> {
        match self.relative().split('/').collect::<Vec<_>>().as_slice() {
            ["files", _, object] => Some(ObjectId(object.parse().expect("validated object id"))),
            _ => None,
        }
    }

    /// The canonical path components, for providers with folder objects.
    pub fn components(&self) -> Vec<&str> {
        self.0.split('/').collect()
    }
    /// The last path component.
    pub fn file_name(&self) -> &str {
        match self.0.rsplit('/').next() {
            Some(name) => name,
            None => &self.0,
        }
    }
    /// The provider path with a leading slash.
    pub fn absolute(&self) -> String {
        format!("/{}", self.0)
    }
}

impl TryFrom<String> for ObjectPath {
    type Error = PathError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        let (store, relative) = value.split_once('/').ok_or(PathError)?;
        if !canonical_uuid(store) {
            return Err(PathError);
        }
        let parts: Vec<_> = relative.split('/').collect();
        let valid = match parts.as_slice() {
            ["seq", n] => decimal(n, true),
            ["snapshots", audience, device, n] => {
                audience.parse::<Audience>().is_ok() && decimal(device, false) && decimal(n, true)
            }
            ["floors", device, n] => decimal(device, false) && decimal(n, true),
            ["files", device, name] => decimal(device, false) && canonical_uuid(name),
            ["join-requests", device, GONE] => decimal(device, false),
            ["join-requests", device, invite] => decimal(device, false) && canonical_uuid(invite),
            ["floor"] => true,
            _ => false,
        };
        if !valid {
            return Err(PathError);
        }
        Ok(Self(value))
    }
}
impl From<ObjectPath> for String {
    fn from(path: ObjectPath) -> Self {
        path.0
    }
}

/// The last part of a gone device's marker's path.
const GONE: &str = "gone";

/// A prefix of the validated object layout, used for provider listing.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ObjectPrefix(String);
impl ObjectPrefix {
    /// All objects belonging to this store.
    pub fn all(store: StoreId) -> Self {
        Self(format!("{store}/"))
    }
    /// Every slot of the store's sequence (§5).
    pub fn slots(store: StoreId) -> Self {
        Self(format!("{store}/seq/"))
    }
    /// Every snapshot, of every audience and device (§16).
    pub fn snapshots(store: StoreId) -> Self {
        Self(format!("{store}/snapshots/"))
    }
    /// The floor bodies one device wrote (§16.6).
    pub fn device_floors(store: StoreId, device: DeviceId) -> Self {
        Self(format!("{store}/floors/{}/", device.0))
    }
    /// Every stored file.
    pub fn files(store: StoreId) -> Self {
        Self(format!("{store}/files/"))
    }
    /// The files one device uploaded (§17.5).
    pub fn device_files(store: StoreId, device: DeviceId) -> Self {
        Self(format!("{store}/files/{}/", device.0))
    }
    /// The snapshots one device stored of one audience (§16.6).
    pub fn device_snapshots(store: StoreId, audience: Audience, device: DeviceId) -> Self {
        Self(format!("{store}/snapshots/{}/{}/", audience, device.0))
    }
    /// Every waiting join request.
    pub fn join_requests(store: StoreId) -> Self {
        Self(format!("{store}/join-requests/"))
    }
    /// The join requests to one device's invites, the markers of its ended
    /// invites, and its gone marker once it is gone for good (§13.2).
    pub fn device_join_requests(store: StoreId, device: DeviceId) -> Self {
        Self(format!("{store}/join-requests/{}/", device.0))
    }
    /// The store whose objects this prefix selects.
    pub fn store(&self) -> StoreId {
        store_id(&self.0)
    }
    /// The prefix supplied to the provider.
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// The folder this prefix names, without its closing slash, as a
    /// provider with folders names it.
    pub fn folder(&self) -> &str {
        self.0.trim_end_matches('/')
    }
    /// Whether a validated path is under this prefix.
    pub fn contains(&self, path: &ObjectPath) -> bool {
        path.0.starts_with(&self.0)
    }
}

impl TryFrom<String> for ObjectPrefix {
    type Error = PathError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_directory(value.strip_suffix('/').ok_or(PathError)?)?;
        Ok(Self(value))
    }
}
impl From<ObjectPrefix> for String {
    fn from(prefix: ObjectPrefix) -> Self {
        prefix.0
    }
}

/// The reserved folder holding one device's upload temporaries and
/// sessions in a store (D10). It names the device, so whose they are stays
/// known, and no object path lies under it, so listings of published
/// objects skip it.
pub fn device_uploads(store: StoreId, device: DeviceId) -> String {
    format!("{store}/.coven-uploads/{}", device.0)
}

/// Validate a provider folder as a strict ancestor of an object in the
/// layout. Empty folders left by interrupted uploads remain recognizable.
pub fn validate_directory(value: &str) -> Result<(), PathError> {
    let mut parts = value.split('/');
    if !parts.next().is_some_and(canonical_uuid) {
        return Err(PathError);
    }
    let parts: Vec<_> = parts.collect();
    let valid = match parts.as_slice() {
        [] => true,
        ["seq" | "snapshots" | "files" | "floors" | "join-requests"] => true,
        ["files", device] | ["floors", device] | ["join-requests", device] => {
            decimal(device, false)
        }
        ["snapshots", audience] => audience.parse::<Audience>().is_ok(),
        ["snapshots", audience, device] => {
            audience.parse::<Audience>().is_ok() && decimal(device, false)
        }
        _ => false,
    };
    if !valid {
        return Err(PathError);
    }
    Ok(())
}

fn store_id(path: &str) -> StoreId {
    StoreId(
        path.split_once('/').expect("validated store path").0.parse().expect("validated store id"),
    )
}

fn decimal(part: &str, nonzero: bool) -> bool {
    canonical_decimal(part).is_some_and(|n| !nonzero || n != 0)
}

/// The number `text` spells in decimal with no sign, padding or leading
/// zeros (D10), the one spelling coven writes.
pub(crate) fn canonical_decimal(text: &str) -> Option<u64> {
    text.parse::<u64>().ok().filter(|n| n.to_string() == text)
}
fn canonical_uuid(value: &str) -> bool {
    coven_foundation::id_source::canonical_uuid(value).is_ok()
}

/// A path is outside the canonical object layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PathError;
impl std::fmt::Display for PathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid storage path")
    }
}
impl std::error::Error for PathError {}

#[cfg(test)]
#[path = "path_tests.rs"]
mod tests;
