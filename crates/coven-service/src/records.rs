//! The records of one library, and the keys they are at.

use crate::amount::{Load, Permitted, Used};
use crate::host::Region;
use crate::protocol::{ObjectNote, ServiceObject, Upload};
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_format::value::StorageTime;
use coven_foundation::id_source::DeviceId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The library itself.
pub(crate) const LIBRARY: &str = "library";
/// Its members and devices.
pub(crate) const ROSTER: &str = "roster";
/// What it may still ask for.
pub(crate) const METERS: &str = "meters";
/// The start of each key that names an object at the supplier to remove.
pub(crate) const LEFT: &str = "left/";

/// The library as its permits and its devices made it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LibraryRecord {
    pub(crate) region: Region,
    pub(crate) permitted: Permitted,
    pub(crate) used: Used,
    /// The number of the last slot that was ever created, zero before the
    /// first. A device's late request can't create a slot again that was
    /// deleted, so no entry's membership change counts twice
    /// (`ServiceAccess.lean`).
    pub(crate) last_slot: u64,
}

/// What is at a path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObjectRecord {
    pub(crate) size: u64,
    pub(crate) stored_at: StorageTime,
    pub(crate) id: Uuid,
    pub(crate) revision: Uuid,
    /// Whether it is the file of a bound reference.
    pub(crate) bound: bool,
    pub(crate) place: Place,
}

/// Where an object's bytes are.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Place {
    /// In the library's records.
    Here,
    /// At the supplier.
    Supplier { name: String, version: String },
}

impl Place {
    /// Whether the object is at the supplier under `name`.
    pub(crate) fn is_named(&self, name: &str) -> bool {
        matches!(self, Self::Supplier { name: own, .. } if own == name)
    }
}

impl ObjectRecord {
    pub(crate) fn load(&self, path: &ObjectPath) -> Load {
        Load::new(path, self.size, self.bound)
    }

    pub(crate) fn told(&self, path: ObjectPath) -> ServiceObject {
        ServiceObject {
            path,
            size: self.size,
            stored_at: self.stored_at,
            id: self.id,
            revision: self.revision,
        }
    }
}

/// An upload under way.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadRecord {
    pub(crate) path: ObjectPath,
    pub(crate) size: u64,
    pub(crate) note: ObjectNote,
    /// The object's name at the supplier.
    pub(crate) name: String,
    /// The supplier's id of the upload, once it answered that it began.
    pub(crate) supplier_id: Option<String>,
    /// Whether the service asked the supplier more than once to begin it. The
    /// supplier can then have other uploads under the name.
    pub(crate) asked_again: bool,
    /// When the upload expires, in Unix milliseconds: its name is on the list
    /// of what to remove from the start.
    pub(crate) expires: u64,
}

impl UploadRecord {
    pub(crate) fn load(&self) -> Load {
        Load::new(&self.path, self.size, self.note == ObjectNote::Bound)
    }

    /// Whether `upload` is the one that this record is of.
    pub(crate) fn is(&self, upload: &Upload) -> bool {
        self.path == upload.path && self.size == upload.size
    }
}

/// A name at the supplier to look at, at the key's time: whatever is there and
/// isn't the object at `path` goes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LeftRecord {
    pub(crate) name: String,
    /// The path that the name was made for.
    pub(crate) path: ObjectPath,
    /// The key of the upload that has the name, until it is published or ends.
    pub(crate) upload: Option<String>,
    /// How often its removal failed.
    pub(crate) failures: u32,
}

pub(crate) fn object(path: &ObjectPath) -> String {
    format!("object/{}", path.as_str())
}

pub(crate) fn objects(prefix: &ObjectPrefix) -> String {
    format!("object/{}", prefix.as_str())
}

/// The bytes of an object that the service stores itself.
pub(crate) fn content(path: &ObjectPath) -> String {
    format!("content/{}", path.as_str())
}

pub(crate) fn uploads(device: DeviceId) -> String {
    format!("upload/{}/", device.0)
}

pub(crate) fn upload(device: DeviceId, id: Uuid) -> String {
    format!("{}{id}", uploads(device))
}

/// The key that has `name` removed at the Unix millisecond `at`. Keys sort by
/// time.
pub(crate) fn left(at: u64, name: &str) -> String {
    format!("{LEFT}{at:016}/{name}")
}

/// The time in a key of [`left`].
pub(crate) fn left_at(key: &str) -> Option<u64> {
    key.strip_prefix(LEFT)?.split_once('/')?.0.parse().ok()
}
