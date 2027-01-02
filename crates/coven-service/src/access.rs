//! What a keeper, the computer or the storage service that keeps a store, says
//! of a device that asks it (§14.2).

use coven_foundation::id_source::MemberId;
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

/// Why a store's history stopped a device for good (§14.1), as the store's
/// keeper tells that device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeeperStop {
    /// What stopped the device.
    pub kind: KeeperStopKind,
    /// The slot whose entry stopped it.
    pub slot: NonZeroU64,
}

/// What stopped a device for good (§14.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeeperStopKind {
    /// An admin removed the device.
    DeviceRemoved,
    /// The device's member was removed, or left.
    MemberRemoved,
    /// Another registration took the device's place.
    DeviceReplaced,
    /// The member's keys were replaced with a pair that signed no statement
    /// this device showed.
    MemberKeysReplaced {
        /// The member.
        member: MemberId,
    },
}

/// What a keeper knows of the device that a statement names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// An active device of an active member, whose current pair signed the
    /// statement.
    Inside,
    /// Stopped for good.
    Stopped(KeeperStop),
    /// The keeper knows no such device, or doesn't know the pair as its
    /// member's.
    Unknown,
}

/// What a keeper knows of who made a code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeStanding {
    /// A device in the store made the code.
    Made,
    /// The device that made the code, or its member, is gone for good.
    MakerGone,
    /// No pair of the member that the statement names signed it.
    Unknown,
}

/// What a request does to the object at a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectChange {
    /// Create it once, in one request or in parts.
    Create,
    /// Replace it.
    Replace,
    /// Delete it, or end an unfinished upload.
    Delete,
}
