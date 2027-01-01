//! What a device and the computer that keeps its store say to each other
//! (format.md D15): JSON messages, and an object's bytes in data frames.

use super::access::ComputerStop;
use super::AddressList;
use crate::relay::PhoneId;
use crate::{StorageError, StorageFailure, StoredObject};
use coven_crypto::{AccessStatement, CodeStatement};
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_foundation::files::OriginalProblem;
use coven_foundation::id_source::{DeviceId, StoreId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The largest message, in bytes.
pub(super) const MESSAGE_LIMIT: usize = 256 * 1024;

/// The most bytes of an object in one data frame.
pub(super) const DATA_LIMIT: usize = 64 * 1024;

/// The exchanges that the computer takes of one device together, and so the
/// connections that a device opens to it.
pub(super) const TOGETHER: usize = 16;

/// The first message of a connection: which store the device wants, and who
/// it is.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Hello {
    pub(super) store: StoreId,
    /// At most two ([`super::Introduction::statements`]).
    pub(super) statements: Vec<AccessStatement>,
    pub(super) code: Option<CodeStatement>,
    /// The address list of this computer that the device has, so that the
    /// computer's own has a number that replaces it.
    pub(super) addresses: Option<AddressList>,
}

/// The computer's answer to a [`Hello`].
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Greeting {
    /// The device may ask, and here is the computer's address list.
    Welcome(AddressList),
    /// The connection ends.
    Refused(Refusal),
}

/// One request. An object's bytes follow a request that has a `length`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Request {
    Create {
        path: ObjectPath,
        length: u64,
    },
    Replace {
        previous: StoredObject,
        length: u64,
    },
    Status {
        path: ObjectPath,
    },
    /// Read the object, or its bytes from `start` up to `end`.
    Read {
        path: ObjectPath,
        range: Option<(u64, u64)>,
    },
    List {
        prefix: ObjectPrefix,
    },
    Delete {
        path: ObjectPath,
    },
    ResumeUpload(Upload),
    SendPart {
        upload: Upload,
        length: u64,
    },
    FinishUpload(Upload),
    /// The ids of the uploads that `device` left.
    DeviceUploads {
        device: DeviceId,
    },
    EndUpload {
        device: DeviceId,
        id: Uuid,
    },
    /// The id of the key with which the device vouches at the relay (§20.2).
    GivePhone {
        phone: PhoneId,
    },
}

/// An upload session as its device recorded it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Upload {
    pub(super) path: ObjectPath,
    pub(super) id: Uuid,
    pub(super) total: u64,
    pub(super) confirmed: u64,
}

/// The computer's answer to a [`Request`], or the one thing that it says
/// unasked.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Reply {
    /// The device may not ask it. The computer did nothing for the request.
    Refused(Refusal),
    /// The request failed.
    Failed(Failed),
    Created(StoredObject),
    Status(Option<StoredObject>),
    /// The bytes that were asked for follow.
    Reading(StoredObject),
    /// `more` says that another message of the listing follows.
    Listed {
        objects: Vec<StoredObject>,
        more: bool,
    },
    /// `published` says that the session's object is at its path.
    Resumed {
        published: bool,
    },
    Uploads(Vec<Uuid>),
    /// The computer keeps the phone's id. `listed` says whether the relay lists
    /// the phone among those that vouch, or nothing while the computer can't tell:
    /// it has no connection to the relay, or it agreed to the phone and no list
    /// since has the vouch.
    PhoneKept {
        listed: Option<bool>,
    },
    Done,
    /// The computer's address list has changed. This answers no request: the
    /// computer says it while it waits for one, which can be on its way.
    Told(AddressList),
}

/// Why the computer does not serve a device, or not this request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Refusal {
    /// The computer serves another store.
    AnotherStore,
    /// The store's history stopped the device.
    Stopped(ComputerStop),
    /// The store's history has no admission of the device; `ended` says that
    /// its invite or pairing has ended.
    NotAdmitted { ended: bool },
    /// The invite or the pairing of the code ended.
    InviteEnded,
    /// This request is not the device's to make.
    NotAllowed,
    /// The computer can't judge the device now.
    Unavailable,
}

/// Why a request that the device may make failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Failed {
    AlreadyExists,
    Conflict,
    NotFound,
    InvalidRange,
    SessionExpired,
    /// The computer's disk is full.
    DiskFull,
    /// The computer can't read the person's file that the object is made from
    /// as the store recorded it. It can come between the data of a reply.
    Original(OriginalProblem),
    /// The computer's folder or its disk failed, and it may have stored what
    /// it was sent. Its own record of the failure stays there.
    Unavailable,
}

impl From<&StorageError> for Failed {
    fn from(error: &StorageError) -> Self {
        match error.own_failure() {
            Some(StorageFailure::AlreadyExists) => Self::AlreadyExists,
            Some(StorageFailure::Conflict) => Self::Conflict,
            Some(StorageFailure::NotFound) => Self::NotFound,
            Some(StorageFailure::InvalidRange) => Self::InvalidRange,
            Some(StorageFailure::SessionExpired) => Self::SessionExpired,
            Some(StorageFailure::QuotaExceeded) => Self::DiskFull,
            Some(StorageFailure::Original(problem)) => Self::Original(problem),
            _ => Self::Unavailable,
        }
    }
}

/// What the computer that keeps the store answered in place of what a
/// request asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComputerAnswer {
    Refused(Refusal),
    Failed(Failed),
}

impl std::fmt::Display for ComputerAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => write!(f, "the computer refused: {refusal:?}"),
            Self::Failed(failed) => write!(f, "the computer failed: {failed:?}"),
        }
    }
}

impl std::error::Error for ComputerAnswer {}

impl From<ComputerAnswer> for StorageError {
    fn from(answer: ComputerAnswer) -> Self {
        let failure = match answer {
            ComputerAnswer::Refused(refusal) => match refusal {
                Refusal::AnotherStore => StorageFailure::AnotherStore,
                Refusal::Stopped(stop) => StorageFailure::Stopped(stop),
                Refusal::NotAdmitted { ended } => StorageFailure::NotAdmitted { ended },
                Refusal::InviteEnded => StorageFailure::InviteEnded,
                Refusal::NotAllowed => StorageFailure::PermissionDenied,
                Refusal::Unavailable => StorageFailure::ComputerUnavailable,
            },
            ComputerAnswer::Failed(failed) => match failed {
                Failed::AlreadyExists => StorageFailure::AlreadyExists,
                Failed::Conflict => StorageFailure::Conflict,
                Failed::NotFound => StorageFailure::NotFound,
                Failed::InvalidRange => StorageFailure::InvalidRange,
                Failed::SessionExpired => StorageFailure::SessionExpired,
                Failed::DiskFull => StorageFailure::QuotaExceeded,
                Failed::Original(problem) => StorageFailure::Original(problem),
                Failed::Unavailable => StorageFailure::ComputerUnavailable,
            },
        };
        crate::providers::own_computer_error(failure, answer)
    }
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;
