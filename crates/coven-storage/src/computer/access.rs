//! Whom the computer that keeps a store lets in, and what a device says of
//! itself (§12.4, §13.2, §14.2). The synchronization owner answers from the
//! store's history: this crate knows no member.

use super::AddressList;
use crate::{ObjectPath, StorageError};
use coven_crypto::{AccessKey, AccessStatement, CodeStatement};
use coven_foundation::id_source::{DeviceId, MemberId, StoreId};

/// Why the store's history stopped a device for good (§14.1), as the computer
/// that keeps the store tells that device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputerStop {
    /// What stopped the device.
    pub kind: ComputerStopKind,
    /// The slot whose entry stopped it.
    pub slot: std::num::NonZeroU64,
}

/// What stopped a device for good (§14.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ComputerStopKind {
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

/// What the store's applied history says of the device that a statement
/// names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// An active device of an active member, whose current pair signed the
    /// statement.
    Inside,
    /// Stopped for good.
    Stopped(ComputerStop),
    /// The history has no such device, or doesn't bind the pair to its member.
    Unknown,
}

/// What the store's applied history says of a code's statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeStanding {
    /// A device in the store made the code.
    Made,
    /// The device that made the code, or its member, is gone for good.
    MakerGone,
    /// The history binds no such pair to the member the statement names.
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

/// How far this computer read the store's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryRead {
    /// To its end: the answers after it count each entry stored before.
    ToEnd,
    /// To a slot that this computer can't apply, such as one sealed with a key
    /// whose copy it waits for, or the one that stopped it. Another device may
    /// have to store what it waits for, so it goes on judging by the history
    /// it has.
    Halted,
}

/// The rule by which the computer that keeps a store judges a connection,
/// implemented by the synchronization owner over the history that this
/// computer has applied.
#[async_trait::async_trait]
pub trait ComputerAccess: Send + Sync {
    /// Judge the device that a statement names. The caller has checked the
    /// statement's signature and that the connection proved its access key.
    fn standing(&self, statement: &AccessStatement) -> Standing;
    /// Judge a code's statement, its signature included.
    fn code(&self, statement: &CodeStatement) -> CodeStanding;
    /// Whether `device`, which is in the store, may make `change` to the
    /// object at `path` (§16.6, §17.10).
    fn allows(&self, device: DeviceId, change: ObjectChange, path: &ObjectPath) -> bool;
    /// Whether `device` is registered and not gone for good, or a device that
    /// was registered in its place is (`RelayAgreement.In`): so long the relay
    /// has this computer's agreement to the phone that it gave (§20.2).
    fn is_in(&self, device: DeviceId) -> bool;
    /// Whether `device` may end the uploads that `uploader` left (§17.10).
    fn ends_uploads(&self, device: DeviceId, uploader: DeviceId) -> bool;
    /// Read the store's history as far as this computer can. Fails when the
    /// reading itself does, as while the disk fails: a later call can succeed.
    async fn read_forward(&self) -> Result<HistoryRead, StorageError>;
    /// This computer's address list has a later number, which a device that
    /// connected had it take (§20.2). Record the list as a change of this
    /// computer's own.
    async fn renumbered(&self, list: &AddressList) -> Result<(), StorageError>;
    /// How often the applied history has changed.
    fn changes(&self) -> u64;
    /// Wait until the applied history has changed since it had changed
    /// `since` times.
    async fn changed(&self, since: u64);
}

/// What a device tells the computer that keeps its store, and where it keeps
/// what the computer answers of it.
#[async_trait::async_trait]
pub trait Introduction: Send + Sync {
    /// The store the device wants.
    fn store(&self) -> StoreId;
    /// The device's statements for its access key: the one that its member's
    /// current pair signs, then the one of a pair whose replacement of the
    /// current one has no known end (§12.3).
    async fn statements(&self, access: &AccessKey) -> Result<Vec<AccessStatement>, StorageError>;
    /// The statement of the invite's or the pairing's code by which the
    /// device joins, until it is in the store.
    fn code(&self) -> Option<CodeStatement>;
    /// The computer answered that the store's history has stopped this
    /// device. The device records it before the request that met the answer
    /// returns.
    async fn stopped(&self, stop: ComputerStop) -> Result<(), StorageError>;
    /// The computer told its address list, as it does on each connection and
    /// with each change. An earlier one can come after a later one, and the
    /// device keeps the latest ([`AddressList::replaces`]).
    async fn told(&self, list: &AddressList) -> Result<(), StorageError>;
}
