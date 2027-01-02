//! Whom the computer that keeps a store lets in, and what a device says of
//! itself (§12.4, §13.2, §14.2). The synchronization owner answers from the
//! store's history: this crate knows no member.

use super::AddressList;
use crate::{CodeStanding, KeeperStop, ObjectChange, ObjectPath, Standing, StorageError};
use coven_crypto::{AccessKey, AccessStatement, CodeStatement, Keeper};
use coven_foundation::id_source::{DeviceId, StoreId};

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

/// What a device tells the computer or the storage service that keeps its store,
/// and where it keeps what that one answers of it.
#[async_trait::async_trait]
pub trait Introduction: Send + Sync {
    /// The store the device wants.
    fn store(&self) -> StoreId;
    /// The device's statements to `keeper` for its access key: the one that its member's
    /// current pair signs, then the one of a pair whose replacement of the
    /// current one has no known end (§12.3).
    async fn statements(
        &self,
        keeper: Keeper<'_>,
        access: &AccessKey,
    ) -> Result<Vec<AccessStatement>, StorageError>;
    /// The statement of the invite's or the pairing's code by which the
    /// device joins, until it is in the store.
    fn code(&self) -> Option<CodeStatement>;
    /// The store's keeper answered that the store's history has stopped this
    /// device. The device records it before the request that met the answer
    /// returns.
    async fn stopped(&self, stop: KeeperStop) -> Result<(), StorageError>;
    /// The computer told its address list, as it does on each connection and
    /// with each change. An earlier one can come after a later one, and the
    /// device keeps the latest ([`AddressList::replaces`]).
    async fn told(&self, list: &AddressList) -> Result<(), StorageError>;
}
