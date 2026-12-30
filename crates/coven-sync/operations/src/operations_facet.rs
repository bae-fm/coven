//! The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::StoreDatabase;
use coven_sync_base::SyncError;
use coven_sync_history::{SequenceHistory, Session};
use coven_sync_sequence::Sequence;
use std::sync::Arc;

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "access_key_wait.rs"]
pub(crate) mod access_key_wait;
#[path = "key_preparation.rs"]
pub(crate) mod key_preparation;
#[path = "sequence_operations.rs"]
pub(crate) mod sequence_operations;
#[path = "snapshot_announcing.rs"]
pub(crate) mod snapshot_announcing;
#[path = "snapshot_capture.rs"]
pub(crate) mod snapshot_capture;
#[path = "snapshot_metadata.rs"]
pub(crate) mod snapshot_metadata;
#[path = "snapshot_upload.rs"]
pub(crate) mod snapshot_upload;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Operations {
    /// The handles and the session of this installation.
    history: SequenceHistory,
    /// Reading forward and claims.
    sequence: Sequence,
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn coven_storage::Storage>,
    /// Custody of the store's keyring.
    keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
    /// Custody of the member's identity.
    member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
    /// The store's directory.
    directory: coven_foundation::files::StoreDir,
    /// This installation's device.
    device: coven_foundation::id_source::DeviceId,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
    /// The clock that the age of a stored snapshot file is read by.
    clock: coven_foundation::clock::ClockRef,
}

impl Operations {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        directory: coven_foundation::files::StoreDir,
        device: coven_foundation::id_source::DeviceId,
        waits: Arc<coven_sync_base::RetryWaits>,
        clock: coven_foundation::clock::ClockRef,
    ) -> Self {
        Self { history, sequence, database, storage, keys, member, directory, device, waits, clock }
    }

    /// The front of every pass: the sequence's reads and send, then the
    /// advance of each journaled operation, whose failures their records
    /// keep. Returns the keyring and member
    /// the steps after it run with. A caller whose later steps send for this
    /// installation checks `registered` first: one still loading before its
    /// registration sends none of them.
    pub async fn begin_pass(
        &self,
        session: &mut Session,
    ) -> Result<(StoreKeyring, MemberIdentity), SyncError> {
        let (mut ring, member) = self.sequence.read_and_send(session).await?;
        self.resume_in_pass(session, &mut ring, &member).await?;
        Ok((ring, member))
    }
}
