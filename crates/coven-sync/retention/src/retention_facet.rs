//! Snapshot requests and schema raises, the floor's capture and upload, and the retention of slots, snapshots and files for one installation.

use coven_database::StoreDatabase;
use coven_sync_history::SequenceHistory;
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;
use std::sync::Arc;

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "kept_snapshots.rs"]
pub(crate) mod kept_snapshots;
#[path = "sequence_files.rs"]
pub(crate) mod sequence_files;
#[path = "sequence_gone_storage.rs"]
pub(crate) mod sequence_gone_storage;
#[path = "sequence_raises.rs"]
pub(crate) mod sequence_raises;
#[path = "sequence_retention.rs"]
pub(crate) mod sequence_retention;
#[path = "sequence_snapshots.rs"]
pub(crate) mod sequence_snapshots;
#[path = "snapshot_file_scan.rs"]
pub(crate) mod snapshot_file_scan;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// Snapshot requests and schema raises, the floor's capture and upload, and the retention of slots, snapshots and files for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Retention {
    /// The handles and the session of this installation.
    history: SequenceHistory,
    /// Reading forward and claims.
    sequence: Sequence,
    /// The operation journal.
    operations: Operations,
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn coven_storage::Storage>,
    /// Custody of the member's identity.
    member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
    /// The store's directory.
    directory: coven_foundation::files::StoreDir,
    /// This installation's device.
    device: coven_foundation::id_source::DeviceId,
    /// What this installation shows of its sequence.
    state: Arc<coven_sync_base::SequenceState>,
    /// The clock the sequence's waits and records read.
    clock: coven_foundation::clock::ClockRef,
    /// The source of the ids this installation makes.
    ids: coven_foundation::id_source::IdSourceRef,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
}

impl Retention {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        directory: coven_foundation::files::StoreDir,
        device: coven_foundation::id_source::DeviceId,
        state: Arc<coven_sync_base::SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        ids: coven_foundation::id_source::IdSourceRef,
        waits: Arc<coven_sync_base::RetryWaits>,
    ) -> Self {
        Self {
            history,
            sequence,
            operations,
            database,
            storage,
            member,
            directory,
            device,
            state,
            clock,
            ids,
            waits,
        }
    }
}
