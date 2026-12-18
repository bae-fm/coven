//! Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence.

use coven_database::StoreDatabase;
use coven_sync_history::SequenceHistory;
use std::sync::Arc;

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "sequence_bootstrap.rs"]
pub(crate) mod sequence_bootstrap;
#[path = "sequence_claim.rs"]
pub(crate) mod sequence_claim;
#[path = "sequence_read.rs"]
pub(crate) mod sequence_read;
#[path = "sequence_reload_operation.rs"]
pub(crate) mod sequence_reload_operation;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Sequence {
    /// The handles and the session of this installation.
    history: SequenceHistory,
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn coven_storage::Storage>,
    /// Custody of the store's keyring.
    keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
    /// Custody of the member's identity.
    member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
    /// This installation's device.
    device: coven_foundation::id_source::DeviceId,
    /// What this installation shows of its sequence.
    state: Arc<coven_sync_base::SequenceState>,
    /// The clock the sequence's waits and records read.
    clock: coven_foundation::clock::ClockRef,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
    /// The steps `unlock` reports as it loads the store (§13.4).
    progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
}

impl Sequence {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        device: coven_foundation::id_source::DeviceId,
        state: Arc<coven_sync_base::SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
    ) -> Self {
        Self { history, database, storage, keys, member, device, state, clock, waits, progress }
    }
}
