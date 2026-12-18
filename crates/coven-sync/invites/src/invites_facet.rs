//! Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::StoreDatabase;
use coven_sync_base::SyncError;
use coven_sync_history::{SequenceHistory, Session};
use coven_sync_keys::Keys;
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;
use std::sync::Arc;

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "operation_steps.rs"]
pub(crate) mod operation_steps;
#[path = "sequence_gone_requests.rs"]
pub(crate) mod sequence_gone_requests;
#[path = "sequence_invites.rs"]
pub(crate) mod sequence_invites;
#[path = "sequence_join.rs"]
pub(crate) mod sequence_join;
#[path = "sequence_pairings.rs"]
pub(crate) mod sequence_pairings;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Invites {
    /// The handles and the session of this installation.
    history: SequenceHistory,
    /// Reading forward and claims.
    sequence: Sequence,
    /// The operation journal.
    operations: Operations,
    /// Key rotation and provider access.
    keys: Keys,
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn coven_storage::Storage>,
    /// Custody of the store's keyring.
    store_keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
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

impl Invites {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        keys: Keys,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        store_keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        device: coven_foundation::id_source::DeviceId,
        state: Arc<coven_sync_base::SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
    ) -> Self {
        Self {
            history,
            sequence,
            operations,
            keys,
            database,
            storage,
            store_keys,
            member,
            device,
            state,
            clock,
            waits,
            progress,
        }
    }

    /// The pass's steps through the invites part and the parts below it. The
    /// requests run between the keys part's provider access and its member
    /// keys, and the operations part's owed copies run last, after the keys
    /// they seal to.
    pub async fn pass_steps(
        &self,
        session: &mut Session,
    ) -> Result<Option<(StoreKeyring, MemberIdentity)>, SyncError> {
        let (mut ring, member) = self.operations.begin_pass(session).await?;
        if !self.history.registered(session) {
            return Ok(None);
        }
        self.keys.resume_access(session, &mut ring, &member).await?;
        self.resume_requests(session, &mut ring, &member).await?;
        let member = self.keys.member_key_steps(session, &mut ring).await?;
        self.operations.send_owed_copies(session, &mut ring, &member).await?;
        Ok(Some((ring, member)))
    }
}
