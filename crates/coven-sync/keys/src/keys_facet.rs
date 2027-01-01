//! Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::StoreDatabase;
use coven_sync_base::SyncError;
use coven_sync_history::{SequenceHistory, Session};
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;
use std::sync::Arc;

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "credential_custody.rs"]
pub(crate) mod credential_custody;
#[path = "introduction.rs"]
pub(crate) mod introduction;
#[path = "restore_codes.rs"]
pub(crate) mod restore_codes;
#[path = "sequence_access.rs"]
pub(crate) mod sequence_access;
#[path = "sequence_access_keys.rs"]
pub(crate) mod sequence_access_keys;
#[path = "sequence_credentials.rs"]
pub(crate) mod sequence_credentials;
#[path = "sequence_cut_off.rs"]
pub(crate) mod sequence_cut_off;
#[path = "sequence_keys.rs"]
pub(crate) mod sequence_keys;
#[path = "sequence_member_keys.rs"]
pub(crate) mod sequence_member_keys;
#[path = "sign_in.rs"]
pub(crate) mod sign_in;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;
#[path = "vouch_record.rs"]
pub(crate) mod vouch_record;

/// Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Keys {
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
    /// What this installation shows of its sequence.
    state: Arc<coven_sync_base::SequenceState>,
    /// The source of the ids this installation makes.
    ids: coven_foundation::id_source::IdSourceRef,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
}

impl Keys {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        state: Arc<coven_sync_base::SequenceState>,
        ids: coven_foundation::id_source::IdSourceRef,
        waits: Arc<coven_sync_base::RetryWaits>,
    ) -> Self {
        Self { history, sequence, operations, database, storage, member, state, ids, waits }
    }

    /// The pass's steps from the member keys on: finish a member key
    /// replacement, then rotate the keys a removed device may have seen,
    /// with the member read again because the replacement may have changed
    /// it. Returns that member. The invites part's requests run before these
    /// steps, between the provider access and the member keys, so the parts
    /// above call this one after the access.
    pub async fn member_key_steps(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
    ) -> Result<MemberIdentity, SyncError> {
        self.resume_member_keys(session, ring).await?;
        let member = self.history.pass_member()?;
        self.rotate_exposed(session, ring, &member).await?;
        Ok(member)
    }
}
