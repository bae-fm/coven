//! Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{SequenceHistory, Session};
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;

/// Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Keys {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
    pub(crate) operations: Operations,
}

impl Keys {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory, sequence: Sequence, operations: Operations) -> Self {
        Self { history, sequence, operations }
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
