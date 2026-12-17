//! Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{SequenceHistory, Session};
use coven_sync_keys::Keys;
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;

/// Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Invites {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
    pub(crate) operations: Operations,
    pub(crate) keys: Keys,
}

impl Invites {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        keys: Keys,
    ) -> Self {
        Self { history, sequence, operations, keys }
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
