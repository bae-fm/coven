//! The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies.

use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{Session, SequenceHistory};
use coven_sync_sequence::Sequence;

/// The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Operations {
    /// The handles and the session of this installation.
    pub history: SequenceHistory,
    /// Reading forward and claims.
    pub sequence: Sequence,
}

impl Operations {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory, sequence: Sequence) -> Self {
        Self { history, sequence }
    }

    /// The front of every pass: the sequence's reads and send, then the
    /// advance of each journaled operation. Returns the keyring and member
    /// the steps after it run with, or none when this installation is still
    /// loading before its registration, which sends no later step.
    pub async fn begin_pass(
        &self,
        session: &mut Session,
    ) -> Result<Option<(StoreKeyring, MemberIdentity)>, SyncError> {
        let (mut ring, member) = self.sequence.read_and_send(session).await?;
        self.resume_administration(session, &mut ring, &member).await?;
        Ok(self.history.registered(session).then_some((ring, member)))
    }

    /// The pass's steps through the operations part and the parts below it.
    /// The owed copies come after the steps of every part above this one
    /// (key rotation replaces member keys that the copies seal to), so the
    /// parts above name them in their own steps and not here.
    pub async fn pass_steps(
        &self,
        session: &mut Session,
    ) -> Result<Option<(StoreKeyring, MemberIdentity)>, SyncError> {
        let Some((mut ring, member)) = self.begin_pass(session).await? else {
            return Ok(None);
        };
        self.send_owed_copies(session, &mut ring, &member).await?;
        Ok(Some((ring, member)))
    }
}
