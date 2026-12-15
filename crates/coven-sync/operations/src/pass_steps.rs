//! The steps of a pass that advance the operation journal and send the copies
//! it owes, as the pass runs them through the history.

use crate::Operations;
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{JournalSteps, Session};

#[async_trait]
impl JournalSteps for Operations {
    async fn resume_administration(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Operations::resume_administration(self, session, ring, member).await
    }

    async fn send_owed_copies(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Operations::send_owed_copies(self, session, ring, member).await
    }
}
