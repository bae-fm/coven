//! The steps of a pass that finish invites, pairings and the gone devices'
//! requests, as the pass runs them through the history.

use crate::Invites;
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{InviteSteps, Session};

#[async_trait]
impl InviteSteps for Invites {
    async fn resume_invites(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Invites::resume_invites(self, session, ring, member).await
    }

    async fn resume_pairings(&self, session: &Session) -> Result<(), SyncError> {
        Invites::resume_pairings(self, session).await
    }

    async fn end_gone_requests(
        &self,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Invites::end_gone_requests(self, session, member).await
    }
}
