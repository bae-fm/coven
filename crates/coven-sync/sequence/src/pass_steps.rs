//! The steps of a pass that read forward and send the queue, as the pass runs
//! them through the history.

use crate::Sequence;
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{ReadSteps, Session};

#[async_trait]
impl ReadSteps for Sequence {
    async fn ring(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
    ) -> Result<StoreKeyring, SyncError> {
        Sequence::ring(self, session, member).await
    }

    async fn read_forward(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Sequence::read_forward(self, session, ring, member).await
    }

    async fn settle_open(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Sequence::settle_open(self, session, ring, member).await.map(drop)
    }

    async fn send_writes(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        through: u64,
    ) -> Result<(), SyncError> {
        Sequence::send_writes(self, session, ring, member, through).await
    }
}
