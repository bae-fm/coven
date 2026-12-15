//! The steps of a pass that raise the schema, request snapshots and retain
//! slots, snapshots and files, as the pass runs them through the history.

use crate::Retention;
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{RetentionSteps, Session};

#[async_trait]
impl RetentionSteps for Retention {
    async fn publish_raises(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Retention::publish_raises(self, session, ring, member).await
    }

    async fn request_snapshots(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Retention::request_snapshots(self, session, ring, member).await
    }

    async fn retain_sequence(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Retention::retain_sequence(self, session, ring, member).await
    }

    async fn retain_snapshots(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Retention::retain_snapshots(self, session, ring, member).await
    }

    async fn retain_files(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Retention::retain_files(self, session, ring, member).await
    }
}
