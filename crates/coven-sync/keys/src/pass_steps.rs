//! The steps of a pass that finish provider access, member key replacements
//! and rotations, as the pass runs them through the history.

use crate::Keys;
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_sync_base::SyncError;
use coven_sync_history::{KeySteps, Session};

#[async_trait]
impl KeySteps for Keys {
    async fn resume_access(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Keys::resume_access(self, session, ring, member).await
    }

    async fn resume_member_keys(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
    ) -> Result<(), SyncError> {
        Keys::resume_member_keys(self, session, ring).await
    }

    async fn rotate_exposed(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        Keys::rotate_exposed(self, session, ring, member).await
    }
}
