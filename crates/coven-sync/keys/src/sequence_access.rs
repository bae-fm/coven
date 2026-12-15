//! Provider requests follow intentions committed with authenticated membership.
use crate::Keys;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_database::OperationId;
use coven_format::MemberAccess;
use coven_sync_base::{OperationKind, PendingReason, PendingRecord, PendingSubject, SyncError};
use coven_sync_history::Session;

impl Keys {
    /// Refuse `access` as this member's own where history would refuse
    /// recording it (format.md D6). A restore checks before registering its
    /// device, so a member who could never record the access it signed in
    /// with leaves no device behind (§20.9).
    pub async fn check_access(&self, access: &MemberAccess) -> Result<(), SyncError> {
        let member =
            self.history.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        let session = self.history.lock().await;
        Ok(session.history().access_allowed(member.member(), access)?)
    }

    /// Finish the provider access in the journal, as a pass does.
    pub async fn resume_access(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        for record in self.history.database.operations().await? {
            if record.kind != operation_kind::PROVIDER_ACCESS
                || !self.history.operation_ready(&record, ring).await?
            {
                continue;
            }
            let scope = self.history.waits.begin_attempt(record.id);
            let result = coven_database::in_commit_scope(
                scope,
                self.apply_access(session, ring, member, record.id),
            )
            .await;
            self.history
                .settle_resumed(record.id, OperationKind::RevokeAccess, result, ring)
                .await?;
        }
        Ok(())
    }

    /// Apply the provider access an invite's share grants.
    pub async fn apply_access(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        id: OperationId,
    ) -> Result<(), SyncError> {
        loop {
            self.history.state.check()?;
            let record = self
                .history
                .database
                .operation(id)
                .await?
                .ok_or(coven_database::DbError::OperationChanged(id))?;
            let account: String = serde_json::from_slice(&record.data)?;
            let condition = |reason| {
                PendingRecord::new(
                    PendingSubject::Operation { id, kind: OperationKind::RevokeAccess },
                    reason,
                )
            };
            // Only the owner's devices record provider work (`provider_access`).
            if !session.history().owns_storage(member.member()) {
                return Err(coven_database::DbError::Invariant {
                    what: "provider work runs on a device whose member's account holds the store",
                }
                .into());
            }
            let target = if record.last_step == coven_database::REQUEST_FIXED_STEP {
                self.history
                    .database
                    .provider_access(account.clone())
                    .await?
                    .and_then(|state| state.request)
                    .and_then(|request| request.target)
                    .ok_or(coven_database::DbError::DamagedDatabase)?
            } else {
                self.history
                    .database
                    .start_provider_request::<PendingRecord>(account.clone(), id)
                    .await?
            };
            let invitation = if target {
                match self.history.storage.grant_access(&account).await? {
                    coven_storage::AccessGrant::Granted { invitation } => {
                        Some(invitation.encode()?)
                    }
                    coven_storage::AccessGrant::CreateAccessKey => {
                        return Err(coven_storage::StorageFailure::InvalidConfiguration
                            .with_source("account sharing cannot create an S3 key")
                            .into())
                    }
                }
            } else {
                let shares = self.history.storage.revoke_access(&account).await?;
                if !shares.is_empty() {
                    let pending = condition(PendingReason::AccessRemains {
                        account: account.clone(),
                        shares,
                    });
                    if self
                        .history
                        .database
                        .fail_provider_request(account, id, record.data, pending.clone())
                        .await?
                    {
                        return Err(SyncError::Pending(Box::new(pending)));
                    }
                    // An entry intends the account shared again: grant it.
                    continue;
                }
                None
            };
            self.sequence.read_forward(session, ring, member).await?;
            if self
                .history
                .database
                .complete_provider_request::<PendingRecord>(account, id, target, invitation)
                .await?
            {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
#[path = "sequence_access_tests.rs"]
mod tests;
