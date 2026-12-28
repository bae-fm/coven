//! Fresh audience keys enter custody only after their operation records them.
use coven_sync_operations::KeyPreparation;

use crate::Keys;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_format::admin::StoreChange;
use coven_foundation::id_source::{CircleId, KeyId, MemberId};
use coven_merge::Audience;
use coven_sync_base::SyncError;
use coven_sync_history::Session;
use coven_sync_operations::Request;

impl Keys {
    /// Replace an audience key through the administrative journal.
    pub async fn rotate_key(&self, audience: Audience) -> Result<(), SyncError> {
        let key = KeyId(self.ids.new_id());
        self.run_key(KeyPreparation::Rotation { audience, key }).await
    }

    /// Remove `member` from `circle`, replacing the circle's key in the same
    /// entry (§15.8), through the administrative journal.
    pub async fn remove_circle_member(
        &self,
        circle: CircleId,
        member: MemberId,
    ) -> Result<(), SyncError> {
        let key = KeyId(self.ids.new_id());
        self.run_key(KeyPreparation::CircleRemoval { circle, member, key }).await
    }

    async fn run_key(&self, target: KeyPreparation) -> Result<(), SyncError> {
        let owner = self.clone();
        // The owned task survives cancellation of the app's waiter, as an
        // operation's submission does.
        let rotating = async move {
            let mut session = owner.history.lock().await;
            let member =
                owner.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
            let mut ring = owner.sequence.ring(&mut session, &member).await?;
            owner.sequence.read_forward(&mut session, &mut ring, &member).await?;
            owner.sequence.settle_open(&mut session, &mut ring, &member).await?;
            owner.operations.resume_administration(&mut session, &mut ring, &member).await?;
            owner.install_key(&mut session, &mut ring, &member, target).await
        };
        // Closing the store drops it where it waits; what it journaled goes
        // on as the store opens again.
        let database = self.database.clone();
        let running = async move { database.until_closing(rotating).await? };
        coven_foundation::task::spawn_completing(
            "replace a key",
            self.database.bugs().clone(),
            running,
        )
        .await?
    }
    async fn install_key(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        target: KeyPreparation,
    ) -> Result<(), SyncError> {
        let id = self.operations.start_request_row(Request::Key(target), "key").await?;
        self.operations.run_administration(session, ring, member, id).await?.into_slot().map(drop)
    }
    /// Rotate the circle keys that a removed device may have seen, as a pass does.
    pub async fn rotate_exposed(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        for audience in session.history().introduced_audiences() {
            if coven_sync_base::effects::belongs(
                &session.history().state,
                &audience,
                &member.member(),
            ) && session
                .history()
                .introductions
                .iter()
                .rev()
                .find(|intro| intro.audience == audience)
                .is_some_and(|intro| session.history().exposed(&audience, intro.key))
            {
                let rotates = |request: &Request| {
                    matches!(request,
                    Request::Change(StoreChange::RotateKey { audience: rotated, .. })
                    | Request::Key(KeyPreparation::Rotation { audience: rotated, .. })
                    if *rotated == audience)
                };
                // A journaled rotation resumes under its own backoff.
                if self.operations.journaled(rotates).await?.is_some() {
                    continue;
                }
                let key = KeyId(self.ids.new_id());
                let target = KeyPreparation::Rotation { audience: audience.clone(), key };
                let result = self.install_key(session, ring, member, target).await;
                self.operations.own_work(result, rotates).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sequence_keys_tests.rs"]
mod tests;
