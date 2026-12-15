//! The invites part's test support: its pass, and the calls of the app's
//! write steps that tests of invites, pairings, circles and member keys make.

use super::Parts;
use crate::sequence_sync::Invites;
use coven_database::{OperationId, SqlContext};
use coven_format::admin::MemberRole;
use coven_foundation::id_source::{InviteId, MemberId};
use coven_sync_base::operation_outcome::SettledByPass;
use coven_sync_base::{
    InviteAccess, InviteLifetime, JoinRequest, PendingRecord, SequenceStatus, SyncError,
};
use std::sync::Arc;

use crate::sequence_sync::sequence_invites::{Invite, NewInvite};

impl Invites {
    /// The steps of `SequenceSync::pass` that this part and the parts below
    /// it run, in the pass's order.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        Parts {
            history: &self.history,
            sequence: Some(&self.sequence),
            operations: Some(&self.operations),
            keys: Some(&self.keys),
            invites: Some(self),
            retention: None,
        }
        .pass()
        .await
    }

    /// Make an invite for a new person as the app's write step does, then
    /// run a pass, and return the invite once it shows its code, or its
    /// pending record as the error.
    pub async fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
    ) -> Result<Invite, SyncError> {
        self.made_invite(NewInvite::person(role, access, lifetime, "Ana".to_owned())).await
    }
    /// Make an invite for a member's new keys as `add_device_for` does, and
    /// run it as `create_invite` does.
    pub async fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
    ) -> Result<Invite, SyncError> {
        self.made_invite(NewInvite::member_keys(member, access, lifetime, "Ana".to_owned())).await
    }
    async fn made_invite(&self, made: NewInvite) -> Result<Invite, SyncError> {
        let steps = self.operation_steps();
        let location = self.history.storage.config().clone();
        coven_storage::record_config(&self.history.directory, &location)?;
        let (invite, _, operation) =
            self.history.database.write_as(move |sql| steps.create_invite(&sql, made)).await?;
        self.pass().await?;
        let shown = self.history.database.read(Invite::list).await?.into_iter().find(|listed| {
            listed.id == invite && !matches!(listed.stage, coven_sync_base::InviteStage::Granting)
        });
        if let Some(shown) = shown {
            return Ok(shown);
        }
        match self.history.database.operation_pending::<PendingRecord>(operation).await? {
            Some(pending) => Err(SyncError::Pending(Box::new(pending))),
            None => Err(SyncError::InvitationChanged),
        }
    }
    /// Approve the request as the app's write step does, then run the pass
    /// that binds it, returning its rejection as the error.
    pub async fn approve_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        use coven_sync_base::operation_outcome::SettledByPass as _;
        let request = request.clone();
        let steps = self.operation_steps();
        let outcome: coven_database::ChangeOutcome = self
            .journal_and_pass(move |sql| steps.approve_join_request(sql, &request).map(Some))
            .await?
            .expect("an approval always journals its binding");
        outcome.settled()
    }
    /// Decline the request as the app's write step does, then run the pass
    /// that deletes it.
    pub async fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        let request = request.clone();
        let steps = self.operation_steps();
        self.settle_and_pass(move |sql| steps.decline_join_request(sql, &request)).await
    }
    /// Cancel the invite as the app's write step does, then run the pass
    /// that deletes its request.
    pub async fn cancel_invite(&self, invite: InviteId) -> Result<(), SyncError> {
        let steps = self.operation_steps();
        self.settle_and_pass(move |sql| steps.cancel_invite(sql, invite)).await
    }
    async fn settle_and_pass(
        &self,
        step: impl FnOnce(&SqlContext<'_, '_>) -> Result<(), SyncError> + Send + 'static,
    ) -> Result<(), SyncError> {
        self.history.database.write_as(move |sql| step(&sql)).await?;
        self.pass().await.map(drop)
    }
    /// The app's write steps over this owner's own fields, for tests that
    /// run a step beside the pass.
    pub fn operation_steps(&self) -> crate::OperationSteps {
        // Custody holding no storage credentials: these tests give an
        // invite's key in the call.
        let keychain = coven_crypto::custody::Keychain::in_memory("operation steps").unwrap();
        let credentials = crate::DeviceCredentials::new(
            Arc::new(coven_crypto::custody::StoreKeychain::new(
                keychain.clone(),
                self.history.store(),
            )),
            Arc::new(coven_crypto::custody::PersonEntries::new(keychain, self.history.store())),
            self.history.directory.clone(),
            None,
        );
        crate::OperationSteps::new(
            self.history.device,
            self.history.member.clone(),
            self.history.ids.clone(),
            self.history.clock.clone(),
            self.history.directory.clone(),
            Arc::new(credentials),
            self.history.waits.clone(),
            self.history.state.clone(),
        )
    }

    /// Run one of the app's journal steps in a write of its own, then a
    /// pass, and return the operation's outcome as `coven_operations` lists
    /// it, read as `O`, the outcome type of its kind; `None` when the step
    /// journaled nothing.
    pub async fn journal_and_pass<O: coven_database::types::FromSql + Send + 'static>(
        &self,
        step: impl FnOnce(&coven_database::SqlContext<'_, '_>) -> Result<Option<OperationId>, SyncError>
            + Send
            + 'static,
    ) -> Result<Option<O>, SyncError> {
        let journaled = self.history.database.write_as(move |sql| step(&sql)).await?;
        let Some(id) = journaled else {
            return Ok(None);
        };
        self.pass().await?;
        let outcome = self
            .history
            .database
            .read(move |sql| {
                Ok::<_, coven_database::DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations WHERE operation=?1",
                    [id.0],
                    |row| row.get::<_, O>(0),
                )?)
            })
            .await?;
        Ok(Some(outcome))
    }

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(
        &self,
        name: String,
    ) -> Result<coven_foundation::id_source::CircleId, SyncError> {
        let steps = self.operation_steps();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let outcome: coven_sync_base::FreshChangeOutcome = self
            .journal_and_pass(move |sql| {
                let (circle, operation) = steps.create_circle(sql, name)?;
                sender.send(circle).expect("the caller waits");
                Ok(Some(operation))
            })
            .await?
            .expect("making a circle always journals");
        outcome.settled()?;
        Ok(receiver.await.expect("the step sent the circle"))
    }

    /// Publish a prepared public pair for another active member, journaled
    /// by the app's write step, then run a pass that settles it, returning
    /// its rejection as the error.
    pub async fn replace_member_keys_for(
        &self,
        member: coven_foundation::id_source::MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        let steps = self.operation_steps();
        let outcome: Option<coven_sync_base::FreshChangeOutcome> = self
            .journal_and_pass(move |sql| steps.replace_member_keys_for(sql, member, keys))
            .await?;
        outcome.map_or(Ok(()), SettledByPass::settled)
    }
}
