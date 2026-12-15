//! The pass of the sequence: the one function that runs the steps of
//! `SequenceSync::pass` in their order, over the parts a caller reaches.

use crate::{SequenceHistory, Session};
use async_trait::async_trait;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_storage::StorageFailure;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SequenceStatus, SyncError};

/// The steps of a pass that read forward and send the queue: what the
/// sequence part runs.
#[async_trait]
pub trait ReadSteps: Send + Sync {
    /// The keyring, found through the key bootstrap.
    async fn ring(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
    ) -> Result<StoreKeyring, SyncError>;
    /// Read the slots after the applied one.
    async fn read_forward(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Settle the claim this device left open.
    async fn settle_open(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Send the queue's writes through slot `through`.
    async fn send_writes(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        through: u64,
    ) -> Result<(), SyncError>;
}

/// The steps of a pass that advance the operation journal and send the copies
/// it owes: what the operations part runs.
#[async_trait]
pub trait JournalSteps: Send + Sync {
    /// Advance each journaled operation.
    async fn resume_administration(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Send the copies other members are owed.
    async fn send_owed_copies(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
}

/// The steps of a pass that finish provider access, member key replacements
/// and rotations: what the keys part runs.
#[async_trait]
pub trait KeySteps: Send + Sync {
    /// Finish the provider access in the journal.
    async fn resume_access(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Finish the member key replacements in the journal.
    async fn resume_member_keys(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
    ) -> Result<(), SyncError>;
    /// Rotate the circle keys that a removed device may have seen.
    async fn rotate_exposed(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
}

/// The steps of a pass that finish invites, pairings and the gone devices'
/// requests: what the invites part runs.
#[async_trait]
pub trait InviteSteps: Send + Sync {
    /// Finish the invites in the journal.
    async fn resume_invites(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Finish the pairings in the journal.
    async fn resume_pairings(&self, session: &Session) -> Result<(), SyncError>;
    /// End the requests of devices that are gone.
    async fn end_gone_requests(
        &self,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
}

/// The steps of a pass that raise the schema, request snapshots and retain
/// slots, snapshots and files: what the retention part runs.
#[async_trait]
pub trait RetentionSteps: Send + Sync {
    /// Publish the schema raises this device may.
    async fn publish_raises(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Request the snapshots the store lacks.
    async fn request_snapshots(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Retain the slots.
    async fn retain_sequence(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Retain the snapshots.
    async fn retain_snapshots(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
    /// Retain the files.
    async fn retain_files(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError>;
}

/// The parts a pass runs. The shipped pass runs every part; a part's tests run
/// the pass through that part and the parts below it, which leave the others
/// out.
pub struct PassReach<'a> {
    history: &'a SequenceHistory,
    sequence: Option<&'a dyn ReadSteps>,
    operations: Option<&'a dyn JournalSteps>,
    keys: Option<&'a dyn KeySteps>,
    invites: Option<&'a dyn InviteSteps>,
    retention: Option<&'a dyn RetentionSteps>,
}

impl<'a> PassReach<'a> {
    /// A reach of the history alone.
    pub fn of(history: &'a SequenceHistory) -> Self {
        Self {
            history,
            sequence: None,
            operations: None,
            keys: None,
            invites: None,
            retention: None,
        }
    }

    /// The reach with the sequence part's steps.
    pub fn with_sequence(mut self, steps: &'a dyn ReadSteps) -> Self {
        self.sequence = Some(steps);
        self
    }

    /// The reach with the operations part's steps.
    pub fn with_operations(mut self, steps: &'a dyn JournalSteps) -> Self {
        self.operations = Some(steps);
        self
    }

    /// The reach with the keys part's steps.
    pub fn with_keys(mut self, steps: &'a dyn KeySteps) -> Self {
        self.keys = Some(steps);
        self
    }

    /// The reach with the invites part's steps.
    pub fn with_invites(mut self, steps: &'a dyn InviteSteps) -> Self {
        self.invites = Some(steps);
        self
    }

    /// The reach with the retention part's steps.
    pub fn with_retention(mut self, steps: &'a dyn RetentionSteps) -> Self {
        self.retention = Some(steps);
        self
    }

    /// Reach the current read end, publish this pass's captured eligible
    /// queue, then perform the effects of its applied administrative state,
    /// through the parts this reach has.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = self.history;
        let mut session = history.lock().await;
        // What earlier passes' slots left for this device's files goes out
        // in this pass, in a write of this device's own (§17.2).
        history.database.settle_files().await?;
        let waiting = history.database.waiting_snapshot_headers().await?;
        let first = waiting.first().map(|write| write.header.position);
        // What the queue lets out, if anything: a raise's capture and a
        // bound upload's hold keep later writes waiting (§6.3).
        let sendable = history
            .database
            .sendable_through()
            .await?
            .zip(first)
            .filter(|(through, first)| *through >= first.number);
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = match self.sequence {
            Some(sequence) => sequence.ring(&mut session, &member).await?,
            None => history.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?,
        };
        if let Some(sequence) = self.sequence {
            sequence.read_forward(&mut session, &mut ring, &member).await?;
        }
        history.check_admitted(&session, &member).await?;
        if let Some(sequence) = self.sequence {
            sequence.settle_open(&mut session, &mut ring, &member).await?;
        }
        history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let (Some(sequence), Some((through, first))) = (self.sequence, sendable) {
            // The queue's first write names a wait for its sealing key; a
            // later send that succeeds settles that condition.
            let subject = PendingSubject::Write(coven_merge::WriteId {
                device: first.device,
                number: first.number,
            });
            match sequence.send_writes(&mut session, &mut ring, &member, through).await {
                Ok(()) => history.database.clear_pending(subject).await?,
                Err(SyncError::KeyUnavailable { audience, key }) => {
                    let holders =
                        Some(session.history().key_holders(&audience, key, member.member()));
                    history
                        .database
                        .record_pending(PendingRecord::new(
                            subject,
                            PendingReason::KeyUnavailable { audience, key, holders },
                        ))
                        .await?;
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(operations) = self.operations {
            operations.resume_administration(&mut session, &mut ring, &member).await?;
        }
        // Provider work, rotation and retention send for this installation;
        // one still loading before its registration sends none of them.
        if history.registered(&session) {
            if let Some(keys) = self.keys {
                keys.resume_access(&mut session, &mut ring, &member).await?;
            }
            if let Some(invites) = self.invites {
                invites.resume_invites(&mut session, &mut ring, &member).await?;
                invites.resume_pairings(&session).await?;
                invites.end_gone_requests(&session, &member).await?;
            }
            if let Some(keys) = self.keys {
                keys.resume_member_keys(&mut session, &mut ring).await?;
            }
            let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
            if let Some(keys) = self.keys {
                keys.rotate_exposed(&mut session, &mut ring, &member).await?;
            }
            if let Some(operations) = self.operations {
                operations.send_owed_copies(&mut session, &mut ring, &member).await?;
            }
            if let Some(retention) = self.retention {
                retention.publish_raises(&mut session, &mut ring, &member).await?;
                // A snapshot announced here is named by this pass's floor write.
                retention.request_snapshots(&mut session, &mut ring, &member).await?;
                retention.retain_sequence(&mut session, &mut ring, &member).await?;
                retention.retain_snapshots(&mut session, &mut ring, &member).await?;
                retention.retain_files(&session, &ring, &member).await?;
            }
        }
        let status = SequenceStatus::Synced { through: session.through() };
        history.state.set(status.clone());
        Ok(status)
    }
}
