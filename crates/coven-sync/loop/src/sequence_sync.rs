//! The sequence of one installation: the owner the app's code keeps, and the
//! history and facets that read, apply, claim and retain it.

use coven_crypto::{
    custody::{KeySession, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::{LoadStep, StoreDatabase};
use coven_foundation::id_source::DeviceId;
use coven_storage::Storage;
use coven_sync_base::{SequenceState, SequenceStatus, SyncError};
use coven_sync_history::SequenceHistory;
use coven_sync_invites::Invites;
use coven_sync_keys::Keys;
use coven_sync_operations::Operations;
use coven_sync_retention::Retention;
use coven_sync_sequence::Sequence;
use std::sync::Arc;

/// Owns sequence progress. App commits use the database independently; every
/// publisher shares this owner's serialization and actual blocked state. The
/// parts of its work are its facets, each of which keeps the parts of this
/// owner below it.
#[derive(Clone)]
pub struct SequenceSync {
    pub(crate) history: SequenceHistory,
    sequence: Sequence,
    operations: Operations,
    keys: Keys,
    invites: Invites,
    retention: Retention,
}

impl SequenceSync {
    /// Reconstruct historical bindings once from committed originals. It
    /// performs no provider request and grants no sending authority.
    pub async fn open(
        database: StoreDatabase,
        storage: Arc<dyn Storage>,
        directory: coven_foundation::files::StoreDir,
        device: DeviceId,
        keys: Arc<KeySession<StoreKeyring>>,
        member: Arc<KeySession<MemberIdentity>>,
        person: Arc<PersonEntries>,
        state: Arc<SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        ids: coven_foundation::id_source::IdSourceRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        files: coven_sync_files::Files,
    ) -> Result<Self, SyncError> {
        let history = SequenceHistory::open(
            database, storage, directory, device, keys, member, person, state, clock, ids, waits,
            files,
        )
        .await?;
        Ok(Self::over(history))
    }

    /// Use candidate credentials while retaining this installation's exact
    /// progress and serialization. Failed setup can keep the old provider
    /// without replaying history the candidate already applied.
    pub fn reconnect(&self, storage: Arc<dyn Storage>) -> Self {
        Self::over(self.history.reconnect(storage))
    }

    /// The facets over `history`, each over the parts below it.
    pub(crate) fn over(history: SequenceHistory) -> Self {
        let sequence = Sequence::new(history.clone());
        let operations = Operations::new(history.clone(), sequence.clone());
        let keys = Keys::new(history.clone(), sequence.clone(), operations.clone());
        let invites =
            Invites::new(history.clone(), sequence.clone(), operations.clone(), keys.clone());
        let retention = Retention::new(history.clone(), sequence.clone(), operations.clone());
        Self { history, sequence, operations, keys, invites, retention }
    }

    /// The history, for the passes of a part's test support.
    #[cfg(test)]
    pub(crate) fn history(&self) -> &SequenceHistory {
        &self.history
    }

    /// Reading forward, claims and the queue's sends, unlocking and the key
    /// bootstrap.
    pub fn sequence(&self) -> &Sequence {
        &self.sequence
    }

    /// The operation journal and the steps of each kind of operation.
    pub fn operations(&self) -> &Operations {
        &self.operations
    }

    /// Key rotation, member key replacement, provider access and credentials.
    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    /// Invites, pairings and the joining device's side.
    pub fn invites(&self) -> &Invites {
        &self.invites
    }

    /// Snapshot requests, raises and the retention of slots, snapshots and
    /// files.
    pub fn retention(&self) -> &Retention {
        &self.retention
    }

    /// The steps `unlock` reports as it loads the store from storage, each
    /// with how much of it is done (§13.4). Passes report none.
    pub fn subscribe_progress(&self) -> coven_foundation::progress::ProgressWatch<LoadStep> {
        self.history.progress.watch()
    }

    /// Reach the current read end, publish this pass's captured eligible queue,
    /// then perform the effects of its applied administrative state.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        let (member, queued) = history.begin_pass().await?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        history.check_admitted(&session, &member).await?;
        self.sequence.settle_open(&mut session, &mut ring, &member).await?;
        history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let Some(queued) = &queued {
            let sent =
                self.sequence.send_writes(&mut session, &mut ring, &member, queued.through()).await;
            history.settle_send(&session, &member, queued, sent).await?;
        }
        self.operations.resume_administration(&mut session, &mut ring, &member).await?;
        // Provider work, rotation and retention send for this installation;
        // one still loading before its registration sends none of them.
        if history.registered(&session) {
            self.keys.resume_access(&mut session, &mut ring, &member).await?;
            self.invites.resume_invites(&mut session, &mut ring, &member).await?;
            self.invites.resume_pairings(&session).await?;
            self.invites.end_gone_requests(&session, &member).await?;
            self.keys.resume_member_keys(&mut session, &mut ring).await?;
            let member = history.pass_member()?;
            self.keys.rotate_exposed(&mut session, &mut ring, &member).await?;
            self.operations.send_owed_copies(&mut session, &mut ring, &member).await?;
            self.retention.publish_raises(&mut session, &mut ring, &member).await?;
            // A snapshot announced here is named by this pass's floor write.
            self.retention.request_snapshots(&mut session, &mut ring, &member).await?;
            self.retention.retain_sequence(&mut session, &mut ring, &member).await?;
            self.retention.retain_snapshots(&mut session, &mut ring, &member).await?;
            self.retention.retain_files(&session, &ring, &member).await?;
        }
        Ok(history.end_pass(&session))
    }
}

#[cfg(test)]
#[path = "sequence_sync_tests.rs"]
pub(crate) mod tests;
