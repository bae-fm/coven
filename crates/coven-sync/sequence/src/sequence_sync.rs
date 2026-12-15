//! The sequence of one installation: the owner the app's code keeps, and the
//! history and facets that read, apply, claim and retain it.

use coven_crypto::{
    custody::{KeySession, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::{LoadStep, StoreDatabase};
use coven_foundation::id_source::DeviceId;
use coven_storage::{Storage, StorageFailure};
use coven_sync_base::{
    PendingReason, PendingRecord, PendingSubject, SequenceState, SequenceStatus, SyncError,
};
use std::sync::Arc;

/// Owns sequence progress. App commits use the database independently; every
/// publisher shares this owner's serialization and actual blocked state. The
/// parts of its work are its facets, each of which keeps the parts of this
/// owner below it.
#[derive(Clone)]
pub struct SequenceSync {
    history: SequenceHistory,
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
    fn over(history: SequenceHistory) -> Self {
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
        let mut session = self.history.lock().await;
        // What earlier passes' slots left for this device's files goes out
        // in this pass, in a write of this device's own (§17.2).
        self.history.database.settle_files().await?;
        let waiting = self.history.database.waiting_snapshot_headers().await?;
        let first = waiting.first().map(|write| write.header.position);
        // What the queue lets out, if anything: a raise's capture and a
        // bound upload's hold keep later writes waiting (§6.3).
        let sendable = self
            .history
            .database
            .sendable_through()
            .await?
            .zip(first)
            .filter(|(through, first)| *through >= first.number);
        let member = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        self.history.check_admitted(&session, &member).await?;
        self.sequence.settle_open(&mut session, &mut ring, &member).await?;
        self.history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let Some((through, first)) = sendable {
            // The queue's first write names a wait for its sealing key; a
            // later send that succeeds settles that condition.
            let subject = PendingSubject::Write(coven_merge::WriteId {
                device: first.device,
                number: first.number,
            });
            match self.sequence.send_writes(&mut session, &mut ring, &member, through).await {
                Ok(()) => self.history.database.clear_pending(subject).await?,
                Err(SyncError::KeyUnavailable { audience, key }) => {
                    let holders =
                        Some(session.history().key_holders(&audience, key, member.member()));
                    self.history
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
        self.operations.resume_administration(&mut session, &mut ring, &member).await?;
        // Provider work, rotation and retention send for this installation;
        // one still loading before its registration sends none of them.
        if self.history.registered(&session) {
            self.keys.resume_access(&mut session, &mut ring, &member).await?;
            self.invites.resume_invites(&mut session, &mut ring, &member).await?;
            self.invites.resume_pairings(&session).await?;
            self.invites.end_gone_requests(&session, &member).await?;
            self.keys.resume_member_keys(&mut session, &mut ring).await?;
            let member = self
                .history
                .member
                .read()?
                .ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
            self.keys.rotate_exposed(&mut session, &mut ring, &member).await?;
            self.operations.send_owed_copies(&mut session, &mut ring, &member).await?;
            self.retention.publish_raises(&mut session, &mut ring, &member).await?;
            // A snapshot announced here is named by this pass's floor write.
            self.retention.request_snapshots(&mut session, &mut ring, &member).await?;
            self.retention.retain_sequence(&mut session, &mut ring, &member).await?;
            self.retention.retain_snapshots(&mut session, &mut ring, &member).await?;
            self.retention.retain_files(&session, &ring, &member).await?;
        }
        let status = SequenceStatus::Synced { through: session.through() };
        self.history.state.set(status.clone());
        Ok(status)
    }
}

#[path = "access_key_wait.rs"]
mod access_key_wait;
#[path = "admin_journal.rs"]
pub(crate) mod admin_journal;
pub(crate) use admin_journal::registered;
#[path = "invites_facet.rs"]
mod invites_facet;
pub use invites_facet::Invites;
#[path = "key_preparation.rs"]
pub(crate) mod key_preparation;
#[path = "keys_facet.rs"]
mod keys_facet;
pub use keys_facet::Keys;
#[path = "operation_state.rs"]
mod operation_state;
#[path = "operations_facet.rs"]
mod operations_facet;
pub use operations_facet::Operations;
#[path = "retention_facet.rs"]
mod retention_facet;
pub use retention_facet::Retention;
#[path = "sequence_facet.rs"]
mod sequence_facet;
pub use sequence_facet::Sequence;
#[path = "sequence_history.rs"]
mod sequence_history;
pub(crate) use sequence_history::next_slot;
pub(crate) use sequence_history::SequenceHistory;
#[path = "session.rs"]
mod session;
pub(crate) use session::Session;
#[path = "snapshot_metadata.rs"]
mod snapshot_metadata;
#[path = "stuck_key_scan.rs"]
mod stuck_key_scan;
pub(crate) use operation_state::OperationState;
#[path = "sequence_access.rs"]
mod sequence_access;
#[path = "sequence_access_keys.rs"]
mod sequence_access_keys;
#[path = "sequence_bootstrap.rs"]
pub(crate) mod sequence_bootstrap;
#[path = "sequence_claim.rs"]
mod sequence_claim;
#[path = "sequence_copies.rs"]
pub(crate) mod sequence_copies;
#[path = "sequence_credentials.rs"]
mod sequence_credentials;
#[path = "sequence_cut_off.rs"]
mod sequence_cut_off;
#[path = "sequence_files.rs"]
mod sequence_files;
#[path = "sequence_gone_requests.rs"]
mod sequence_gone_requests;
#[path = "sequence_gone_storage.rs"]
mod sequence_gone_storage;
#[path = "sequence_invites.rs"]
pub(crate) mod sequence_invites;
#[path = "sequence_join.rs"]
pub(crate) mod sequence_join;
#[path = "sequence_keys.rs"]
mod sequence_keys;
#[path = "sequence_member_keys.rs"]
mod sequence_member_keys;
#[path = "sequence_operations.rs"]
pub(crate) mod sequence_operations;
#[path = "sequence_own_membership.rs"]
mod sequence_own_membership;
#[path = "sequence_pairings.rs"]
pub(crate) mod sequence_pairings;
pub use sequence_own_membership::{registration_journaled, removal_journaled};
#[path = "sequence_raises.rs"]
mod sequence_raises;
#[path = "sequence_read.rs"]
mod sequence_read;
#[path = "sequence_reload.rs"]
pub(crate) mod sequence_reload;
#[path = "sequence_retention.rs"]
pub(crate) mod sequence_retention;
#[path = "sequence_retry.rs"]
mod sequence_retry;
pub(crate) use sequence_retry::{make_retry_due, OperationFailure};
#[path = "sequence_snapshots.rs"]
mod sequence_snapshots;
#[path = "slot_reading.rs"]
mod slot_reading;
use slot_reading::SlotReading;
#[path = "slot_reads.rs"]
mod slot_reads;
pub(crate) use slot_reads::SlotReads;
#[path = "snapshot_capture.rs"]
pub(crate) mod snapshot_capture;
#[path = "snapshot_file_scan.rs"]
mod snapshot_file_scan;
#[path = "snapshot_staged.rs"]
mod snapshot_staged;
#[path = "snapshot_upload.rs"]
mod snapshot_upload;
#[path = "sync_loop.rs"]
pub(crate) mod sync_loop;

#[cfg(test)]
#[path = "sequence_sync_tests.rs"]
pub(crate) mod tests;
