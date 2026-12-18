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

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "sync_loop.rs"]
pub(crate) mod sync_loop;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// Owns sequence progress. App commits use the database independently; every
/// publisher shares this owner's serialization and actual blocked state. The
/// parts of its work are its facets, each of which keeps the parts of this
/// owner below it and the dependencies it reads.
#[derive(Clone)]
pub struct SequenceSync {
    history: SequenceHistory,
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn coven_storage::Storage>,
    /// The store's directory.
    directory: coven_foundation::files::StoreDir,
    /// This installation's device.
    device: coven_foundation::id_source::DeviceId,
    /// Custody of the store's keyring.
    store_keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
    /// Custody of the member's identity.
    member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
    /// The person's restore code and S3 key.
    person: Arc<coven_crypto::custody::PersonEntries>,
    /// What this installation shows of its sequence.
    state: Arc<coven_sync_base::SequenceState>,
    /// The clock the sequence's waits and records read.
    clock: coven_foundation::clock::ClockRef,
    /// The source of the ids this installation makes.
    ids: coven_foundation::id_source::IdSourceRef,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
    /// The store's file transfers.
    files: coven_sync_files::Files,
    /// The steps `unlock` reports as it loads the store (§13.4).
    progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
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
        store_keys: Arc<KeySession<StoreKeyring>>,
        member: Arc<KeySession<MemberIdentity>>,
        person: Arc<PersonEntries>,
        state: Arc<SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        ids: coven_foundation::id_source::IdSourceRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        files: coven_sync_files::Files,
    ) -> Result<Self, SyncError> {
        let progress = coven_foundation::progress::ProgressChannel::new();
        let history = SequenceHistory::open(
            database.clone(),
            storage.clone(),
            directory.clone(),
            device,
            store_keys.clone(),
            member.clone(),
            person.clone(),
            state.clone(),
            clock.clone(),
            waits.clone(),
            progress.clone(),
        )
        .await?;
        Ok(Self::over(
            history, database, storage, directory, device, store_keys, member, person, state,
            clock, ids, waits, files, progress,
        ))
    }

    /// Use candidate credentials while retaining this installation's exact
    /// progress and serialization. Failed setup can keep the old provider
    /// without replaying history the candidate already applied.
    pub fn reconnect(&self, storage: Arc<dyn Storage>) -> Self {
        Self::over(
            self.history.reconnect(storage.clone()),
            self.database.clone(),
            storage,
            self.directory.clone(),
            self.device,
            self.store_keys.clone(),
            self.member.clone(),
            self.person.clone(),
            self.state.clone(),
            self.clock.clone(),
            self.ids.clone(),
            self.waits.clone(),
            self.files.clone(),
            self.progress.clone(),
        )
    }

    /// The facets over `history`, each over the parts below it and the
    /// dependencies its own code reads.
    pub(crate) fn over(
        history: SequenceHistory,
        database: StoreDatabase,
        storage: Arc<dyn coven_storage::Storage>,
        directory: coven_foundation::files::StoreDir,
        device: coven_foundation::id_source::DeviceId,
        store_keys: Arc<coven_crypto::custody::KeySession<coven_crypto::StoreKeyring>>,
        member: Arc<coven_crypto::custody::KeySession<coven_crypto::MemberIdentity>>,
        person: Arc<coven_crypto::custody::PersonEntries>,
        state: Arc<coven_sync_base::SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        ids: coven_foundation::id_source::IdSourceRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        files: coven_sync_files::Files,
        progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
    ) -> Self {
        let sequence = Sequence::new(
            history.clone(),
            database.clone(),
            storage.clone(),
            store_keys.clone(),
            member.clone(),
            device,
            state.clone(),
            clock.clone(),
            waits.clone(),
            progress.clone(),
        );
        let operations = Operations::new(
            history.clone(),
            sequence.clone(),
            database.clone(),
            storage.clone(),
            store_keys.clone(),
            member.clone(),
            directory.clone(),
            device,
            state.clone(),
            waits.clone(),
        );
        let keys = Keys::new(
            history.clone(),
            sequence.clone(),
            operations.clone(),
            database.clone(),
            storage.clone(),
            member.clone(),
            state.clone(),
            ids.clone(),
            waits.clone(),
        );
        let invites = Invites::new(
            history.clone(),
            sequence.clone(),
            operations.clone(),
            keys.clone(),
            database.clone(),
            storage.clone(),
            store_keys.clone(),
            member.clone(),
            device,
            state.clone(),
            clock.clone(),
            waits.clone(),
            progress.clone(),
        );
        let retention = Retention::new(
            history.clone(),
            sequence.clone(),
            operations.clone(),
            database.clone(),
            storage.clone(),
            member.clone(),
            directory.clone(),
            device,
            state.clone(),
            clock.clone(),
            ids.clone(),
            waits.clone(),
        );
        Self {
            history,
            database,
            storage,
            directory,
            device,
            store_keys,
            member,
            person,
            state,
            clock,
            ids,
            waits,
            files,
            progress,
            sequence,
            operations,
            keys,
            invites,
            retention,
        }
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
        self.progress.watch()
    }

    /// Reach the current read end, publish this pass's captured eligible queue,
    /// then perform the effects of its applied administrative state. The
    /// invites part's steps contain those of every part below it; `retain`
    /// runs after them although the retention part is no part below the
    /// invites, because it retains what they and the owed copies have sent.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        // Provider work, rotation and retention send for this installation;
        // one still loading before its registration sends none of them.
        if let Some((mut ring, member)) = self.invites.pass_steps(&mut session).await? {
            self.retention.retain(&mut session, &mut ring, &member).await?;
        }
        Ok(history.end_pass(&session))
    }
}

#[cfg(test)]
#[path = "sequence_sync_tests.rs"]
pub(crate) mod tests;
