//! The handles and the session every part of the sequence reads, applies and
//! blocks through.

use crate::sequence_history::sequence_reload::Installed;
use crate::{AppliedHistory, Session};
use coven_crypto::{
    custody::{KeySession, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::{IncomingSlot, LoadStep, SlotContent, StoreDatabase};
use coven_foundation::{
    files::StoreDir,
    id_source::{DeviceId, StoreId},
};
use coven_merge::{Audience, Slot};
use coven_storage::{ObjectPath, Storage, StorageFailure};
use coven_sync_base::{
    object_input::ObjectInput, PendingReason, PendingRecord, PendingSubject, Prerequisite,
    SequenceState, SequenceStatus, SyncError,
};
use coven_sync_objects::{
    chunk_reader::PartPlaintext,
    history::History,
    slot_object::{self, ReceivedSlot},
};
use std::sync::Arc;
use tokio::sync::{Mutex, MutexGuard};

/// The slot after `slot`. Slot numbers are `u64`s, so none follows the last
/// one: there the sequence is exhausted (E5).
pub fn next_slot(slot: u64) -> Result<Slot, SyncError> {
    slot.checked_add(1).and_then(Slot::new).ok_or(SyncError::SequenceExhausted)
}

// The crate's other modules are children of this one, so that they read the
// owner's private fields.
#[path = "key_copies.rs"]
pub(crate) mod key_copies;
#[path = "sequence_applied.rs"]
pub(crate) mod sequence_applied;
#[path = "sequence_pass.rs"]
pub(crate) mod sequence_pass;
#[path = "sequence_reload.rs"]
pub(crate) mod sequence_reload;
#[path = "sequence_retry.rs"]
pub(crate) mod sequence_retry;
#[path = "snapshot_staged.rs"]
pub(crate) mod snapshot_staged;
#[path = "stuck_key_scan.rs"]
pub(crate) mod stuck_key_scan;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
#[path = "test_support/mod.rs"]
pub mod test_support;

/// Owns the handles and the session of one installation's sequence: what each
/// facet reads, applies and blocks through. App commits use the database
/// independently; every publisher shares this owner's serialization and
/// actual blocked state.
#[derive(Clone)]
pub struct SequenceHistory {
    /// The store's database.
    database: StoreDatabase,
    /// The provider the store lives on.
    storage: Arc<dyn Storage>,
    /// Custody of the store's keyring.
    keys: Arc<KeySession<StoreKeyring>>,
    /// Custody of the member's identity.
    member: Arc<KeySession<MemberIdentity>>,
    /// The person's restore code and S3 key: the code's store name follows
    /// applied renames (§13.1), and both are deleted when they leave (§14.1).
    person: Arc<PersonEntries>,
    /// The store's directory, whose recorded location is read for the code
    /// that replaces an unreadable saved entry (§13.1).
    directory: StoreDir,
    /// This installation's device.
    device: DeviceId,
    /// What this installation shows of its sequence.
    state: Arc<SequenceState>,
    /// The clock the sequence's waits and records read.
    clock: coven_foundation::clock::ClockRef,
    /// The retry schedule of this installation.
    waits: Arc<coven_sync_base::RetryWaits>,
    /// The steps `unlock` reports as it loads the store (§13.4).
    progress: coven_foundation::progress::ProgressChannel<LoadStep>,
    /// Where each change of the history and the floor is published.
    applied: Arc<AppliedHistory>,
    session: Arc<Mutex<Session>>,
}

/// Why a slot didn't open.
pub(crate) struct SlotFailure {
    pub(crate) error: SyncError,
    /// A check refused the stored slot, and refuses it for a reader of the
    /// store's parts alone too: the store's own data is damaged (§18.3).
    pub(crate) of_store: bool,
}

impl From<SyncError> for SlotFailure {
    fn from(error: SyncError) -> Self {
        Self { error, of_store: false }
    }
}

impl From<SlotFailure> for SyncError {
    fn from(failure: SlotFailure) -> Self {
        failure.error
    }
}

impl SequenceHistory {
    /// Reconstruct historical bindings once from committed originals. It
    /// performs no provider request and grants no sending authority.
    pub async fn open(
        database: StoreDatabase,
        storage: Arc<dyn Storage>,
        directory: StoreDir,
        device: DeviceId,
        keys: Arc<KeySession<StoreKeyring>>,
        member: Arc<KeySession<MemberIdentity>>,
        person: Arc<PersonEntries>,
        state: Arc<SequenceState>,
        clock: coven_foundation::clock::ClockRef,
        waits: Arc<coven_sync_base::RetryWaits>,
        progress: coven_foundation::progress::ProgressChannel<LoadStep>,
        applied: Arc<AppliedHistory>,
    ) -> Result<Self, SyncError> {
        let kept = database.kept_slots().await?;
        let through = database.applied_slot().await?;
        let identity = member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        // A slot binding the member to a pair recorded here is one this
        // installation can sign with; any other stops it (§12.3).
        database
            .hold_member_keys(
                std::iter::once(identity.keys().public_keys())
                    .chain(identity.candidate().map(|keys| keys.public_keys()))
                    .collect(),
            )
            .await?;
        // Without store keys in custody, history waits for this member's
        // copies in storage (§12.1).
        let (history, locked) = match keys.read()? {
            Some(mut ring) => {
                let history = History::restore(&kept, directory.id(), &mut ring, &identity)?;
                keys.persist(&ring)?;
                (history, false)
            }
            None => (History::default(), !kept.is_empty()),
        };
        let blocked = database.pending::<PendingRecord>().await?.into_iter().find(|record| {
            next_slot(through).is_ok_and(|next| record.subject == PendingSubject::Slot(next))
                && !matches!(record.reason, PendingReason::WritesRefused { .. })
        });
        if let Some(record) = &blocked {
            state.set(SequenceStatus::Blocked(Box::new(record.clone())));
        }
        // A device the applied state removes, or whose member it removes, has
        // stopped for good: it reads no slot after the removal and loads no
        // floor past it (§14.1).
        if let Some(coven_database::DeviceStop::Removed(removal)) = database.device_stop().await? {
            state.set(SequenceStatus::Stopped(coven_sync_base::SyncFailure::Removed(removal)));
        }
        // So has one that the computer that keeps the store told so.
        if let Some(told) = database.told_stop().await? {
            state.stop_told(told, identity.member());
        }
        let session = Session::new(history, through, blocked, locked);
        applied.publish(&session);
        Ok(Self {
            database,
            storage,
            keys,
            member,
            person,
            directory,
            device,
            state,
            clock,
            waits,
            progress,
            applied,
            session: Arc::new(Mutex::new(session)),
        })
    }

    /// Give the server of this computer what `session` has applied.
    pub(crate) fn publish(&self, session: &Session) {
        self.applied.publish(session);
    }

    /// The same installation over `storage`: its progress and serialization
    /// stay, so failed setup can keep the old provider without replaying
    /// history the candidate already applied.
    pub fn reconnect(&self, storage: Arc<dyn Storage>) -> Self {
        Self { storage, ..self.clone() }
    }

    /// Serialize with every other read and write of the session.
    pub async fn lock(&self) -> MutexGuard<'_, Session> {
        self.session.lock().await
    }

    /// The store this installation belongs to.
    pub fn store(&self) -> StoreId {
        self.directory.id()
    }

    /// The store's location as this installation records it, with the labels
    /// that a code carries.
    pub fn location(&self) -> Result<coven_storage::StorageConfig, SyncError> {
        coven_storage::recorded_config(&self.directory)?.ok_or(SyncError::NoStorage)
    }

    /// The path of `slot`'s object.
    pub fn path(&self, slot: Slot) -> ObjectPath {
        ObjectPath::slot(self.store(), slot.into())
    }

    /// Whether the applied history registers this installation as active.
    pub fn registered(&self, session: &Session) -> bool {
        session.history().state.devices.get(&self.device).is_some_and(|device| device.active())
    }

    /// A slot's bytes: the ones already received for it if this device holds
    /// them whole, since a slot is created once and never changes, or else
    /// the provider's. None when the provider has no such slot.
    pub async fn fetch(&self, path: &ObjectPath) -> Result<Option<ObjectInput>, SyncError> {
        match self.held_slot(path).await? {
            Some(input) => Ok(Some(input)),
            None => self.read_slot(path).await,
        }
    }

    /// The slot's bytes if this device already holds all of them.
    pub(crate) async fn held_slot(
        &self,
        path: &ObjectPath,
    ) -> Result<Option<ObjectInput>, SyncError> {
        match ObjectInput::retained(&self.database, path).await? {
            Some(input) if input.held().await? => Ok(Some(input)),
            _ => Ok(None),
        }
    }

    /// The slot's bytes from the provider, None when it has no such slot.
    pub async fn read_slot(&self, path: &ObjectPath) -> Result<Option<ObjectInput>, SyncError> {
        let response = match self.storage.stream_object(path, None).await {
            Ok(response) => response,
            Err(error) if error.failure() == StorageFailure::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        ObjectInput::receive_response(&self.database, self.storage.as_ref(), path, response)
            .await
            .map(Some)
    }

    /// The refusal of a sequence with no object at `slot`, which history needs
    /// and no floor covers.
    pub fn damaged_slot(&self, slot: Slot) -> SyncError {
        coven_sync_base::write_object::damaged(
            &self.path(slot),
            coven_sync_base::Refusal::Parse { cause: None },
        )
    }

    /// Open the slot `input` holds, as `slot_object::open` does. A check that
    /// refuses it stands only once a second read returns the same bytes
    /// (§19.1): different bytes drop the copy and fail with `Corrupted`, and
    /// storage with no object for the second read fails as a missing one.
    pub(crate) async fn open_confirmed(
        &self,
        input: ObjectInput,
        path: &ObjectPath,
        ring: &StoreKeyring,
        history: &History,
        readable: impl Fn(&Audience) -> bool,
    ) -> Result<ReceivedSlot, SlotFailure> {
        let open = |bytes, readable: &dyn Fn(&Audience) -> bool| {
            slot_object::open(bytes, path, ring, history, readable)
        };
        let refused = match open(input.local_bytes().await?, &readable) {
            Err(refused @ SyncError::Damaged(_)) => refused,
            opened => return Ok(opened?),
        };
        let stored = input.same_as_stored(self.storage.as_ref()).await;
        if !stored.map_err(|error| error.absent_at(path))? {
            input.discard().await?;
            return Err(coven_sync_base::object_input::corrupted(path).into());
        }
        let store = open(input.local_bytes().await?, &|audience| *audience == Audience::Store);
        let of_store = matches!(store, Err(SyncError::Damaged(_)));
        Err(SlotFailure { error: refused, of_store })
    }

    /// A refusal judges the stored slot, not one read of it, and nothing
    /// checks a slot's transfer: the slot whose kept copy a check refused is
    /// read again, and the refusal stands only when the second read returns
    /// the same bytes (§19.1). Different bytes mean a fault on the way
    /// changed a read: a refusal recorded over the copy ends, the copy is
    /// dropped so the next pass reads the slot again, and this pass fails
    /// with `Corrupted`.
    async fn confirm_refusal(&self, session: &mut Session, slot: Slot) -> Result<(), SyncError> {
        let path = self.path(slot);
        let Some(kept) = self.held_slot(&path).await? else {
            return Ok(());
        };
        if kept.same_as_stored(self.storage.as_ref()).await? {
            return Ok(());
        }
        self.database.clear_pending(PendingSubject::Slot(slot)).await?;
        session.resumed();
        kept.discard().await?;
        Err(coven_sync_base::object_input::corrupted(&path))
    }

    /// Stop for good on history showing another copy of this installation
    /// using its device id (§19.3), and end what this copy's app journaled
    /// and the invites it made: none would ever run, and no slot applies
    /// this stop to end them (§14.1). A copy stopped by a slot signed with
    /// its id records the stop in the same transaction, which a reset reads.
    /// That write's failure fails the pass with its cause and leaves the
    /// copy not stopped: the next pass finds the evidence again and writes
    /// the record again.
    pub async fn stop_copy(&self, evidence: coven_sync_base::DeviceIdEvidence) -> SyncError {
        let ended = match evidence {
            coven_sync_base::DeviceIdEvidence::Replaced => {
                self.database.end_for_good(coven_database::DeviceStop::Replaced).await
            }
            coven_sync_base::DeviceIdEvidence::UnattemptedSlot { slot } => {
                self.database.end_for_copy(slot).await
            }
        };
        match (ended, evidence) {
            (Err(error), coven_sync_base::DeviceIdEvidence::UnattemptedSlot { .. }) => error.into(),
            (ended, _) => {
                if let Err(error) = ended {
                    tracing::error!("a stopped copy's operations stay journaled: {error}");
                }
                self.state.stop_copy(evidence)
            }
        }
    }

    /// Whether the applied history ever bound this member id to the pair
    /// this installation holds. A store's history binds it before it has
    /// applied anything else, slot 1 its creator's and a restore's loading
    /// a pair history bound, except a store a join published once it found
    /// its admission, whose first load applies that admission (§13.2).
    pub fn pair_bound(&self, session: &Session, member: &MemberIdentity) -> bool {
        let keys = member.keys().public_keys();
        session
            .history()
            .bindings
            .iter()
            .any(|binding| binding.member == member.member() && binding.keys == keys)
    }

    /// Stop for good once a store's history, read to the end of the
    /// sequence, binds its pair nowhere: the admission a join published it
    /// on was refused, and its device never became a member (§13.2, §14.1).
    /// A pass, the first load of a store a join published and a storage
    /// setup's read check this. Every store a pass runs on has a pair its
    /// history binds first, but a joined store's, while a creation that loses
    /// slot 1 never gets a pass. A setup reads so on a reconnect alone, whose
    /// store has a recorded location: its history binds the pair unless a
    /// join's admission was refused. No slot applies this stop, so it ends what the app journaled
    /// and the invites the device made, as a stopped copy does; every pass
    /// finds it again. A failed write fails the handle with its cause, which
    /// every call reports.
    pub async fn check_admitted(
        &self,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if session.through() == 0 || self.pair_bound(session, member) {
            return Ok(());
        }
        let removal = coven_database::Removal::NeverAdmitted;
        self.state.set(SequenceStatus::Stopped(coven_sync_base::SyncFailure::Removed(removal)));
        if let Err(error) =
            self.database.end_for_good(coven_database::DeviceStop::Removed(removal)).await
        {
            tracing::error!("a store never admitted keeps its operations journaled: {error}");
        }
        Err(SyncError::Removed(removal))
    }

    /// Check the key copy a received slot carries.
    pub async fn check_copy(
        &self,
        received: &ReceivedSlot,
        path: &ObjectPath,
    ) -> Result<(), SyncError> {
        let received = received.envelope();
        if received.header.device == self.device
            && !self
                .database
                .attempted_slot(received.header.claim, path.clone(), received.digest)
                .await?
        {
            return Err(self
                .stop_copy(coven_sync_base::DeviceIdEvidence::UnattemptedSlot {
                    slot: received.slot(),
                })
                .await);
        }
        Ok(())
    }

    /// Check that the session's history binds this installation's member to its pair.
    pub fn check_binding(
        &self,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if let Some(device) = session.history().state.devices.get(&self.device) {
            match device.state {
                coven_database::DeviceState::Removed => {
                    let (_, removal) = session.history().removal(self.device).ok_or_else(|| {
                        SyncError::Bug(coven_foundation::task::Bug::new(
                            "check the device's binding",
                            "a removed device is removed by a counted entry",
                        ))
                    })?;
                    self.state.set(SequenceStatus::Stopped(coven_sync_base::SyncFailure::Removed(
                        removal,
                    )));
                    return Err(SyncError::Removed(removal));
                }
                coven_database::DeviceState::Replaced => {
                    return Err(self.state.stop_copy(coven_sync_base::DeviceIdEvidence::Replaced))
                }
                coven_database::DeviceState::Active => (),
            }
            // This member's own replacement binds its kept candidate before
            // custody installs it (§11.5).
            let current = session.history().state.members[&device.member].keys;
            if !member.signs_or_installs(&current) {
                return Err(SyncError::keys_replaced(&session.history().state, device.member));
            }
        }
        self.state.registered(
            session.history().state.devices.get(&self.device).is_some_and(|device| device.active()),
        );
        Ok(())
    }

    /// Bring the person's entries to `next` before committing the
    /// slots or snapshot that reach it from `applied`, so a failure returns to
    /// the caller with nothing committed; the retried pass or call reads the
    /// same slots and repeats it.
    ///
    /// The person leaves the store when their member's removal applies, by
    /// any admin including themselves. Their saved restore code and S3 key
    /// then serve no device of theirs, so this device deletes them: from
    /// iCloud Keychain for all their Apple devices, or from this phone's Block
    /// Store (§14.1). From then on the keychain refuses to write them again.
    /// Removing only a device leaves them: the person keeps their other
    /// devices. Otherwise a rename, this device's or another's, rewrites the
    /// saved code's store name, unless the entry's is newer (§13.1).
    pub fn follow_person_entries(
        &self,
        applied: &History,
        next: &History,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let left =
            |history: &History| coven_sync_base::effects::left(&history.state, &member.member());
        if left(next) {
            if !left(applied) {
                self.person.delete_entries()?;
            }
            return Ok(());
        }
        let named = |history: &History| history.state.store.as_ref().map(crate::SavedName::of);
        match named(next) {
            Some(name) if named(applied) != Some(name.clone()) => {
                crate::follow_name(&self.person, &name, || {
                    let location = coven_storage::recorded_config(&self.directory)?;
                    crate::replacement_code(&next.state, Some(member), location.as_ref())
                })
            }
            _ => Ok(()),
        }
    }

    /// Apply the slot `incoming` through `session`, which reads it, or block at it.
    pub async fn apply(
        &self,
        session: &mut Session,
        mut incoming: IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>,
        history: History,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let at = incoming.slot;
        // A reload's fixed target already installed this slot.
        if at.get() <= session.through() {
            return Ok(());
        }
        let mut reloads = Vec::new();
        if let SlotContent::Admin { effect: Some(effect), .. } = &mut incoming.content {
            effect.provider_access = history.provider_access(member.member())?;
            // A circle below this device's version waits for its rebuild
            // instead of reloading (§18.3).
            let breaking = self.database.breaking_version().await?;
            reloads = effect
                .reload
                .iter()
                .filter(|audience| !history.state.rebuilt_by(audience, breaking))
                .cloned()
                .collect();
        }
        // A reload persists the audience gates before any replacement body is
        // read, and keeps the keys after it loads.
        if reloads.is_empty() {
            self.keys.persist(ring)?;
        }
        let result = self
            .database
            .apply_slot::<PendingRecord, _, _>(incoming, member.member(), history.writers(), || {
                Ok(())
            })
            .await
            .map_err(|error| {
                coven_sync_base::write_object::database_failure(&self.path(at), error)
            })?;
        match (result, reloads.is_empty()) {
            // The database applied the slot whole: no audience in it needs
            // replacement data, and a circle below this device's version
            // waits for its rebuild instead (§18.3).
            (coven_database::ApplyOutcome::Applied, _)
            | (coven_database::ApplyOutcome::AlreadyApplied, true) => {
                if !reloads.is_empty() {
                    self.keys.persist(ring)?;
                }
                self.applied(session, history, at.get());
                self.check_binding(session, member)?;
                Ok(())
            }
            (coven_database::ApplyOutcome::AlreadyApplied, false)
            | (
                coven_database::ApplyOutcome::Waiting(coven_database::WriteWait::Reload(_)),
                false,
            ) => {
                match self.reload_activation(session, at, &reloads, history, ring, member).await? {
                    Installed::Loaded => Ok(()),
                    // This activation remains pending; a later pass retries its
                    // exact required reload using the newly observed floor.
                    Installed::NewerFloor(newer) => {
                        self.found_floor(session, Some(*newer));
                        Err(SyncError::Pending(Box::new(PendingRecord::new(
                            PendingSubject::Slot(at),
                            PendingReason::Waits(Prerequisite::Floor),
                        ))))
                    }
                    Installed::MissingSlot(slot) => Err(self.damaged_slot(slot)),
                    Installed::FloorFailed(error) => Err(*error),
                }
            }
            (coven_database::ApplyOutcome::Waiting(wait), _) => Err(self.waiting_slot(at, wait)),
        }
    }

    /// Why the slot at `at` didn't apply: the database's wait, as the slot's
    /// error. A genuine write names only sources that landed before it, so a
    /// source that hasn't is named by a write that isn't genuine and no later
    /// slot supplies it: the slot is damaged (§9.5).
    pub fn waiting_slot(&self, at: Slot, wait: coven_database::WriteWait) -> SyncError {
        match wait {
            coven_database::WriteWait::Sources(_) => coven_sync_base::write_object::damaged(
                &self.path(at),
                coven_sync_base::Refusal::Parse { cause: None },
            ),
            coven_database::WriteWait::Reload(audience) => {
                SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Slot(at),
                    PendingReason::Waits(Prerequisite::Reload(audience)),
                )))
            }
            coven_database::WriteWait::SchemaVersion(version) => {
                SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Slot(at),
                    PendingReason::UpdateRequired(coven_sync_base::RequiredUpdate::AppSchema {
                        version,
                    }),
                )))
            }
        }
    }

    /// Every variant is matched by name, so a new one is classified here.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub async fn block(&self, session: &mut Session, slot: Slot, error: SyncError) -> SyncError {
        if let SyncError::DeviceIdInUse(evidence) = error {
            return self.stop_copy(evidence).await;
        }
        if let SyncError::Removed(removal) = error {
            self.state.set(SequenceStatus::Stopped(coven_sync_base::SyncFailure::Removed(removal)));
            return error;
        }
        let path = self.path(slot);
        let refused = matches!(&error, SyncError::Damaged(object) if object.path == path.as_str());
        if refused {
            if let Err(failed) = self.confirm_refusal(session, slot).await {
                return failed;
            }
        }
        let mut reason = slot_block_reason(&error, self.storage.config().provider());
        if let (PendingReason::KeyUnavailable { audience, key, holders }, Ok(Some(member))) =
            (&mut reason, self.member.read())
        {
            *holders = Some(session.history().key_holders(audience, *key, member.member()));
        }
        let subject = PendingSubject::Slot(slot);
        self.waits.log_failure(&subject, &reason, error.cause());
        let cause = blocked_cause(session, &subject, &error);
        let record = PendingRecord { subject, reason, cause };
        session.stopped_at(record.clone());
        self.state.set(SequenceStatus::Blocked(Box::new(record.clone())));
        match self.database.record_pending(record).await {
            Ok(()) => error,
            Err(cleanup) => SyncError::cleanup(error, cleanup.into()),
        }
    }
}

/// The cause a blocked slot's record keeps: the text of the error that
/// blocked it. A pass that stops at the same wait again has no error of its
/// own, so the record keeps the one this run met for it, if any.
/// Why a slot blocks on `error`: the reason it gives any request, except a
/// rejection. A slot's block isn't this device's own request, so a
/// rejection there isn't the app's to answer, and `Never` would leave the
/// sequence with no recourse; it stays a local operation failure (§19.1).
pub(crate) fn slot_block_reason(
    error: &SyncError,
    provider: coven_storage::CloudProvider,
) -> PendingReason {
    match error {
        SyncError::Rejected(_) => PendingReason::Failed(coven_sync_base::LocalFailure::Operation),
        error => error.pending_reason(provider),
    }
}

fn blocked_cause(session: &Session, slot: &PendingSubject, error: &SyncError) -> Option<String> {
    if let SyncError::Pending(wait) = error {
        if wait.subject == *slot {
            return session
                .blocked()
                .filter(|blocked| **blocked == **wait)
                .and_then(|blocked| blocked.cause.clone());
        }
    }
    Some(error.cause().to_string())
}

#[cfg(test)]
#[path = "sequence_history_tests.rs"]
mod tests;
