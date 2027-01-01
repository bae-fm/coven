//! The rebuild of a circle, or of the store itself, whose shared state is below
//! this device's version, or whose own state read a change that counts otherwise
//! now: in a store of its own, the audience and the store as they were at the
//! place of the device's migration marker, migrated there, read forward to the
//! applied slot, then installed as the audience's snapshot (§18.3). One that
//! fails for a reason of its own is kept back, and the others go on.

use super::{release, retained_slot, Installed, ReloadStart, SelectedSnapshot};
use crate::sequence_history::sequence_applied::AppliedSlots;
use crate::{next_slot, SequenceHistory, Session};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{
    DbError, KeptAudience, RebuildDatabase, RebuildError, RebuildPlan, RebuildStep, RetrySubject,
    RetryWait, SlotContent, SnapshotReload, SnapshotSource,
};
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::{Audience, Slot, SlotRange};
use coven_storage::StorageFailure;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, Prerequisite, SyncError};
use coven_sync_objects::{
    floor_object::FloorObject, history::History, history_rebuild::RebuildStarts,
    snapshot_authorship::SnapshotAuthorship, snapshot_object,
};
use std::{collections::BTreeSet, sync::Arc};

type RebuildSlot = coven_database::IncomingSlot<
    coven_database::DownloadedWriteStream<coven_sync_objects::chunk_reader::PartPlaintext>,
>;

/// A place in the sequence between two writes: after each write in the slots
/// before `slot`, and in `slot` after those with numbers below `before`, or after
/// all of them.
#[derive(Clone, Copy)]
struct Place {
    slot: u64,
    before: Option<u64>,
}

impl Place {
    /// The place after slot `slot`.
    fn after(slot: u64) -> Self {
        Self { slot, before: None }
    }

    /// The place of `step`'s marker.
    fn of(step: &RebuildStep) -> Self {
        Self { slot: step.slot.get(), before: Some(step.header.position.number) }
    }
}

/// Why a rebuild ended without a result.
enum Stopped {
    /// The app's migration can't run over the rows, so no later run can.
    CannotMigrate(RebuildError),
    /// Retention deleted a slot the rebuild had to read: the newer floor given
    /// keeps none that early, and the next pass reads from it.
    FloorMoved(Box<FloorObject>),
    /// A slot the rebuild had to read isn't in storage.
    MissingSlot(Slot),
    /// A slot the rebuild had to read is damaged in the store's own data.
    DamagedSlot(Slot, SyncError),
    /// The floor couldn't be read after a miss: the pass meets the same.
    FloorFailed(SyncError),
    /// Any other failure.
    Failed(SyncError),
}

impl Stopped {
    fn rebuild(error: RebuildError) -> Self {
        if error.cannot_migrate() {
            Self::CannotMigrate(error)
        } else {
            Self::Failed(failed(error))
        }
    }

    /// The stop as an error of `audience`'s rebuild in `sync`, for a later
    /// step that failed too.
    fn into_error(self, sync: &SequenceHistory, audience: &Audience) -> SyncError {
        match self {
            Self::CannotMigrate(error) => failed(error),
            Self::FloorMoved(_) => SyncError::Pending(Box::new(PendingRecord::new(
                PendingSubject::Audience(audience.clone()),
                PendingReason::Waits(Prerequisite::Floor),
            ))),
            Self::MissingSlot(slot) => sync.missing_slot(slot),
            Self::DamagedSlot(_, error) | Self::FloorFailed(error) | Self::Failed(error) => error,
        }
    }
}

impl From<SyncError> for Stopped {
    fn from(error: SyncError) -> Self {
        Self::Failed(error)
    }
}

/// One attempt at loading or rebuilding an audience that waits.
struct Attempt<'a> {
    audience: &'a Audience,
    kept: KeptAudience,
    /// What it reads, as `attempted` names it.
    reads: Vec<u8>,
}

/// An object of the store that a rebuild of this pass found missing or damaged.
enum StoreObject {
    /// A file of a snapshot of the store, by its path.
    Snapshot(String),
    Slot(Slot),
}

/// The failure of an object of the store, which a pass reads once: each later
/// rebuild that starts from it keeps the same record and wait (§18.3).
struct StoreFailure {
    object: StoreObject,
    error: SyncError,
    wait: Option<RetryWait>,
}

/// What one rebuild starts from, as the applied history names it.
struct RebuildInputs {
    starts: RebuildStarts,
    /// For each migration step but the last, the body of the store's raise or
    /// reset that the rebuild goes on from, if it does.
    bodies: Vec<Option<SnapshotAnnouncement>>,
}

impl RebuildInputs {
    /// Every snapshot the rebuild reads.
    fn snapshots(&self) -> impl Iterator<Item = &SnapshotAnnouncement> {
        self.starts.circle.iter().chain(self.store_snapshots())
    }

    /// The store's snapshots and bodies it reads.
    fn store_snapshots(&self) -> impl Iterator<Item = &SnapshotAnnouncement> {
        self.starts.store.iter().chain(self.bodies.iter().flatten())
    }
}

/// The slot after which a circle that has no snapshot starts with no rows: the
/// one before the floor's first kept slot when the floor leaves the circle
/// unnamed, since a circle the floor doesn't name holds no part below it (§16.4);
/// otherwise slot zero.
fn circle_starts_empty_after(session: &Session, audience: &Audience) -> u64 {
    let Some(floor) = session.floor().filter(|floor| session.through() >= floor.header.at) else {
        return 0;
    };
    let named = floor
        .announcements
        .iter()
        .filter_map(|original| session.history().announcements.get(&original.slot))
        .any(|announcement| announcement.audience == *audience);
    if named {
        0
    } else {
        floor.header.first.get() - 1
    }
}

/// A rebuild's failure, kept with its cause under its category.
fn failed(error: RebuildError) -> SyncError {
    let failure = coven_sync_base::LocalFailure::of_rebuild(&error);
    SyncError::Failed { failure, source: Arc::new(error) }
}

fn cutoffs(history: &History) -> Vec<(coven_merge::Slot, coven_format::admin::StoreChange)> {
    history.cutoffs.iter().map(|cutoff| (cutoff.slot, cutoff.change.clone())).collect()
}

impl SequenceHistory {
    /// Run each rebuild whose markers have landed (§18.3), the store's first. A
    /// failure that is one audience's alone leaves it waiting, with a record of
    /// why, while the others go on: a migration that can't run over the rows,
    /// a missing key, or a missing or refused object. Any other failure ends
    /// the pass, with nothing of the rebuild behind.
    ///
    /// An audience kept back is tried again once what its attempt would read
    /// changes, or once its failure's own condition ends: its ring has the
    /// key, the wait for the missing object is over, or another build of coven
    /// opened the store.
    ///
    /// A recorded wait can name a circle that history has at this app's
    /// version. No rebuild runs for it: the circle loads as one a slot made
    /// readable does, which ends its wait.
    pub async fn resume_rebuilds(
        &self,
        session: &mut Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let breaking = self.database.breaking_version().await?;
        let waiting = self.database.kept_audiences().await?;
        self.waits.retain_audiences(&waiting.values().map(|kept| kept.id).collect());
        // The audiences this pass has looked at: each once.
        let mut passed = BTreeSet::new();
        for audience in waiting.keys() {
            if !session.history().state.rebuilt_by(audience, breaking) {
                passed.insert(audience.clone());
                self.load_waiting(session, ring, member, audience).await?;
            }
        }
        let mut unreadable: Vec<StoreFailure> = Vec::new();
        // A rebuild that ran, or can't, is in the plans no more.
        while let Some(plan) = self
            .database
            .rebuild_plans()
            .await?
            .into_iter()
            .find(|plan| !passed.contains(&plan.audience))
        {
            passed.insert(plan.audience.clone());
            self.rebuild_waiting(session, ring, member, &plan, &mut unreadable).await?;
        }
        // An audience with no plan, as a circle that waits for the store has
        // none, is not tried however long ago its backoff ended.
        for (audience, kept) in &waiting {
            if !passed.contains(audience) {
                self.waits.seen(RetrySubject::Audience(kept.id));
            }
        }
        Ok(())
    }

    /// Load `audience`, which waits and which history has at this app's
    /// version, unless it is kept back.
    async fn load_waiting(
        &self,
        session: &mut Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
    ) -> Result<(), SyncError> {
        // An earlier load of this pass can have ended its wait.
        let Some(kept) = self.database.kept_audiences().await?.remove(audience) else {
            return Ok(());
        };
        let newest = session.history().newest_usable(audience);
        let reads = self.attempted(session, newest.map(|(_, announcement)| announcement))?;
        let attempt = Attempt { audience, kept, reads };
        if !self.tries_again(session, ring, member, &attempt).await? {
            return Ok(());
        }
        let applied = Slot::new(session.through()).expect("a wait follows an applied slot");
        let history = session.history().clone();
        let loading = std::slice::from_ref(audience);
        let error =
            match self.reload_activation(session, applied, loading, history, ring, member).await {
                Ok(Installed::Loaded) => {
                    self.loaded(&attempt);
                    return Ok(());
                }
                // The next pass loads it from that floor, or this one rebuilds it.
                Ok(Installed::NewerFloor(floor)) => {
                    self.found_floor(session, Some(*floor));
                    return Ok(());
                }
                Ok(Installed::MissingSlot(slot)) => self.missing_slot(slot),
                Ok(Installed::FloorFailed(error)) => return Err(*error),
                Err(error) => error,
            };
        let Some(reason) = error.audience_failure() else { return Err(error) };
        let wait = self.next_wait(&attempt.kept, &reason).await?;
        self.keep_back(session, member, attempt, reason, &error, wait).await
    }

    /// Run `plan`, unless its audience is kept back or it starts from an object
    /// this pass found `unreadable`.
    async fn rebuild_waiting(
        &self,
        session: &mut Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        plan: &RebuildPlan,
        unreadable: &mut Vec<StoreFailure>,
    ) -> Result<(), SyncError> {
        let audience = &plan.audience;
        let kept = self
            .database
            .kept_audiences()
            .await?
            .remove(audience)
            .ok_or(DbError::Invariant { what: "a planned rebuild's audience waits" })?;
        let inputs = self.rebuild_inputs(session, plan);
        let reads = self.attempted(session, inputs.snapshots())?;
        let attempt = Attempt { audience, kept, reads };
        if !self.tries_again(session, ring, member, &attempt).await? {
            return Ok(());
        }
        let after = self.reads_after(session, audience, &inputs.starts);
        let store_paths = self.snapshot_paths(inputs.store_snapshots())?;
        let found = unreadable.iter().find(|found| match &found.object {
            StoreObject::Snapshot(path) => store_paths.contains(path),
            StoreObject::Slot(slot) => slot.get() > after,
        });
        if let Some(found) = found {
            let Some(reason) = found.error.audience_failure() else {
                return Err(
                    DbError::Invariant { what: "an unreadable object names its failure" }.into()
                );
            };
            return self
                .keep_back(session, member, attempt, reason, &found.error, found.wait)
                .await;
        }
        let (error, slot) = match self.rebuild(session, ring, member, plan, inputs).await {
            Ok(()) => {
                self.loaded(&attempt);
                return Ok(());
            }
            Err(Stopped::CannotMigrate(error)) => {
                tracing::warn!(?audience, %error, "a rebuild's migration can't run");
                let record = PendingRecord {
                    subject: PendingSubject::Audience(audience.clone()),
                    reason: PendingReason::RebuildFailed,
                    cause: Some(error.to_string()),
                };
                self.database.fail_rebuild(audience.clone(), plan.last(), record).await?;
                self.waits.forget(RetrySubject::Audience(attempt.kept.id));
                return Ok(());
            }
            // The audience waits as it did, and the next pass picks its starts
            // from what it reads by then: another try now would miss the same
            // slot.
            Err(Stopped::FloorMoved(floor)) => {
                if floor.header.at <= session.through() {
                    self.authenticate_floor(&floor, session.history(), &mut ring.clone(), member)
                        .await?;
                    session.checked(floor.object().clone());
                }
                self.found_floor(session, Some(*floor));
                return Ok(());
            }
            Err(Stopped::MissingSlot(slot)) => (self.missing_slot(slot), Some(slot)),
            Err(Stopped::DamagedSlot(slot, error)) => (error, Some(slot)),
            Err(Stopped::FloorFailed(error)) => return Err(error),
            Err(Stopped::Failed(error)) => (error, None),
        };
        let Some(reason) = error.audience_failure() else { return Err(error) };
        let wait = self.next_wait(&attempt.kept, &reason).await?;
        self.keep_back(session, member, attempt, reason, &error, wait).await?;
        let object = match slot {
            Some(slot) => Some(StoreObject::Slot(slot)),
            None => store_paths
                .into_iter()
                .find(|path| error.names_object(path))
                .map(StoreObject::Snapshot),
        };
        if let Some(object) = object {
            unreadable.push(StoreFailure { object, error, wait });
        }
        Ok(())
    }

    /// The failure of reading `slot`, which storage doesn't have.
    fn missing_slot(&self, slot: Slot) -> SyncError {
        SyncError::from(StorageFailure::NotFound).absent_at(&self.path(slot))
    }

    /// What an attempt that reads `snapshots` reads, with the newest floor, as
    /// this device names it with no request.
    fn attempted<'a>(
        &self,
        session: &Session,
        snapshots: impl IntoIterator<Item = &'a SnapshotAnnouncement>,
    ) -> Result<Vec<u8>, SyncError> {
        let snapshots = self.snapshot_paths(snapshots)?;
        let floor = session.floor().map(|floor| (floor.header.first.get(), floor.header.at));
        Ok(serde_json::to_vec(&(snapshots, floor))?)
    }

    fn snapshot_paths<'a>(
        &self,
        snapshots: impl IntoIterator<Item = &'a SnapshotAnnouncement>,
    ) -> Result<Vec<String>, SyncError> {
        snapshots
            .into_iter()
            .flat_map(SnapshotAnnouncement::ids)
            .map(|id| Ok(snapshot_object::path(self.store(), &id)?.as_str().to_owned()))
            .collect()
    }

    /// Whether this pass makes `attempt`. Makes no request.
    async fn tries_again(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        attempt: &Attempt<'_>,
    ) -> Result<bool, SyncError> {
        let Some(read) = &attempt.kept.attempted else { return Ok(true) };
        let subject = PendingSubject::Audience(attempt.audience.clone());
        let record = self
            .database
            .pending::<PendingRecord>()
            .await?
            .into_iter()
            .find(|record| record.subject == subject)
            .ok_or(DbError::Invariant { what: "a failed attempt has a record" })?;
        let ended = match &record.reason {
            PendingReason::Missing { .. } => {
                let wait = RetrySubject::Audience(attempt.kept.id);
                let saved = self.database.retry_wait(wait).await?;
                self.waits.due(wait, saved.as_ref())
            }
            PendingReason::KeyUnavailable { audience: of, key, .. } => {
                session.history().accepted(ring, of, *key)
            }
            PendingReason::Refused(_) => {
                self.database.pending_can_retry::<PendingRecord>(subject).await?
            }
            _ => {
                return Err(
                    DbError::Invariant { what: "a failed attempt's record names why" }.into()
                )
            }
        };
        if ended || *read != attempt.reads {
            return Ok(true);
        }
        // The members that hold a missing key change with the history, with no
        // attempt.
        if let PendingReason::KeyUnavailable { audience: of, key, holders } = &record.reason {
            let now = Some(session.history().key_holders(of, *key, member.member()));
            if *holders != now {
                let reason =
                    PendingReason::KeyUnavailable { audience: of.clone(), key: *key, holders: now };
                self.database.record_pending(PendingRecord { reason, ..record }).await?;
            }
        }
        Ok(false)
    }

    /// The backoff that `reason` waits out: a missing object's, the next of the
    /// schedule after the one `kept` has. No other failure ends by time (§6.7).
    async fn next_wait(
        &self,
        kept: &KeptAudience,
        reason: &PendingReason,
    ) -> Result<Option<RetryWait>, SyncError> {
        if !matches!(reason, PendingReason::Missing { .. }) {
            return Ok(None);
        }
        let previous = self.database.retry_wait(RetrySubject::Audience(kept.id)).await?;
        Ok(Some(self.waits.next(previous.as_ref())?))
    }

    /// Keep the audience of `attempt` back for `reason`: the record and its
    /// backoff are saved with what the attempt read, in one transaction.
    async fn keep_back(
        &self,
        session: &Session,
        member: &MemberIdentity,
        attempt: Attempt<'_>,
        mut reason: PendingReason,
        error: &SyncError,
        wait: Option<RetryWait>,
    ) -> Result<(), SyncError> {
        if let PendingReason::KeyUnavailable { audience: of, key, holders } = &mut reason {
            *holders = Some(session.history().key_holders(of, *key, member.member()));
        }
        let subject = PendingSubject::Audience(attempt.audience.clone());
        self.waits.log_failure(&subject, &reason, error.cause());
        let record = PendingRecord { subject, reason, cause: Some(error.cause().to_string()) };
        self.database.keep_back(attempt.audience.clone(), attempt.reads, record, wait).await?;
        let retry = RetrySubject::Audience(attempt.kept.id);
        match &wait {
            Some(wait) => self.waits.arm(retry, wait),
            None => self.waits.forget(retry),
        }
        Ok(())
    }

    /// The audience of `attempt` loaded, which ended its wait: a later failure
    /// is new.
    fn loaded(&self, attempt: &Attempt<'_>) {
        self.waits.failure_cleared(&PendingSubject::Audience(attempt.audience.clone()), |_| true);
        self.waits.forget(RetrySubject::Audience(attempt.kept.id));
    }

    fn rebuild_inputs(&self, session: &Session, plan: &RebuildPlan) -> RebuildInputs {
        let audience = &plan.audience;
        let history = session.history();
        let mut starts = history.rebuild_starts(
            audience,
            plan.version,
            &plan.breaking,
            plan.steps[0].slot.get() - 1,
        );
        if plan.made {
            starts.circle = None;
        }
        let bodies = plan
            .steps
            .windows(2)
            .map(|pair| {
                (*audience != Audience::Store)
                    .then(|| history.store_body(pair[0].breaking, &plan.breaking, pair[1].slot))
                    .flatten()
            })
            .collect();
        RebuildInputs { starts, bodies }
    }

    /// The slot after which a rebuild of `audience` from `starts` reads.
    fn reads_after(&self, session: &Session, audience: &Audience, starts: &RebuildStarts) -> u64 {
        let store = starts.store.as_ref().map_or(0, |announcement| announcement.covers);
        match (audience, &starts.circle) {
            (Audience::Store, _) => store,
            (_, Some(circle)) => circle.covers.min(store),
            (_, None) => circle_starts_empty_after(session, audience).min(store),
        }
    }

    async fn rebuild(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        plan: &RebuildPlan,
        inputs: RebuildInputs,
    ) -> Result<(), Stopped> {
        let audience = &plan.audience;
        let first = &plan.steps[0];
        let RebuildInputs { starts, bodies } = inputs;
        // A circle can be ahead of the store, whose newest snapshot is then
        // below the circle's version: the rebuild starts at the store's. A store
        // with no snapshot has the rows from before any breaking migration.
        let store = starts.store.as_ref().map_or(0, |announcement| announcement.breaking_version);
        let behind = (*audience != Audience::Store && store < plan.version).then_some(store);
        let applied = self.applied_slots().await.map_err(Stopped::Failed)?;
        let database = self
            .database
            .open_rebuild(audience.clone(), behind.unwrap_or(plan.version), plan.left_out.clone())
            .await
            .map_err(Stopped::rebuild)?;
        let mut run = RebuildRun {
            sync: self,
            session,
            member,
            audience,
            ring: ring.clone(),
            database,
            history: History::default(),
            through: 0,
            applied,
            read_from: None,
        };
        let ran = run.run(plan, starts, bodies, behind.is_some()).await;
        let RebuildRun { ring, database, .. } = run;
        if let Err(stopped) = ran {
            return Err(match database.discard().await {
                Ok(()) => stopped,
                Err(cleanup) => {
                    SyncError::cleanup(stopped.into_error(self, audience), failed(cleanup)).into()
                }
            });
        }
        self.install(session, &ring, member, audience, first, database).await?;
        Ok(())
    }

    /// Write the rebuilt audience as a snapshot and install it, with the rows of
    /// the rebuild's markers as the device's own state.
    async fn install(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
        first: &RebuildStep,
        database: RebuildDatabase,
    ) -> Result<(), SyncError> {
        let id = coven_format::admin::SnapshotFileId {
            audience: audience.clone(),
            device: self.device,
            number: self.database.reserve_snapshot_number().await?.get(),
        };
        let key = session.history().sending_key(ring, member.member(), audience)?;
        let hasher = coven_sync_base::write_seal::derive(ring, audience, key)?.authorship_hasher();
        let load = self.database.begin_load().await?;
        let (staging, raise) =
            database.export(id.clone(), key, hasher, &load).await.map_err(failed)?;
        let authorship = Arc::new(SnapshotAuthorship {
            store: self.store(),
            history: session.history().clone(),
            ring: ring.clone(),
            rebuilt: raise.map(|raise| (id.clone(), raise)),
        });
        self.database
            .install_rebuilt::<PendingRecord, coven_sync_objects::chunk_reader::PartPlaintext>(
                SnapshotReload {
                    snapshots: vec![SnapshotSource::file(id, staging)],
                    slots: Vec::new(),
                    target: session.through(),
                    state: session.history().state.clone(),
                    reads: session.history().state.readable_circles(&member.member()),
                    not_left: session.history().circles_not_left(&member.member()),
                    roles: Vec::new(),
                    cutoffs: cutoffs(session.history()),
                    provider_access: session.history().provider_access(member.member())?,
                    boundaries: session.history().boundaries.clone(),
                    operation: None,
                    rebuilds: Vec::new(),
                    member: member.member(),
                    authorship,
                },
                audience.clone(),
                first.header.position,
            )
            .await?;
        Ok(())
    }
}

/// A rebuild under way: its database, and how far it has read the sequence.
struct RebuildRun<'a> {
    sync: &'a SequenceHistory,
    session: &'a Session,
    member: &'a MemberIdentity,
    /// The audience it rebuilds.
    audience: &'a Audience,
    ring: StoreKeyring,
    database: RebuildDatabase,
    /// The store's history through slot `through`.
    history: History,
    through: u64,
    /// What the device applied, which the slots read again go on from.
    applied: AppliedSlots,
    /// The lowest slot that a read of the sequence has started at: a later
    /// load can start below an earlier one.
    read_from: Option<Slot>,
}

impl RebuildRun<'_> {
    /// Load the rows as of the first marker's place, then for each step migrate
    /// there and read on to the next marker's place, or to the applied slot.
    async fn run(
        &mut self,
        plan: &RebuildPlan,
        starts: RebuildStarts,
        bodies: Vec<Option<SnapshotAnnouncement>>,
        store_behind: bool,
    ) -> Result<(), Stopped> {
        let mut store_through = starts.store_through;
        self.start(plan, starts, store_behind).await?;
        let mut bodies = bodies.into_iter();
        for (i, step) in plan.steps.iter().enumerate() {
            self.database
                .migrate(step.header.clone(), step.breaking)
                .await
                .map_err(Stopped::rebuild)?;
            let from = Place::of(step);
            match plan.steps.get(i + 1) {
                Some(next) => {
                    let body = bodies.next().expect("a body for each step but the last");
                    self.go_on(plan, step, next, body, &mut store_through).await?;
                }
                // No migration reads the store's rows after the last step.
                None => {
                    let to = Place::after(self.session.through());
                    self.load(Vec::new(), self.continued(), from, to, store_through).await?;
                }
            }
        }
        Ok(())
    }

    /// The first load, to the place of the first marker. The store's rows start
    /// at a lower version than the circle's when the store is `store_behind`: they
    /// are loaded alone and migrated to the circle's, under this device's markers
    /// that made them, or else at the first marker's place.
    async fn start(
        &mut self,
        plan: &RebuildPlan,
        starts: RebuildStarts,
        store_behind: bool,
    ) -> Result<(), Stopped> {
        let to = Place::of(&plan.steps[0]);
        let RebuildStarts { circle, store, store_through } = starts;
        let circle_from = match (self.audience, &circle) {
            (Audience::Store, _) => None,
            (_, Some(announcement)) => Some(announcement.covers),
            (_, None) => Some(circle_starts_empty_after(self.session, self.audience)),
        };
        let store_from = store.as_ref().map_or(0, |announcement| announcement.covers);
        let store_version = store.as_ref().map_or(0, |announcement| announcement.breaking_version);
        let mut stored = Vec::new();
        let mut others = Vec::new();
        match store {
            Some(announcement) => stored.push(announcement),
            None => others.push(SnapshotSource::Empty(Audience::Store, 0)),
        }
        if store_behind {
            let mut from = Place::after(store_from);
            for step in plan.store_steps.iter().filter(|step| step.breaking > store_version) {
                let to = Place::of(step);
                let sources = std::mem::take(&mut others);
                self.load(std::mem::take(&mut stored), sources, from, to, store_through).await?;
                self.database
                    .migrate(step.header.clone(), step.breaking)
                    .await
                    .map_err(Stopped::rebuild)?;
                others.push(SnapshotSource::Continued(Audience::Store));
                from = to;
            }
            let sources = std::mem::take(&mut others);
            self.load(std::mem::take(&mut stored), sources, from, to, store_through).await?;
            if plan.store_steps.is_empty() {
                self.database.migrate_store_to(plan.version).await.map_err(Stopped::rebuild)?;
            }
            others.push(SnapshotSource::Current(Audience::Store));
        }
        if let Some(covers) = circle_from {
            match circle {
                Some(announcement) => stored.push(announcement),
                None => others.push(SnapshotSource::Empty(self.audience.clone(), covers)),
            }
        }
        let from = match circle_from {
            Some(covers) if store_behind => covers,
            Some(covers) => covers.min(store_from),
            None => store_from,
        };
        self.load(stored, others, Place::after(from), to, store_through).await?;
        Ok(())
    }

    /// Read on from the place of `step`'s marker to that of `next`'s. A raise or
    /// reset of the store to the version that `step` reached gives the store's
    /// rows. Without one, the rows that `step` made go on through slot
    /// `store_through`.
    async fn go_on(
        &mut self,
        plan: &RebuildPlan,
        step: &RebuildStep,
        next: &RebuildStep,
        body: Option<SnapshotAnnouncement>,
        store_through: &mut u64,
    ) -> Result<(), Stopped> {
        let (from, to) = (Place::of(step), Place::of(next));
        let history = self.session.history();
        let Some(body) = body else {
            return self.load(Vec::new(), self.continued(), from, to, *store_through).await;
        };
        *store_through = history.store_through(step.breaking, &plan.breaking);
        let circle = self.audience.clone();
        if body.covers >= from.slot {
            let circle = vec![SnapshotSource::Continued(circle)];
            return self.load(vec![body], circle, from, to, *store_through).await;
        }
        // The body ends before the marker's slot, so the store's parts are read
        // from there, and the rest of that slot counts for the circle alone. The
        // next marker can be in the same slot.
        let through = if to.slot == from.slot { to } else { Place::after(from.slot) };
        let covers = body.covers;
        let sources = vec![SnapshotSource::Current(circle.clone())];
        self.load(vec![body], sources, Place::after(covers), through, *store_through).await?;
        let sources =
            vec![SnapshotSource::Current(Audience::Store), SnapshotSource::Continued(circle)];
        self.load(Vec::new(), sources, from, to, *store_through).await
    }

    /// The rebuild's audiences as its last step left them, in the middle of the
    /// marker's slot.
    fn continued(&self) -> Vec<SnapshotSource<coven_database::SnapshotStaging>> {
        std::iter::once(Audience::Store)
            .chain((*self.audience != Audience::Store).then(|| self.audience.clone()))
            .map(SnapshotSource::Continued)
            .collect()
    }

    /// Load the snapshots `stored` and the audiences `others`, and apply the
    /// writes between `from` and `to`, the store's through slot `store_through`.
    async fn load(
        &mut self,
        stored: Vec<SnapshotAnnouncement>,
        mut others: Vec<SnapshotSource<coven_database::SnapshotStaging>>,
        from: Place,
        to: Place,
        store_through: u64,
    ) -> Result<(), Stopped> {
        let mut selected = Vec::new();
        let load = self.database.begin_load().await.map_err(SyncError::from)?;
        for announcement in stored {
            match self.sync.select(announcement, &self.ring, &load, None).await {
                Ok(snapshot) => selected.push(snapshot),
                Err(error) => return Err(self.release(selected, error.into()).await),
            }
        }
        let slots = match self.read(&selected, &others, from, to).await {
            Ok(slots) => slots,
            Err(stopped) => return Err(self.release(selected, stopped).await),
        };
        let stored: Vec<_> =
            selected.iter().map(|snapshot| snapshot.announcement().clone()).collect();
        others.extend(selected.into_iter().map(SelectedSnapshot::into_source));
        let reload = SnapshotReload {
            snapshots: others,
            slots,
            target: to.slot,
            state: self.history.state.clone(),
            reads: self.history.state.readable_circles(&self.member.member()),
            not_left: self.history.circles_not_left(&self.member.member()),
            roles: self.history.roles(),
            cutoffs: cutoffs(&self.history),
            provider_access: Vec::new(),
            boundaries: self.history.boundaries.clone(),
            operation: None,
            rebuilds: Vec::new(),
            member: self.member.member(),
            authorship: Arc::new(SnapshotAuthorship {
                store: self.sync.store(),
                history: self.session.history().clone(),
                ring: self.ring.clone(),
                rebuilt: None,
            }),
        };
        match self.database.load::<PendingRecord, _>(reload, store_through).await {
            Ok(()) => Ok(()),
            // The load ran a converter over a landed change.
            Err(error @ DbError::ConversionFailed { .. }) => Err(Stopped::rebuild(error.into())),
            Err(error) => Err(self.sync.judge_staged_body(error, &stored, &self.ring).await.into()),
        }
    }

    /// Remove the staged records of `selected` after the load stopped.
    async fn release(&self, selected: Vec<SelectedSnapshot>, stopped: Stopped) -> Stopped {
        let starts = selected.into_iter().map(ReloadStart::Stored).collect();
        match release(starts, Ok(())).await {
            Ok(()) => stopped,
            Err(cleanup) => {
                SyncError::cleanup(stopped.into_error(self.sync, self.audience), cleanup).into()
            }
        }
    }

    /// Why the rebuild stops at `slot`, which storage doesn't have.
    async fn missing(&self, slot: Slot) -> Stopped {
        let began = self.session.floor();
        match self.sync.missed(began, slot, &mut self.ring.clone(), self.member).await {
            Installed::NewerFloor(floor) => Stopped::FloorMoved(floor),
            Installed::FloorFailed(error) => Stopped::FloorFailed(*error),
            Installed::MissingSlot(slot) => Stopped::MissingSlot(slot),
            Installed::Loaded => unreachable!("a missed slot loads nothing"),
        }
    }

    /// The writes between `from` and `to`, opened for the audiences that the load
    /// of `selected` and `others` applies them to. The history follows them, from
    /// the store's snapshot when that one covers more than it.
    async fn read(
        &mut self,
        selected: &[SelectedSnapshot],
        others: &[SnapshotSource<coven_database::SnapshotStaging>],
        from: Place,
        to: Place,
    ) -> Result<Vec<RebuildSlot>, Stopped> {
        for snapshot in selected {
            let SnapshotAnnouncement { audience, covers, .. } = snapshot.announcement();
            if *audience != Audience::Store {
                continue;
            }
            self.applied.check_snapshot(snapshot.contents()).map_err(Stopped::Failed)?;
            if *covers > self.through {
                self.history = History::restore(
                    snapshot.contents().kept(),
                    self.sync.store(),
                    &mut self.ring,
                    self.member,
                )?;
                self.through = *covers;
            }
        }
        let applies = |audience: &Audience| {
            selected.iter().any(|snapshot| snapshot.announcement().audience == *audience)
                || others.iter().any(|source| match source {
                    SnapshotSource::Empty(other, _)
                    | SnapshotSource::Current(other)
                    | SnapshotSource::Continued(other) => other == audience,
                    SnapshotSource::Stored { .. } => false,
                })
        };
        let first = match from.before {
            Some(_) => next_slot(from.slot - 1)?,
            None => next_slot(from.slot)?,
        };
        let read_from = self.read_from.map_or(first, |lowest| lowest.min(first));
        self.read_from = Some(read_from);
        let range = SlotRange::new(first, to.slot);
        let mut reads = crate::SlotReads::new(self.sync, range);
        let mut slots = Vec::new();
        for number in range {
            let path = self.sync.path(number);
            let Some(input) = reads.next().await? else {
                // No read stays unpolled beside the floor's.
                drop(reads);
                return Err(self.missing(number).await);
            };
            let continues = reads.beside(self.applied.continues(number, &input, &path)).await;
            if !continues.map_err(Stopped::Failed)? {
                drop(reads);
                let refused = self
                    .sync
                    .refuse_parted(input, &path, read_from)
                    .await
                    .map_err(Stopped::Failed)?;
                // Retention may have deleted the slot, as one that is missing,
                // and a late create stored other bytes there.
                let deleted = self.session.floor().is_some_and(|floor| floor.header.first > number);
                return Err(match self.missing(number).await {
                    Stopped::MissingSlot(slot) if deleted => {
                        tracing::warn!(
                            slot = slot.get(),
                            dropped = %refused,
                            "a slot that differs is below the floor's first kept slot"
                        );
                        Stopped::MissingSlot(slot)
                    }
                    Stopped::MissingSlot(_) if matches!(refused, SyncError::Damaged(_)) => {
                        Stopped::DamagedSlot(number, refused)
                    }
                    Stopped::MissingSlot(_) => Stopped::Failed(refused),
                    replaced => {
                        tracing::warn!(
                            slot = number.get(),
                            dropped = %refused,
                            "the floor read after a slot that differs ends the rebuild"
                        );
                        replaced
                    }
                });
            }
            let opened = reads
                .beside(self.sync.open_confirmed(
                    input,
                    &path,
                    &self.ring,
                    self.session.history(),
                    applies,
                ))
                .await;
            let received = opened.map_err(|failure| {
                if failure.of_store {
                    Stopped::DamagedSlot(number, failure.error)
                } else {
                    Stopped::Failed(failure.error)
                }
            })?;
            let mut slot = if number.get() > self.through {
                let incoming = self.history.consume(received, self.member.member());
                self.history.acquire(&mut self.ring, self.member)?;
                self.through = number.get();
                incoming
            } else {
                retained_slot(received)
            };
            if let SlotContent::Writes { writes, .. } = &mut slot.content {
                writes.retain(|write| {
                    let write = write.header.header.position.number;
                    let started = number.get() > from.slot
                        || from.before.is_some_and(|before| write >= before);
                    let ended =
                        number.get() == to.slot && to.before.is_some_and(|before| write >= before);
                    started && !ended
                });
            }
            slots.push(slot);
        }
        for snapshot in selected {
            snapshot.authenticate(self.session.history())?;
        }
        Ok(slots)
    }
}
