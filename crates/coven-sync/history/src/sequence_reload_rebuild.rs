//! The rebuild of a circle, or of the store itself, whose shared state is below
//! this device's version, or whose own state read a change that counts otherwise
//! now: in a store of its own, the audience and the store as they were at the
//! place of the device's migration marker, migrated there, read forward to the
//! applied slot, then installed as the audience's snapshot (§18.3).

use super::{release, retained_slot, ReloadStart, SelectedSnapshot};
use crate::{next_slot, SequenceHistory, Session};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{
    DbError, RebuildDatabase, RebuildError, RebuildPlan, RebuildStep, SlotContent, SnapshotReload,
    SnapshotSource,
};
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::{Audience, Slot, SlotRange};
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, Refusal, SyncError};
use coven_sync_objects::{
    history::History, history_rebuild::RebuildStarts, slot_object,
    snapshot_authorship::SnapshotAuthorship,
};
use std::sync::Arc;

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
    /// A failure that the next pass may not meet.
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

    fn into_error(self) -> SyncError {
        match self {
            Self::CannotMigrate(error) => failed(error),
            Self::Failed(error) => error,
        }
    }
}

impl From<SyncError> for Stopped {
    fn from(error: SyncError) -> Self {
        Self::Failed(error)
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
        .any(|announcement| announcement.snapshot.audience == *audience);
    if named {
        0
    } else {
        floor.header.first.get() - 1
    }
}

/// A rebuild's failure, kept with its cause as a database failure.
fn failed(error: RebuildError) -> SyncError {
    SyncError::Failed { failure: coven_sync_base::LocalFailure::Database, source: Arc::new(error) }
}

fn cutoffs(history: &History) -> Vec<(coven_merge::Slot, coven_format::admin::StoreChange)> {
    history.cutoffs.iter().map(|cutoff| (cutoff.slot, cutoff.change.clone())).collect()
}

impl SequenceHistory {
    /// Run each rebuild whose markers have landed (§18.3), the store's first. One
    /// whose migration can't run over the rows keeps its failure and the audience
    /// waits, while the others go on. Any other failure leaves the audience
    /// waiting, the real store as it was and nothing of the rebuild behind; the
    /// pass reports it and the next one runs the rebuild again.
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
        for audience in self.database.rebuilds_waiting().await?.into_keys() {
            if !session.history().state.rebuilt_by(&audience, breaking) {
                let applied = Slot::new(session.through()).expect("a wait follows an applied slot");
                let history = session.history().clone();
                self.reload_activation(session, applied, &[audience], history, ring, member)
                    .await?;
            }
        }
        // A rebuild that ran, or can't, is in the plans no more.
        while let Some(plan) = self.database.rebuild_plans().await?.into_iter().next() {
            match self.rebuild(session, ring, member, &plan).await {
                Ok(()) => {}
                Err(Stopped::CannotMigrate(error)) => {
                    tracing::warn!(audience = ?plan.audience, %error, "a rebuild's migration can't run");
                    let record = PendingRecord {
                        subject: PendingSubject::Audience(plan.audience.clone()),
                        reason: PendingReason::RebuildFailed,
                        cause: Some(error.to_string()),
                    };
                    self.database.fail_rebuild(plan.audience.clone(), plan.last(), record).await?;
                }
                Err(Stopped::Failed(error)) => return Err(error),
            }
        }
        Ok(())
    }

    async fn rebuild(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        plan: &RebuildPlan,
    ) -> Result<(), Stopped> {
        let audience = &plan.audience;
        let first = &plan.steps[0];
        let mut starts = session.history().rebuild_starts(
            audience,
            plan.version,
            &plan.breaking,
            first.slot.get() - 1,
        );
        if plan.made {
            starts.circle = None;
        }
        // A circle can be ahead of the store, whose newest snapshot is then
        // below the circle's version: the rebuild starts at the store's. A store
        // with no snapshot has the rows from before any breaking migration.
        let store = starts.store.as_ref().map_or(0, |announcement| announcement.breaking_version);
        let behind = (*audience != Audience::Store && store < plan.version).then_some(store);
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
        };
        let ran = run.run(plan, starts, behind.is_some()).await;
        let RebuildRun { ring, database, .. } = run;
        if let Err(stopped) = ran {
            return Err(match database.discard().await {
                Ok(()) => stopped,
                Err(cleanup) => SyncError::cleanup(stopped.into_error(), failed(cleanup)).into(),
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
        let id = coven_format::admin::SnapshotId {
            audience: audience.clone(),
            device: self.device,
            number: self.database.reserve_snapshot_number().await?.get(),
        };
        let key = session.history().sending_key(ring, member.member(), audience)?;
        let hasher = coven_sync_base::write_seal::derive(ring, audience, key)?.authorship_hasher();
        let (staging, raise) =
            database.export(id.clone(), key, hasher, &self.database).await.map_err(failed)?;
        let authorship = Arc::new(SnapshotAuthorship {
            store: self.store(),
            history: session.history().clone(),
            ring: ring.clone(),
            rebuilt: raise.map(|raise| (id.clone(), raise)),
        });
        self.database
            .install_rebuilt::<PendingRecord, coven_sync_objects::chunk_reader::PartPlaintext>(
                SnapshotReload {
                    snapshots: vec![SnapshotSource::Stored { id, input: staging }],
                    slots: Vec::new(),
                    target: session.through(),
                    state: session.history().state.clone(),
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
}

impl RebuildRun<'_> {
    /// Load the rows as of the first marker's place, then for each step migrate
    /// there and read on to the next marker's place, or to the applied slot.
    async fn run(
        &mut self,
        plan: &RebuildPlan,
        starts: RebuildStarts,
        store_behind: bool,
    ) -> Result<(), Stopped> {
        let mut store_through = starts.store_through;
        self.start(plan, starts, store_behind).await?;
        for (i, step) in plan.steps.iter().enumerate() {
            self.database
                .migrate(step.header.clone(), step.breaking)
                .await
                .map_err(Stopped::rebuild)?;
            let from = Place::of(step);
            match plan.steps.get(i + 1) {
                Some(next) => {
                    self.go_on(plan, step, next, &mut store_through).await?;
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
        store_through: &mut u64,
    ) -> Result<(), Stopped> {
        let (from, to) = (Place::of(step), Place::of(next));
        let history = self.session.history();
        let body = (*self.audience != Audience::Store)
            .then(|| history.store_body(step.breaking, &plan.breaking, next.slot))
            .flatten();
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
        let release_all = |selected: Vec<SelectedSnapshot>, error| async {
            release(selected.into_iter().map(ReloadStart::Stored).collect(), Err(error)).await
        };
        let mut selected = Vec::new();
        for announcement in stored {
            match self.sync.select_into(announcement, &self.ring, None, Some(&self.database)).await
            {
                Ok(snapshot) => selected.push(snapshot),
                Err(error) => return Ok(release_all(selected, error).await?),
            }
        }
        let slots = match self.read(&selected, &others, from, to).await {
            Ok(slots) => slots,
            Err(error) => return Ok(release_all(selected, error).await?),
        };
        let bodies: Vec<_> = selected
            .iter()
            .map(|snapshot| (snapshot.announcement().clone(), snapshot.path().clone()))
            .collect();
        others.extend(selected.into_iter().map(SelectedSnapshot::into_source));
        let reload = SnapshotReload {
            snapshots: others,
            slots,
            target: to.slot,
            state: self.history.state.clone(),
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
            Err(error) => Err(self.sync.judge_staged_body(error, &bodies, &self.ring).await.into()),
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
    ) -> Result<Vec<RebuildSlot>, SyncError> {
        for snapshot in selected {
            let SnapshotAnnouncement { snapshot: id, covers, .. } = snapshot.announcement();
            if id.audience == Audience::Store && *covers > self.through {
                self.history = History::restore(
                    &snapshot.body().originals,
                    self.sync.store(),
                    &mut self.ring,
                    self.member,
                )?;
                self.through = *covers;
            }
        }
        let applies = |audience: &Audience| {
            selected.iter().any(|snapshot| snapshot.announcement().snapshot.audience == *audience)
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
        let range = SlotRange::new(first, to.slot);
        let mut reads = crate::SlotReads::new(self.sync, range);
        let mut slots = Vec::new();
        for number in range {
            let path = self.sync.path(number);
            let input = reads.next().await?.ok_or_else(|| {
                coven_sync_base::write_object::damaged(&path, Refusal::Parse { cause: None })
            })?;
            let received = slot_object::open(
                input.local_bytes().await?,
                &path,
                &self.ring,
                self.session.history(),
                applies,
            )?;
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
