//! Fixed-target reloads, selected by authenticated announcements and the floor.

use crate::sequence_history::sequence_applied::AppliedOriginals;
use crate::{next_slot, SequenceHistory, Session};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{
    IncomingSlot, LoadStep, OperationUpdate, SlotContent, SnapshotReload, SnapshotSource, Unloaded,
};
use coven_format::{
    sequence::{SlotFrame, SnapshotAnnouncement},
    snapshot::SnapshotRecord,
};
use coven_foundation::progress::ProgressReport;
use coven_merge::{Audience, Slot, SlotRange};
use coven_storage::ObjectPath;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SyncError};
use coven_sync_objects::own_removal::OwnRemoval;
use coven_sync_objects::{
    chunk_reader::PartPlaintext,
    floor_object::FloorObject,
    history::History,
    slot_object::{self, ReceivedSlot, SlotBody},
    snapshot_authorship::SnapshotAuthorship,
    snapshot_object::{self, SnapshotObject},
};
use std::collections::BTreeSet;
use std::sync::Arc;

/// End a reload that ends before its load with `result`: remove the staged
/// records of every selected start. A failure to remove them is reported,
/// beside the reload's own failure if it failed too (§16.2).
pub async fn release<T>(
    starts: Vec<ReloadStart>,
    result: Result<T, SyncError>,
) -> Result<T, SyncError> {
    let mut result = result;
    for start in starts {
        if let ReloadStart::Stored(selected) = start {
            result = SyncError::after_cleanup(result, selected.discard().await);
        }
    }
    result
}

/// How a load of selected starts ended, when no failure ended it.
pub enum Installed {
    /// The starts and the slots after them are committed.
    Loaded,
    /// Retention removed slots the starts needed: nothing local changed, and
    /// the newer floor's snapshots are the starts now.
    NewerFloor(Box<FloorObject>),
    /// This slot, which the starts needed, isn't in storage, and no floor
    /// covers it: nothing local changed.
    MissingSlot(Slot),
    /// The floor couldn't be read or didn't check out: nothing local changed.
    /// A failure of the store's floor, not of an audience's data (§18.3).
    FloorFailed(Box<SyncError>),
}

/// What reading the slots up to a floor's `at` found.
pub(crate) enum Advanced {
    /// The history holds them, and they make these audiences read anew.
    Read(BTreeSet<Audience>),
    /// Storage has no object at this slot.
    Missing(Slot),
}

/// The newest announcement of `audience` that `history` can use.
fn newest_usable<'a>(
    history: &'a History,
    audience: &Audience,
) -> Option<&'a SnapshotAnnouncement> {
    history.announcements.values().rev().find(|announcement| {
        announcement.snapshot.audience == *audience && history.usable(announcement)
    })
}

/// Where one audience's reloaded prefix begins.
pub enum ReloadStart {
    /// A selected announced snapshot.
    Stored(SelectedSnapshot),
    /// Nothing of the audience exists up to the slot given: slot zero when no
    /// slot is deleted and no snapshot is announced, or the floor's `at` for a
    /// circle the floor leaves unnamed because it holds no part (§16.4).
    Empty(Audience, u64),
    /// This device's committed prefix, applied to `Session::through`.
    Current(Audience),
}

/// Everything a reload installs besides its starts.
pub struct ReloadInputs {
    target: u64,
    history: History,
    /// The slot `history` holds the slots through.
    through: u64,
    operation: Option<OperationUpdate>,
    /// Audiences the load leaves for their rebuild (§18.3).
    rebuilds: Vec<Audience>,
    /// The floor's store snapshot when the store is among `rebuilds`: read
    /// for its history and staged nowhere, since the database can't hold it.
    store_history: Option<ReadSnapshot>,
}

impl ReloadInputs {
    /// The inputs of a retained reload: the history it installs through
    /// `through` toward `target`, with `operation` as the journal's update, and
    /// no rebuild.
    pub fn retained(
        target: u64,
        history: History,
        through: u64,
        operation: OperationUpdate,
    ) -> Self {
        Self {
            target,
            history,
            through,
            operation: Some(operation),
            rebuilds: Vec::new(),
            store_history: None,
        }
    }
}

/// What a store snapshot records of the slot `incoming` read from it.
fn history_record(
    incoming: &IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>,
) -> Option<SnapshotRecord> {
    match &incoming.content {
        SlotContent::Admin { original, .. } => Some(SnapshotRecord::Admin(original.clone())),
        SlotContent::KeyCopy(original) => Some(SnapshotRecord::KeyCopy(original.clone())),
        SlotContent::Announcement { original, .. } => {
            Some(SnapshotRecord::Announcement(original.clone()))
        }
        SlotContent::Writes { .. } => None,
    }
}

#[path = "sequence_reload_evidence.rs"]
mod evidence;

#[path = "sequence_reload_rebuild.rs"]
mod rebuild;

#[path = "sequence_reload_snapshot.rs"]
mod snapshot;

#[path = "sequence_reload_supply.rs"]
mod supply;
use supply::Supplied;

pub use snapshot::ReadSnapshot;
pub use snapshot::SelectedSnapshot;

impl ReloadStart {
    fn audience(&self) -> &Audience {
        match self {
            ReloadStart::Stored(snapshot) => &snapshot.announcement().snapshot.audience,
            ReloadStart::Empty(audience, _) | ReloadStart::Current(audience) => audience,
        }
    }

    fn covers(&self, through: u64) -> u64 {
        match self {
            ReloadStart::Stored(snapshot) => snapshot.announcement().covers,
            ReloadStart::Empty(_, empty_through) => *empty_through,
            ReloadStart::Current(_) => through,
        }
    }
}

impl SequenceHistory {
    /// The store's floor as storage holds it now; `previous` is the one
    /// last read, reused while the object is unchanged.
    pub async fn read_floor(
        &self,
        previous: Option<&FloorObject>,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<FloorObject>, SyncError> {
        FloorObject::read(
            &self.database,
            self.storage.as_ref(),
            &ObjectPath::floor(self.store()),
            previous,
            ring,
            member,
        )
        .await
    }

    /// The floor's store snapshot announcement: routing until its original
    /// slot and the floor's signature verify.
    fn floor_store_announcement(
        &self,
        floor: &FloorObject,
        ring: &StoreKeyring,
    ) -> Result<SnapshotAnnouncement, SyncError> {
        let original = floor.announcements.first().expect("floor requires snapshots");
        let (_, frame) =
            slot_object::bounded_plaintext(&original.object, &self.path(original.slot), ring)?;
        let SlotFrame::Announcement(announcement) = frame else {
            unreachable!("floor announcement kind");
        };
        if announcement.snapshot.audience != Audience::Store {
            return Err(coven_sync_base::write_object::wrong_identity(&ObjectPath::floor(
                self.store(),
            )));
        }
        Ok(announcement)
    }

    /// The floor's history, from its store snapshot read once and staged
    /// nowhere: for a caller that installs none of its rows.
    pub async fn floor_history(
        &self,
        floor: &FloorObject,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(History, ReadSnapshot), SyncError> {
        let announcement = self.floor_store_announcement(floor, ring)?;
        let object = self.snapshot_prefix(&announcement).await?;
        let snapshot = self
            .read_snapshot(announcement, object, ring, None, None)
            .await
            .map_err(|failure| failure.error)?;
        let history = self.history_from(floor, &snapshot, ring, member).await?;
        Ok((history, snapshot))
    }

    /// The floor's history and its store snapshot, staged to install.
    async fn floor_start(
        &self,
        floor: &FloorObject,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        progress: Option<&mut ProgressReport<LoadStep>>,
    ) -> Result<(History, SelectedSnapshot), SyncError> {
        let announcement = self.floor_store_announcement(floor, ring)?;
        let selected = self.select(announcement, ring, progress).await?;
        match self.history_from_selected(floor, &selected, ring, member).await {
            Ok(history) => Ok((history, selected)),
            Err(error) => release(vec![ReloadStart::Stored(selected)], Err(error)).await,
        }
    }

    /// Extend `history`, which holds slots through `after`, with the kept
    /// slots through `through`, and give each audience that one of them makes
    /// this member read anew. With `compared`, for the history of that floor,
    /// a slot that differs from what the device applied is refused before
    /// `history` takes it (§16.4): a `history` that goes on from the device's
    /// own has none to compare.
    async fn advance_history(
        &self,
        history: &mut History,
        compared: Option<(&AppliedOriginals, &FloorObject)>,
        after: u64,
        through: u64,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Advanced, SyncError> {
        let started = self.clock.elapsed();
        let mut bytes = 0;
        let mut reloads = BTreeSet::new();
        let from = next_slot(after)?;
        let range = SlotRange::new(from, through);
        let mut reads = crate::SlotReads::new(self, range);
        for number in range {
            let path = self.path(number);
            let Some(input) = reads.next().await? else { return Ok(Advanced::Missing(number)) };
            let size = input.object().size;
            if let Some((applied, floor)) = compared {
                if !reads.beside(applied.continues(number, &input, &path)).await? {
                    drop(reads);
                    let refused = self.refuse_parted(input, &path, from).await?;
                    return Err(self.unless_deleted(floor, number, refused, ring, member).await);
                }
            }
            // No read stays unpolled beside the second read of a refused slot.
            let slot = reads
                .beside(self.open_confirmed(input, &path, ring, history, |audience| {
                    coven_sync_base::effects::belongs(&history.state, audience, &member.member())
                }))
                .await?;
            bytes += size;
            let consumed = history.consume(slot, member.member());
            if let SlotContent::Admin { effect: Some(effect), .. } = consumed.content {
                reloads.extend(effect.reload);
            }
            history.acquire(ring, member)?;
        }
        if through > after {
            tracing::info!(
                slots = through - after,
                bytes,
                time = ?(self.clock.elapsed() - started),
                "read the slots between a snapshot and the floor"
            );
        }
        Ok(Advanced::Read(reloads))
    }

    /// The error of a read of the history of the floor `began` that stops at
    /// `slot`, which storage doesn't have or which differs from the applied
    /// one: `refused`, unless retention has deleted the slot meanwhile, where
    /// a late create can have stored other bytes at the free name (§16.4).
    /// The next attempt reads the newer floor.
    pub(crate) async fn unless_deleted(
        &self,
        began: &FloorObject,
        slot: Slot,
        refused: SyncError,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> SyncError {
        match self.missed(Some(began), slot, ring, member).await {
            Installed::MissingSlot(_) => refused,
            Installed::NewerFloor(_) => {
                tracing::warn!(
                    slot = slot.get(),
                    dropped = %refused,
                    "retention deleted a slot while a floor's history was read"
                );
                coven_storage::StorageFailure::NotFound
                    .with_source(format!(
                        "slot {} was deleted while a floor's history was read",
                        slot.get()
                    ))
                    .into()
            }
            Installed::FloorFailed(error) => {
                tracing::warn!(
                    slot = slot.get(),
                    dropped = %refused,
                    "the floor couldn't be read after its history stopped at a slot"
                );
                *error
            }
            Installed::Loaded => unreachable!("a missed slot loads nothing"),
        }
    }

    /// How a load stops at `slot`, which storage doesn't have, having begun
    /// with the floor `began`: the floor read after the miss tells whether
    /// retention deleted the slot meanwhile (§18.3).
    pub(crate) async fn missed(
        &self,
        began: Option<&FloorObject>,
        slot: Slot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Installed {
        match self.read_floor(began, ring, member).await {
            Ok(Some(floor))
                if floor.header.first > slot
                    && began.is_none_or(|began| began.header.first <= slot) =>
            {
                Installed::NewerFloor(Box::new(floor))
            }
            Ok(_) => Installed::MissingSlot(slot),
            Err(error) => Installed::FloorFailed(Box::new(error)),
        }
    }

    /// Load the floor's snapshots and the slots after them to a common
    /// target, reporting loading's steps to `progress` when given (§16.5).
    pub async fn reload_floor(
        &self,
        session: &mut Session,
        mut floor: FloorObject,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        mut progress: Option<&mut ProgressReport<LoadStep>>,
    ) -> Result<(), SyncError> {
        // A blocked slot can't be bypassed by a later floor, except one
        // waiting for a circle key once retention has deleted it: the floor's
        // snapshots cover it, and the key's copy is in the floor's history or
        // in a kept slot, which reading in order never reaches (§6.1, §12.1).
        let waiting = match session.blocked() {
            None => None,
            Some(PendingRecord {
                subject: PendingSubject::Slot(slot),
                reason:
                    PendingReason::KeyUnavailable { audience: Audience::Circle(circle), key, .. },
                ..
            }) => Some((*slot, *circle, *key)),
            Some(record) => return Err(SyncError::Pending(Box::new(record.clone()))),
        };
        if let Some((_, circle, key)) = waiting {
            if let Some(hash) = session.history().commitment(&Audience::Circle(circle), key) {
                let start = floor.header.first;
                if let Some((_, found)) =
                    self.scan_for_stuck_key(session, member, start, circle, key, &hash).await?
                {
                    found.insert(ring)?;
                    self.keys.persist(ring)?;
                }
            }
        }
        let breaking = self.database.breaking_version().await?;
        loop {
            let mut tentative_ring = ring.clone();
            // A store snapshot below this database's version can't be staged
            // in it: the history is read from it alone (§18.3).
            let below = breaking > 0
                && self.floor_store_announcement(&floor, &tentative_ring)?.breaking_version
                    < breaking;
            let mut store_history = None;
            let mut store_snapshot = None;
            let history = if below {
                let (history, read) =
                    self.floor_history(&floor, &mut tentative_ring, member).await?;
                if history.state.rebuilt_by(&Audience::Store, breaking) {
                    store_history = Some(read);
                    history
                } else {
                    let (history, selected) = self
                        .floor_start(&floor, &mut tentative_ring, member, progress.as_deref_mut())
                        .await?;
                    store_snapshot = Some(selected);
                    history
                }
            } else {
                let (history, selected) = self
                    .floor_start(&floor, &mut tentative_ring, member, progress.as_deref_mut())
                    .await?;
                store_snapshot = Some(selected);
                history
            };
            // An audience below this database's version takes no snapshot of
            // the floor, which holds it at that lower version: it waits for
            // its rebuild, as one made readable by a slot does (§18.3).
            let rebuilds: Vec<Audience> = history
                .state
                .readable_audiences(&member.member())
                .into_iter()
                .filter(|audience| history.state.rebuilt_by(audience, breaking))
                .collect();
            let mut starts: Vec<ReloadStart> =
                store_snapshot.into_iter().map(ReloadStart::Stored).collect();
            let selected = async {
                for original in floor.announcements.iter().skip(1) {
                    let announcement = history
                        .announcements
                        .get(&original.slot)
                        .expect("authenticated floor announcement");
                    if coven_sync_base::effects::belongs(
                        &history.state,
                        &announcement.snapshot.audience,
                        &member.member(),
                    ) && !rebuilds.contains(&announcement.snapshot.audience)
                    {
                        starts.push(ReloadStart::Stored(
                            self.select(
                                announcement.clone(),
                                &tentative_ring,
                                progress.as_deref_mut(),
                            )
                            .await?,
                        ));
                    }
                }
                // A circle the floor doesn't name holds no part below `first`
                // (§16.4): it starts empty there.
                for audience in history.state.readable_audiences(&member.member()) {
                    if !starts.iter().any(|start| *start.audience() == audience)
                        && !rebuilds.contains(&audience)
                    {
                        starts.push(ReloadStart::Empty(audience, floor.header.at));
                    }
                }
                Ok(())
            }
            .await;
            if let Err(error) = selected {
                return release(starts, Err(error)).await;
            }
            let target = starts
                .iter()
                .map(|start| start.covers(session.through()))
                .chain(store_history.iter().map(|read| read.announcement().covers))
                .max()
                .expect("store snapshot")
                .max(session.through());
            let installed = self
                .install_selected(
                    session,
                    starts,
                    ReloadInputs {
                        target,
                        history,
                        through: floor.header.at,
                        operation: None,
                        rebuilds: rebuilds.clone(),
                        store_history,
                    },
                    &mut tentative_ring,
                    member,
                    Some(&floor),
                    progress.is_some(),
                )
                .await?;
            match installed {
                // The slots the snapshots needed are gone: loading starts
                // over from the newer floor's snapshots.
                Installed::NewerFloor(newer) => {
                    floor = *newer;
                    if let Some(progress) = progress.as_deref_mut() {
                        progress.restart();
                    }
                }
                Installed::MissingSlot(slot) => return Err(self.damaged_slot(slot)),
                Installed::FloorFailed(error) => return Err(*error),
                Installed::Loaded => {
                    *ring = tentative_ring;
                    if let Some((slot, _, _)) = waiting {
                        self.database.clear_pending(PendingSubject::Slot(slot)).await?;
                        session.resumed();
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Load the audiences an applied admin slot made `required`: a raise's or
    /// reset's audience from its prepared body, a newly readable circle from
    /// its newest usable snapshot. Where that start's following slots lie
    /// below the floor's first kept slot, or a newly readable circle has
    /// none, the floor's snapshot for that audience is the start, and the load
    /// goes on to the floor's `at` (§16.5).
    pub async fn reload_activation(
        &self,
        session: &mut Session,
        slot: Slot,
        required: &[Audience],
        history: History,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Installed, SyncError> {
        let mut ring = ring.clone();
        let own = |audience: &Audience| newest_usable(&history, audience);
        // The floor, when an audience's own start needs slots below its first
        // kept slot or has none.
        let floor = session.floor().cloned();
        let short = |floor: &FloorObject| {
            required.iter().any(|audience| {
                own(audience)
                    .is_none_or(|own| own.covers.saturating_add(1) < floor.header.first.get())
            })
        };
        let supply = match &floor {
            Some(floor) if short(floor) => {
                match self.floor_supply(floor, &history, slot, &mut ring, member).await? {
                    Supplied::Supply(supply) => Some(supply),
                    Supplied::Missing(slot) => {
                        return Ok(self.missed(Some(floor), slot, &mut ring, member).await)
                    }
                    Supplied::FloorFailed(error) => {
                        return Ok(Installed::FloorFailed(Box::new(error)))
                    }
                }
            }
            _ => None,
        };
        let readable = history.state.readable_audiences(&member.member());
        let mut starts = Vec::new();
        let mut rebuilds = Vec::new();
        let selected = async {
            for audience in required {
                starts.extend(match (own(audience), &supply) {
                    (own, Some(supply)) => {
                        match supply.required(self, audience, own, &ring, member).await? {
                            Ok(start) => start,
                            Err(deleted) => return Ok(Some(deleted)),
                        }
                    }
                    (Some(own), None) => {
                        Some(ReloadStart::Stored(self.select(own.clone(), &ring, None).await?))
                    }
                    // No slot is deleted: a newly readable circle without a
                    // snapshot loads every slot from the start.
                    (None, None) => Some(ReloadStart::Empty(audience.clone(), 0)),
                });
            }
            // A circle that the member leaves on the way has nothing left to load.
            let others = |audience: &&Audience| {
                !required.contains(audience)
                    && supply.as_ref().is_none_or(|supply| supply.reads(audience, member))
            };
            let replaced = |audience: &Audience| {
                supply.as_ref().is_some_and(|supply| supply.replaced.contains(audience))
            };
            for audience in readable.iter().filter(others).filter(|audience| !replaced(audience)) {
                starts.push(ReloadStart::Current(audience.clone()));
            }
            let Some(supply) = &supply else { return Ok(None) };
            let breaking = self.database.breaking_version().await?;
            for audience in supply.replaced.iter().filter(others) {
                // One below this device's version waits for its rebuild (§18.3).
                if supply.history.state.rebuilt_by(audience, breaking) {
                    rebuilds.push(audience.clone());
                } else {
                    starts.push(supply.start(self, audience, &ring).await?);
                }
            }
            Ok::<_, SyncError>(None)
        }
        .await;
        match selected {
            Ok(None) => {}
            Ok(Some(slot)) => {
                let stopped = self.missed(floor.as_ref(), slot, &mut ring, member).await;
                return release(starts, Ok(stopped)).await;
            }
            Err(error) => return release(starts, Err(error)).await,
        }
        let (target, history) = match supply {
            Some(supply) => (supply.target, supply.history),
            None => (slot.get(), history),
        };
        self.install_selected(
            session,
            starts,
            ReloadInputs {
                target,
                history,
                through: target,
                operation: None,
                rebuilds,
                store_history: None,
            },
            &mut ring,
            member,
            floor.as_ref(),
            false,
        )
        .await
    }

    /// Install the starts and the slots after them, or say why nothing local
    /// changed: a newer floor, after which the fixed target's data is selected
    /// again, or a missing slot.
    /// Every selected start's staged records are gone when this returns:
    /// the load took them, or the reload removed them (§16.2).
    pub async fn install_selected(
        &self,
        session: &mut Session,
        mut starts: Vec<ReloadStart>,
        inputs: ReloadInputs,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        previous_floor: Option<&FloorObject>,
        reporting: bool,
    ) -> Result<Installed, SyncError> {
        let installed = self
            .install_starts(session, &mut starts, inputs, ring, member, previous_floor, reporting)
            .await;
        release(starts, installed).await
    }

    /// Read the slots the starts need, then install them and the starts in
    /// one transaction. When `reporting`, the install reports its steps on
    /// the database's writer thread, into the same watch as the steps
    /// before it (§13.4). The load takes the starts, leaving none, as the
    /// last phase of their stagings; a return before it leaves them all.
    async fn install_starts(
        &self,
        session: &mut Session,
        starts: &mut Vec<ReloadStart>,
        inputs: ReloadInputs,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        previous_floor: Option<&FloorObject>,
        reporting: bool,
    ) -> Result<Installed, SyncError> {
        let ReloadInputs { target, history, through, operation, rebuilds, store_history } = inputs;
        let first = starts
            .iter()
            .map(|start| start.covers(session.through()))
            .chain(store_history.iter().map(|read| read.announcement().covers))
            .min()
            .expect("reload audience");
        let applied = self.applied_originals().await?;
        let mut rows = 0;
        let mut unstaged_history = Vec::new();
        let (mut at_target, store_covers, mut removed) = match starts.iter().find_map(|start| {
            match start {
                ReloadStart::Stored(snapshot)
                    if snapshot.announcement().snapshot.audience == Audience::Store =>
                {
                    Some(snapshot)
                }
                _ => None,
            }
        }) {
            Some(store_snapshot) => {
                let body = store_snapshot.body();
                let covers = store_snapshot.announcement().covers;
                applied.check_snapshot(&body.originals, covers, store_snapshot.path())?;
                rows = body.header.merge_rows();
                let (history, removed) =
                    self.restore_to_removal(&body.originals, ring, member, |_| ())?;
                (history, store_snapshot.announcement().covers, removed)
            }
            None => match &store_history {
                Some(read) => {
                    // No row of this snapshot is staged, so the load is
                    // given what it records of its history.
                    let body = read.body();
                    let path = snapshot_object::path(self.store(), &read.announcement().snapshot)?;
                    applied.check_snapshot(&body.originals, read.announcement().covers, &path)?;
                    let (history, removed) =
                        self.restore_to_removal(&body.originals, ring, member, |incoming| {
                            unstaged_history.extend(history_record(incoming));
                        })?;
                    unstaged_history.extend(body.claims.iter().cloned().map(SnapshotRecord::Claim));
                    (history, read.announcement().covers, removed)
                }
                None => (session.history().clone(), session.through(), None),
            },
        };
        let started = self.clock.elapsed();
        let mut bytes = 0;
        let mut slots = Vec::new();
        let mut missing = None;
        let mut parted = None;
        let from = next_slot(first)?;
        let range = SlotRange::new(from, target);
        let mut reads = crate::SlotReads::new(self, range);
        for number in range {
            if removed.is_some() {
                break;
            }
            let path = self.path(number);
            let Some(input) = reads.next().await? else {
                missing = Some(number);
                break;
            };
            bytes += input.object().size;
            if !reads.beside(applied.continues(number, &input, &path)).await? {
                parted = Some((input, path));
                break;
            }
            let received = self
                .open_confirmed(input, &path, ring, &history, |audience| {
                    starts.iter().any(|start| start.audience() == audience)
                })
                .await?;
            if number.get() > session.through() && number.get() > store_covers {
                self.check_copy(&received, &path).await?;
            }
            let incoming = if number.get() > store_covers {
                let incoming = at_target.consume(received, member.member());
                at_target.acquire(ring, member)?;
                removed = OwnRemoval::of(&at_target, self.device, &incoming);
                incoming
            } else {
                retained_slot(received)
            };
            slots.push(incoming);
        }
        // Cancel the reads past the stop: one left unpolled can be given a
        // lock that the floor read waits for.
        drop(reads);
        let parted = match parted {
            Some((input, path)) => Some((self.refuse_parted(input, &path, from).await?, path)),
            None => None,
        };
        // A reload past this device's own removal, or its member's, stops
        // there, as reading the removal's slot does: it installs none of
        // what it read (§14.1).
        if let Some(removed) = removed {
            return Err(self.stop_at_removal(session, &at_target, removed, member).await);
        }
        let floor = match self.read_floor(previous_floor, ring, member).await {
            Ok(floor) => floor,
            Err(error) => {
                if let Some((refused, path)) = &parted {
                    tracing::warn!(
                        ?path,
                        dropped = %refused,
                        "the floor couldn't be read after a slot that differs"
                    );
                }
                return Ok(Installed::FloorFailed(Box::new(error)));
            }
        };
        if let Some(newer) = floor.as_ref().filter(|floor| floor.header.first > from) {
            if let Some((refused, path)) = &parted {
                tracing::warn!(
                    ?path,
                    dropped = %refused,
                    "retention passed the slots of a load that read one that differs"
                );
            }
            return Ok(Installed::NewerFloor(Box::new(newer.clone())));
        }
        // Refused only now: retention may have deleted the slot, and a late
        // create stored other bytes at its free name.
        if let Some((refused, _)) = parted {
            return Err(refused);
        }
        if let Some(number) = missing {
            return Ok(Installed::MissingSlot(number));
        }
        // This floor can be newer than the target: one written after a later
        // announcement names it. It is checked against the history through
        // its `at` (§16.4, §16.5).
        if let Some(floor) = &floor {
            let checked =
                self.authenticate_floor_from(floor, &history, through, ring, member).await;
            if let Err(error) = checked {
                return Ok(Installed::FloorFailed(Box::new(error)));
            }
        }
        let fetched = slots.len();
        let reading = self.clock.elapsed() - started;
        let authenticating = self.clock.elapsed();
        // Each start's signer, in the starts' order; only stored starts have one.
        for start in starts.iter() {
            if let ReloadStart::Stored(selected) = start {
                selected.authenticate(&history)?;
            }
        }
        self.follow_person_entries(session.history(), &at_target, member)?;
        self.keys.persist(ring)?;
        // A failure in a stored start's body is judged at its object, once a
        // second staging agrees (§19.1).
        let stored: Vec<_> = starts
            .iter()
            .filter_map(|start| match start {
                ReloadStart::Stored(selected) => {
                    Some((selected.announcement().clone(), selected.path().clone()))
                }
                ReloadStart::Current(_) | ReloadStart::Empty(..) => None,
            })
            .collect();
        let sources = std::mem::take(starts)
            .into_iter()
            .map(|start| match start {
                ReloadStart::Current(audience) => SnapshotSource::Current(audience),
                ReloadStart::Empty(audience, covers) => SnapshotSource::Empty(audience, covers),
                ReloadStart::Stored(selected) => selected.into_source(),
            })
            .collect();
        let authenticating = self.clock.elapsed() - authenticating;
        let loading = self.clock.elapsed();
        let authorship = Arc::new(SnapshotAuthorship {
            store: self.store(),
            history: history.clone(),
            ring: ring.clone(),
            rebuilt: None,
        });
        let loaded = self
            .database
            .load_snapshots::<PendingRecord, _>(
                SnapshotReload {
                    snapshots: sources,
                    slots,
                    target,
                    state: at_target.state.clone(),
                    // As the starts were selected: a circle that the member
                    // leaves after the target is not loaded either.
                    reads: history.state.readable_circles(&member.member()),
                    not_left: history.circles_not_left(&member.member()),
                    roles: at_target.roles(),
                    cutoffs: at_target
                        .cutoffs
                        .iter()
                        .map(|cutoff| (cutoff.slot, cutoff.change.clone()))
                        .collect(),
                    boundaries: at_target.boundaries.clone(),
                    provider_access: at_target.provider_access(member.member())?,
                    operation,
                    rebuilds: rebuilds
                        .into_iter()
                        .map(|audience| match audience {
                            Audience::Store => Unloaded::Store {
                                covers: store_history
                                    .as_ref()
                                    .map_or(target, |read| read.announcement().covers),
                                history: std::mem::take(&mut unstaged_history),
                            },
                            Audience::Circle(circle) => Unloaded::Circle { circle, covers: target },
                        })
                        .collect(),
                    member: member.member(),
                    authorship,
                },
                reporting.then(|| ProgressReport::of(&self.progress, self.clock.clone())),
            )
            .await;
        if let Err(error) = loaded {
            return Err(self.judge_staged_body(error, &stored, ring).await);
        }
        tracing::info!(
            store_rows = rows,
            slots = fetched,
            bytes,
            target,
            reading = ?reading,
            authenticating = ?authenticating,
            loading = ?(self.clock.elapsed() - loading),
            "loaded snapshots and the slots after them"
        );
        session.reloaded(at_target, target, floor);
        self.check_binding(session, member)?;
        Ok(Installed::Loaded)
    }
}
impl SequenceHistory {
    /// History from a store snapshot's `originals`, which stops at this
    /// device's removal, or its member's, when they hold it.
    fn restore_to_removal(
        &self,
        originals: &[coven_format::floor::OriginalSlot],
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        mut each: impl FnMut(&IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>),
    ) -> Result<(History, Option<OwnRemoval>), SyncError> {
        let mut removed = None;
        let history =
            History::restore_while(originals, self.store(), ring, member, |history, incoming| {
                each(incoming);
                removed = OwnRemoval::of(history, self.device, incoming);
                removed.is_none()
            })?;
        Ok((history, removed))
    }

    /// Stop for good at `removed`, the removal `history` ends at, which a
    /// reload found past the slots this device applied. When the removal is
    /// the member's, the person's saved entries go first, as before the
    /// removal's slot applies. The device then keeps its copy with the
    /// removal's state, and its app's operations end (§14.1).
    async fn stop_at_removal(
        &self,
        session: &Session,
        history: &History,
        removed: OwnRemoval,
        member: &MemberIdentity,
    ) -> SyncError {
        if let Err(error) = self.follow_person_entries(session.history(), history, member) {
            return error;
        }
        if let Err(error) = self.database.stop_at_removal(removed.state).await {
            return error.into();
        }
        self.state.set(coven_sync_base::SequenceStatus::Stopped(
            coven_sync_base::SyncFailure::Removed(removed.removal),
        ));
        SyncError::Removed(removed.removal)
    }
}

/// A slot at or below the store snapshot's coverage: the snapshot, or this
/// device when none is loaded, already holds its kept originals.
pub fn retained_slot(
    received: ReceivedSlot,
) -> IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>> {
    let (received, body) = received.into_parts();
    let content = match body {
        SlotBody::Writes { size, writes } => SlotContent::Writes { size, writes },
        SlotBody::Bounded { frame: SlotFrame::Admin(_), original } => {
            SlotContent::Admin { original, effect: None }
        }
        SlotBody::Bounded { frame: SlotFrame::KeyCopy, original } => SlotContent::KeyCopy(original),
        SlotBody::Bounded { frame: SlotFrame::Announcement(_), original } => {
            SlotContent::Announcement { original, accepted: None }
        }
    };
    IncomingSlot {
        slot: received.slot(),
        header: received.header,
        digest: received.digest,
        content,
    }
}
