//! The rebuild of a circle, or of the store itself, this device reads below
//! its version: in a store of its own, the audience and the store as they were
//! at the slot the device's migration marker read through, migrated, read
//! forward to the applied slot, then installed as the audience's snapshot
//! (§18.3).

use super::{release, retained_slot, ReloadStart};
use crate::{next_slot, SequenceHistory, Session};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{RebuildDatabase, SnapshotReload, SnapshotSource};
use coven_format::write::WriteHeader;
use coven_merge::{Audience, Slot, SlotRange};
use coven_sync_base::{PendingRecord, Refusal, SyncError};
use coven_sync_objects::{history::History, slot_object, snapshot_authorship::SnapshotAuthorship};
use std::sync::Arc;

type RebuildSlot = coven_database::IncomingSlot<
    coven_database::DownloadedWriteStream<coven_sync_objects::chunk_reader::PartPlaintext>,
>;

/// The slot a circle's rebuild starts reading after: its start's coverage,
/// or, with no start, the slot before the floor's first kept slot when the
/// floor leaves the circle unnamed, since a circle the floor doesn't name
/// holds no part below it (§16.4); otherwise slot zero.
fn circle_covers(
    session: &Session,
    audience: &Audience,
    starts: &coven_sync_objects::history_rebuild::RebuildStarts,
) -> u64 {
    if let Some(start) = &starts.circle {
        return start.covers;
    }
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

/// The first slot a rebuild of `audience` from `starts` reads.
fn first_read(
    session: &Session,
    audience: &Audience,
    starts: &coven_sync_objects::history_rebuild::RebuildStarts,
) -> u64 {
    // The store's own rebuild reads only the store's start.
    let own = (*audience != Audience::Store).then(|| circle_covers(session, audience, starts));
    own.into_iter()
        .chain([starts.store.as_ref().map_or(0, |announcement| announcement.covers)])
        .min()
        .unwrap_or(0)
        + 1
}

/// A rebuild's failure, kept with its cause as a database failure.
fn failed(error: coven_database::RebuildError) -> SyncError {
    SyncError::Failed { failure: coven_sync_base::LocalFailure::Database, source: Arc::new(error) }
}

impl SequenceHistory {
    /// Rebuild every circle waiting for it whose migration marker has landed
    /// (§18.3). A rebuild that fails leaves the circle waiting, the real store
    /// as it was and nothing of the rebuild behind; the pass reports the
    /// failure and the next one runs it again.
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
        for (audience, marker) in self.database.rebuilds_waiting().await? {
            if !session.history().state.rebuilt_by(&audience, breaking) {
                let applied = Slot::new(session.through()).expect("a wait follows an applied slot");
                let history = session.history().clone();
                self.reload_activation(session, applied, &[audience], history, ring, member)
                    .await?;
                continue;
            }
            // One with no marker waits for this device's registration.
            let Some(marker) = marker else {
                continue;
            };
            let Some((header, Some(_))) = self.database.write_header(marker).await? else {
                continue;
            };
            self.rebuild(session, ring, member, audience, header).await?;
        }
        Ok(())
    }

    async fn rebuild(
        &self,
        session: &mut Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        audience: Audience,
        header: WriteHeader,
    ) -> Result<(), SyncError> {
        let version = session.history().state.reached(&audience);
        let starts = session.history().rebuild_starts(&audience, version, header.read_through);
        // Retention may have removed the slots after the starts while the
        // marker was in flight. A new marker changes one thing, the slot the
        // starts are chosen through: it helps when the starts chosen through
        // the slot applied now have their slots, and the next pass rebuilds
        // from it. When even those start below the floor, the history is gone
        // for good, which storage in good order never allows (§16.6).
        let needed = first_read(session, &audience, &starts);
        if let Some(floor) = session.floor().filter(|floor| floor.header.first.get() > needed) {
            // Only history read through the floor says what it names.
            if session.through() < floor.header.at {
                tracing::warn!(
                    ?audience,
                    applied = session.through(),
                    floor_at = floor.header.at,
                    first = floor.header.first.get(),
                    "a rebuild waits for the slots through its floor to be read"
                );
                return Ok(());
            }
            let now = session.history().rebuild_starts(&audience, version, session.through());
            let needed = first_read(session, &audience, &now);
            if floor.header.first.get() > needed {
                let missing = Slot::new(needed).expect("the slot after a coverage");
                return Err(coven_sync_base::write_object::damaged(
                    &self.path(missing),
                    Refusal::Parse { cause: None },
                ));
            }
            self.database.restart_rebuilds().await?;
            return Ok(());
        }
        let mut ring = ring.clone();
        // A circle can be ahead of the store, whose newest snapshot is then
        // below the circle's version: the rebuild starts at the store's.
        let store_version = starts
            .store
            .as_ref()
            .map(|announcement| announcement.breaking_version)
            .filter(|store| *store < version && audience != Audience::Store);
        let mut rebuild = self
            .database
            .open_rebuild(audience.clone(), store_version.unwrap_or(version))
            .await
            .map_err(failed)?;
        let migrated = self
            .migrated_circle(
                session,
                &mut ring,
                member,
                &audience,
                &header,
                &starts,
                (store_version.is_some()).then_some(version),
                &mut rebuild,
            )
            .await;
        if let Err(error) = migrated {
            return match rebuild.discard().await {
                Ok(()) => Err(error),
                Err(cleanup) => Err(SyncError::cleanup(error, failed(cleanup))),
            };
        }
        let id = coven_format::admin::SnapshotId {
            audience: audience.clone(),
            device: self.device,
            number: self.database.reserve_snapshot_number().await?.get(),
        };
        let key = session.history().sending_key(&ring, member.member(), &audience)?;
        let hasher =
            coven_sync_base::write_seal::derive(&ring, &audience, key)?.authorship_hasher();
        let (staging, raise) =
            rebuild.export(id.clone(), key, hasher, &self.database).await.map_err(failed)?;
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
                    cutoffs: Self::cutoffs(session.history()),
                    provider_access: session.history().provider_access(member.member())?,
                    boundaries: session.history().boundaries.clone(),
                    operation: None,
                    rebuilds: Vec::new(),
                    member: member.member(),
                    authorship,
                },
                audience,
                header.position,
            )
            .await?;
        Ok(())
    }

    fn cutoffs(history: &History) -> Vec<(coven_merge::Slot, coven_format::admin::StoreChange)> {
        history.cutoffs.iter().map(|cutoff| (cutoff.slot, cutoff.change.clone())).collect()
    }

    /// Load the circle and the store at the slot the marker read through into
    /// `rebuild`, migrate there under the marker's header, and read on to the
    /// applied slot.
    async fn migrated_circle(
        &self,
        session: &Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
        header: &WriteHeader,
        starts: &coven_sync_objects::history_rebuild::RebuildStarts,
        circle_version: Option<u32>,
        rebuild: &mut RebuildDatabase,
    ) -> Result<(), SyncError> {
        let input = header.read_through;
        let mut selected: Vec<ReloadStart> = Vec::new();
        let first_starts = [&starts.store, &starts.circle];
        let first_starts = match circle_version {
            // The store alone, at its own version.
            Some(_) => &first_starts[..1],
            None => &first_starts[..],
        };
        for announcement in first_starts {
            let Some(announcement) = announcement else {
                continue;
            };
            match self.select_into(announcement.clone(), ring, None, Some(rebuild)).await {
                Ok(snapshot) => selected.push(ReloadStart::Stored(snapshot)),
                Err(error) => return release(selected, Err(error)).await,
            }
        }
        let stored: Vec<_> = selected
            .iter()
            .filter_map(|start| match start {
                ReloadStart::Stored(snapshot) => {
                    Some((snapshot.announcement().clone(), snapshot.path().clone()))
                }
                ReloadStart::Current(_) | ReloadStart::Empty(..) => None,
            })
            .collect();
        let first_audience = circle_version.map_or(audience, |_| &Audience::Store);
        let reloaded = self
            .first_reload(session, ring, member, first_audience, starts, input, &mut selected)
            .await;
        let (reload, mut at) = match reloaded {
            Ok(reloaded) => reloaded,
            Err(error) => return release(selected, Err(error)).await,
        };
        if let Err(error) = rebuild.load::<PendingRecord, _>(reload, starts.store_through).await {
            return Err(self.judge_staged_body(error, &stored, ring).await);
        }
        if let Some(version) = circle_version {
            rebuild.migrate_store_to(audience.clone(), version).await.map_err(failed)?;
            self.load_circle_over_store(
                session, ring, member, audience, starts, &at, input, rebuild,
            )
            .await?;
        }
        rebuild.migrate(header.clone()).await.map_err(failed)?;
        let target = session.through();
        let mut slots = Vec::new();
        self.read_rebuild_slots(
            session, ring, member, audience, &mut at, 0, input, target, true, &mut slots,
        )
        .await?;
        let forward = SnapshotReload {
            snapshots: std::iter::once(Audience::Store)
                .chain((*audience != Audience::Store).then(|| audience.clone()))
                .map(SnapshotSource::Current)
                .collect(),
            slots,
            target,
            state: at.state.clone(),
            roles: at.roles(),
            cutoffs: Self::cutoffs(&at),
            provider_access: Vec::new(),
            boundaries: at.boundaries.clone(),
            operation: None,
            rebuilds: Vec::new(),
            member: member.member(),
            authorship: Arc::new(SnapshotAuthorship {
                store: self.store(),
                history: session.history().clone(),
                ring: ring.clone(),
                rebuilt: None,
            }),
        };
        rebuild
            .load::<PendingRecord, _>(forward, starts.store_through_at(target))
            .await
            .map_err(SyncError::from)?;
        Ok(())
    }

    /// Load the circle into a rebuild whose store already holds the store at
    /// the circle's version: the circle's newest snapshot and the circle's
    /// parts in the slots after it, through the slot the store was read to.
    async fn load_circle_over_store(
        &self,
        session: &Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
        starts: &coven_sync_objects::history_rebuild::RebuildStarts,
        at: &History,
        input: u64,
        rebuild: &mut RebuildDatabase,
    ) -> Result<(), SyncError> {
        let mut snapshots = vec![SnapshotSource::Current(Audience::Store)];
        let mut stored = Vec::new();
        let covers = circle_covers(session, audience, starts);
        match &starts.circle {
            Some(announcement) => {
                let snapshot =
                    self.select_into(announcement.clone(), ring, None, Some(rebuild)).await?;
                if let Err(error) = snapshot.authenticate(session.history()) {
                    return release(vec![ReloadStart::Stored(snapshot)], Err(error)).await;
                }
                stored.push((snapshot.announcement().clone(), snapshot.path().clone()));
                snapshots.push(snapshot.into_source());
            }
            None => snapshots.push(SnapshotSource::Empty(audience.clone(), covers)),
        }
        let mut slots = Vec::new();
        let mut at = at.clone();
        self.read_rebuild_slots(
            session,
            ring,
            member,
            audience,
            &mut at,
            u64::MAX,
            covers,
            input,
            false,
            &mut slots,
        )
        .await?;
        let reload = SnapshotReload {
            snapshots,
            slots,
            target: input,
            state: at.state.clone(),
            roles: at.roles(),
            cutoffs: Self::cutoffs(&at),
            provider_access: Vec::new(),
            boundaries: at.boundaries.clone(),
            operation: None,
            rebuilds: Vec::new(),
            member: member.member(),
            authorship: Arc::new(SnapshotAuthorship {
                store: self.store(),
                history: session.history().clone(),
                ring: ring.clone(),
                rebuilt: None,
            }),
        };
        if let Err(error) = rebuild.load::<PendingRecord, _>(reload, starts.store_through).await {
            return Err(self.judge_staged_body(error, &stored, ring).await);
        }
        Ok(())
    }

    /// The input to the first load: the starts' stagings, the slots after
    /// them through `input`, and the history at `input`, which the forward
    /// load continues from.
    async fn first_reload(
        &self,
        session: &Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
        starts: &coven_sync_objects::history_rebuild::RebuildStarts,
        input: u64,
        selected: &mut Vec<ReloadStart>,
    ) -> Result<
        (
            SnapshotReload<
                coven_database::SnapshotStaging,
                coven_database::DownloadedWriteStream<
                    coven_sync_objects::chunk_reader::PartPlaintext,
                >,
            >,
            History,
        ),
        SyncError,
    > {
        let store_start = selected.iter().find_map(|start| match start {
            ReloadStart::Stored(snapshot)
                if snapshot.announcement().snapshot.audience == Audience::Store =>
            {
                Some(snapshot)
            }
            _ => None,
        });
        let (mut at, store_covers) = match store_start {
            Some(snapshot) => (
                History::restore(&snapshot.body().originals, self.store(), ring, member)?,
                snapshot.announcement().covers,
            ),
            None => (History::default(), 0),
        };
        // The store's own rebuild has no circle: its slots start where the
        // store's snapshot ends.
        let circle_covers = if *audience == Audience::Store {
            store_covers
        } else {
            circle_covers(session, audience, starts)
        };
        let mut slots = Vec::new();
        self.read_rebuild_slots(
            session,
            ring,
            member,
            audience,
            &mut at,
            store_covers,
            circle_covers.min(starts.store.as_ref().map_or(0, |a| a.covers)),
            input,
            true,
            &mut slots,
        )
        .await?;
        for start in selected.iter() {
            if let ReloadStart::Stored(snapshot) = start {
                snapshot.authenticate(session.history())?;
            }
        }
        let mut snapshots = Vec::new();
        if starts.store.is_none() {
            snapshots.push(SnapshotSource::Empty(Audience::Store, 0));
        }
        if starts.circle.is_none() && *audience != Audience::Store {
            snapshots.push(SnapshotSource::Empty(audience.clone(), circle_covers));
        }
        for start in std::mem::take(selected) {
            match start {
                ReloadStart::Stored(snapshot) => snapshots.push(snapshot.into_source()),
                _ => unreachable!("every selected start is stored"),
            }
        }
        // The starts were taken; a failure from here on has nothing to release.
        let reload = SnapshotReload {
            snapshots,
            slots,
            target: input,
            state: at.state.clone(),
            roles: at.roles(),
            cutoffs: Self::cutoffs(&at),
            provider_access: Vec::new(),
            boundaries: at.boundaries.clone(),
            operation: None,
            rebuilds: Vec::new(),
            member: member.member(),
            authorship: Arc::new(SnapshotAuthorship {
                store: self.store(),
                history: session.history().clone(),
                ring: ring.clone(),
                rebuilt: None,
            }),
        };
        Ok((reload, at))
    }

    /// The slots after `first` through `last`, opened for the circle and the
    /// store, and consumed into `at` where the store's snapshot, which holds
    /// the kept originals through `store_covers`, doesn't.
    async fn read_rebuild_slots(
        &self,
        session: &Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        audience: &Audience,
        at: &mut History,
        store_covers: u64,
        first: u64,
        last: u64,
        store_parts: bool,
        slots: &mut Vec<RebuildSlot>,
    ) -> Result<(), SyncError> {
        let range = SlotRange::new(next_slot(first)?, last);
        let mut reads = crate::SlotReads::new(self, range);
        for number in range {
            let path = self.path(number);
            let input = reads.next().await?.ok_or_else(|| {
                coven_sync_base::write_object::damaged(&path, Refusal::Parse { cause: None })
            })?;
            let received = slot_object::open(
                input.local_bytes().await?,
                &path,
                ring,
                session.history(),
                |opened| (store_parts && *opened == Audience::Store) || opened == audience,
            )?;
            slots.push(if number.get() > store_covers {
                let incoming = at.consume(received, member.member());
                at.acquire(ring, member)?;
                incoming
            } else {
                retained_slot(received)
            });
        }
        Ok(())
    }
}
