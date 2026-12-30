//! Which announcements a load can still start from (§16.6). Their files stay
//! in storage, and theirs are the names that a file check counts (§17.10).

use crate::retention_facet::sequence_retention::RetentionWork;
use crate::Retention;
use coven_database::{operation_kind, OperationRecord};
use coven_format::admin::SnapshotFileId;
use coven_format::sequence::{Purpose, SnapshotAnnouncement};
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, Slot};
use coven_sync_base::SyncError;
use coven_sync_history::Session;
use coven_sync_objects::history::History;
use std::collections::{BTreeMap, BTreeSet};

/// What this device's open operations need of storage, and what its retention
/// still has to do there.
#[derive(Default)]
pub(crate) struct JournaledWork {
    /// The announcements that a floor write in progress names.
    pub(crate) floors: BTreeSet<Slot>,
    /// The snapshot files that an open operation owns: one being captured,
    /// uploaded, announced or activated, and that of a raise or reset that
    /// waits for its entry or its undo.
    pub(crate) open: BTreeSet<SnapshotFileId>,
    /// The snapshot files queued for deletion.
    pub(crate) deleting: BTreeSet<SnapshotFileId>,
    /// The devices gone for good whose folders a journaled listing will list.
    pub(crate) gone_listings: BTreeSet<DeviceId>,
    /// Whether a listing of this device's own folders is journaled.
    pub(crate) own_listing: bool,
    /// The floor bodies that wait to be deleted.
    pub(crate) live_bodies: BTreeSet<(DeviceId, Slot)>,
}

impl JournaledWork {
    pub(crate) fn read(records: &[OperationRecord]) -> Result<Self, SyncError> {
        let mut journaled = Self::default();
        for record in records {
            match record.kind.as_str() {
                operation_kind::SEQUENCE => {
                    let work: coven_sync_operations::SequenceOperation =
                        serde_json::from_slice(&record.data)?;
                    journaled.open.extend(work.snapshot().cloned());
                }
                operation_kind::SEQUENCE_RETENTION => match serde_json::from_slice(&record.data)? {
                    RetentionWork::Capture(capture) => {
                        journaled.floors.extend(capture.announcements)
                    }
                    RetentionWork::Floor(artifact) => {
                        journaled.floors.extend(artifact.capture.announcements)
                    }
                    RetentionWork::Snapshot(id) => {
                        journaled.deleting.insert(id);
                    }
                    RetentionWork::GoneListing(device) => {
                        journaled.gone_listings.insert(device);
                    }
                    RetentionWork::OwnListing => journaled.own_listing = true,
                    RetentionWork::LiveBody { device, number } => {
                        journaled.live_bodies.insert((device, number));
                    }
                    RetentionWork::Delete { .. } => (),
                },
                _ => (),
            }
        }
        Ok(journaled)
    }
}

/// Whether the raise or reset that `announcement` was prepared for can still
/// land and name it. Its writer has to be able to write, with the operation
/// open when that is this device, `own`, and nothing newer covers more.
pub(crate) fn may_be_activated(
    history: &History,
    announcement: &SnapshotAnnouncement,
    own: DeviceId,
    journaled: &JournaledWork,
) -> bool {
    let Some(id) = announcement.prepared_id() else { return false };
    let named = history.boundaries.iter().any(|coverage| *coverage.boundary.snapshot() == id);
    let writes = match id.device == own {
        true => journaled.open.contains(&id),
        false => history.gone_for_good(id.device).is_none(),
    };
    !named && writes && history.preparation_current(announcement)
}

impl Retention {
    /// The kept announcements that a load can still start from. Each other one
    /// is past: no device loads it, now or after a later entry
    /// (`SnapshotChoice.past_stays_unloaded`). One of these keeps it:
    ///
    /// - the floor names it, or a floor write in progress here does;
    /// - a rebuild of a circle below the store starts from it or replays it;
    /// - it is a raise's or a reset's whose entry can still land;
    /// - it is a raise's or a reset's whose entry landed, and the floor doesn't
    ///   cover the entry, or no newer usable announcement past grace covers as
    ///   much;
    /// - it is ordinary, and the floor names no later one of its audience, or
    ///   no newer usable announcement past grace covers as much. A floor write
    ///   that another device journaled can name it until the floor names a
    ///   later one.
    pub(crate) async fn loadable_announcements(
        &self,
        session: &Session,
        journaled: &JournaledWork,
    ) -> Result<BTreeSet<Slot>, SyncError> {
        let history = session.history();
        let first = session.floor().map_or(Slot::FIRST, |floor| floor.header.first);
        let floor: BTreeMap<&Audience, (Slot, u64)> = session
            .floor()
            .into_iter()
            .flat_map(|floor| &floor.header.snapshots)
            .filter_map(|slot| {
                let announcement = history.announcements.get(slot)?;
                Some((&announcement.audience, (*slot, announcement.covers)))
            })
            .collect();
        let rebuilds = history.rebuild_reads();
        let mut named = journaled.floors.clone();
        named.extend(floor.values().map(|(slot, _)| *slot));
        named.extend(rebuilds.iter().filter_map(|read| read.snapshot.map(|(slot, _)| slot)));
        let replayed: BTreeSet<&SnapshotFileId> =
            rebuilds.iter().flat_map(|read| &read.replay).collect();
        let mut loadable = BTreeSet::new();
        for (slot, announcement) in &history.announcements {
            let floor = floor.get(&announcement.audience);
            let entry = announcement.prepared_id().map(|id| {
                let entry = history.boundaries.iter().find(|c| *c.boundary.snapshot() == id);
                (replayed.contains(&id), entry.map(|c| c.boundary.entry().get()))
            });
            let past = match entry {
                _ if named.contains(slot) => false,
                Some((true, _)) => false,
                // No entry made it usable, so no newer one has to replace it.
                Some((false, None)) => {
                    !may_be_activated(history, announcement, self.device, journaled)
                }
                Some((false, Some(entry))) => {
                    entry <= floor.map_or(0, |(_, covers)| *covers)
                        && self.replaced(history, first, *slot, announcement).await?
                }
                None => {
                    floor.is_some_and(|(named, _)| slot < named)
                        && self.replaced(history, first, *slot, announcement).await?
                }
            };
            if !past {
                loadable.insert(*slot);
            }
        }
        Ok(loadable)
    }

    /// Whether a newer usable announcement of the audience, past grace, covers
    /// as much as `announcement`, the one at `slot`.
    async fn replaced(
        &self,
        history: &History,
        first: Slot,
        slot: Slot,
        announcement: &SnapshotAnnouncement,
    ) -> Result<bool, SyncError> {
        let newer = history
            .announcements
            .range((std::ops::Bound::Excluded(slot), std::ops::Bound::Unbounded))
            .rev()
            .filter(|(_, newer)| {
                newer.audience == announcement.audience
                    && newer.covers >= announcement.covers
                    && history.usable(newer)
            });
        Ok(self.newest_mature_snapshot(first, newer).await?.is_some())
    }

    /// The snapshot files that stay in storage: those of each announcement that
    /// a load can still start from, and those of this device's open operations.
    pub(crate) async fn stored_snapshot_files(
        &self,
        session: &Session,
        journaled: &JournaledWork,
    ) -> Result<BTreeSet<SnapshotFileId>, SyncError> {
        let loadable = self.loadable_announcements(session, journaled).await?;
        let mut files = journaled.open.clone();
        files.extend(loadable.iter().flat_map(|slot| session.history().announcements[slot].ids()));
        Ok(files)
    }

    /// For each audience whose rows here are its shared state, the last slot
    /// whose entry raised or reset it, zero for none. This device reads such an
    /// audience, has no raise of its own of it to land, and doesn't wait for
    /// a reload or a rebuild of it.
    pub(crate) async fn shared_audiences(
        &self,
        history: &History,
        member: coven_foundation::id_source::MemberId,
    ) -> Result<BTreeMap<Audience, u64>, SyncError> {
        let waiting = self.database.reloading_audiences().await?;
        let captured = self.database.raise_captures().await?;
        Ok(history
            .state
            .readable_audiences(&member)
            .into_iter()
            .filter(|audience| {
                !waiting.contains(audience)
                    && !captured.iter().any(|capture| capture.audience == *audience)
            })
            .map(|audience| {
                let last = history.last_boundary(&audience, u64::MAX);
                let entry = last.map_or(0, |boundary| boundary.entry().get());
                (audience, entry)
            })
            .collect())
    }
}

/// Whether the snapshot that `announcement` names can't name an uploaded file
/// that this device's rows named last before slot `since`
/// (`SnapshotAppFiles.covered_drops`). `shared` is
/// [`Retention::shared_audiences`].
pub(crate) fn lacks_dropped(
    announcement: &SnapshotAnnouncement,
    since: Slot,
    shared: &BTreeMap<Audience, u64>,
) -> bool {
    announcement.purpose() == Purpose::Ordinary
        && announcement.covers >= since.get()
        && shared.get(&announcement.audience).is_some_and(|entry| announcement.covers >= *entry)
}
