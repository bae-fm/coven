//! Reading one announced snapshot: each of its files streamed once, before it
//! authenticates, and staged for the one load that installs them (§16.2).

use super::Advanced;
use crate::SequenceHistory;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{LoadStep, SnapshotInput, SnapshotSource, SnapshotStaging};
use coven_format::{
    sequence::{SnapshotAnnouncement, SnapshotFile},
    snapshot::LastClaim,
    snapshot_rows::KeptSlot,
};
use coven_foundation::progress::ProgressReport;
use coven_merge::Slot;
use coven_storage::ObjectPath;
use coven_sync_base::{
    write_object::{database_failure, wrong_identity},
    SyncError,
};
use coven_sync_objects::{
    floor_object::FloorObject,
    history::History,
    snapshot_object::{self, BodyFailure, BodyProgress, SnapshotBody, SnapshotObject},
};
use std::collections::{btree_map::Entry, BTreeMap};

/// What one file of a snapshot has, as its one stream gave it.
pub struct ReadFile {
    /// What the announcement says of it.
    pub file: SnapshotFile,
    /// The object's path, where a failure of its body is judged.
    pub path: ObjectPath,
    body: SnapshotBody,
}

impl ReadFile {
    /// Its original slots, by slot number.
    pub fn kept(&self) -> &[KeptSlot] {
        &self.body.kept
    }
}

/// What the files of a snapshot have together, tentative until they
/// authenticate.
pub struct SnapshotContents {
    announcement: SnapshotAnnouncement,
    files: Vec<ReadFile>,
    kept: Vec<KeptSlot>,
}

impl SnapshotContents {
    /// The contents that `files` are, in the announcement's order. Two files
    /// that have one slot have the same original of it and the same answer:
    /// one that differs from a file before it is damaged.
    fn join(announcement: SnapshotAnnouncement, files: Vec<ReadFile>) -> Result<Self, SyncError> {
        let mut joined: BTreeMap<Slot, &KeptSlot> = BTreeMap::new();
        for file in &files {
            for kept in file.kept() {
                match joined.entry(kept.original().slot) {
                    Entry::Vacant(entry) => {
                        entry.insert(kept);
                    }
                    Entry::Occupied(entry) if *entry.get() == kept => (),
                    Entry::Occupied(_) => return Err(wrong_identity(&file.path)),
                }
            }
        }
        let kept = joined.into_values().cloned().collect();
        Ok(Self { announcement, files, kept })
    }

    /// The announcement that names this snapshot.
    pub fn announcement(&self) -> &SnapshotAnnouncement {
        &self.announcement
    }
    /// Its files, in the announcement's order.
    pub fn files(&self) -> &[ReadFile] {
        &self.files
    }
    /// The original slots of its files together, by slot number.
    pub fn kept(&self) -> &[KeptSlot] {
        &self.kept
    }
    /// The last claim of each device. Each file has them all, so they are
    /// those of the file that reaches furthest.
    pub fn claims(&self) -> &[LastClaim] {
        &self.files.last().expect("an announcement names a file").body.claims
    }
    /// How many merge rows its files have.
    pub(crate) fn merge_rows(&self) -> u64 {
        self.files.iter().map(|file| file.body.header.merge_rows()).sum()
    }
}

/// A snapshot whose files streamed once, before they authenticate.
pub struct ReadSnapshot {
    contents: SnapshotContents,
    /// The object of each file, in the announcement's order.
    objects: Vec<SnapshotObject>,
}

impl ReadSnapshot {
    /// The announcement that names this snapshot.
    pub fn announcement(&self) -> &SnapshotAnnouncement {
        self.contents.announcement()
    }
    /// What its files have.
    pub fn contents(&self) -> &SnapshotContents {
        &self.contents
    }
    /// Check the signatures of each file's body and prefix by the writer that
    /// `history` gives.
    pub fn authenticate(&self, history: &History) -> Result<(), SyncError> {
        let announcement = &self.contents.announcement;
        self.objects.iter().zip(&self.contents.files).try_for_each(|(object, read)| {
            object.authenticate(history, announcement, &read.file, &read.body.digest)
        })
    }
}

/// A selected snapshot read once, with its files' records staged for the one
/// load that installs them after they authenticate (§16.2). It holds the
/// stagings until that load takes them, or until the reload ends without loading
/// and discards them.
pub struct SelectedSnapshot {
    read: ReadSnapshot,
    stagings: Vec<SnapshotStaging>,
}

impl SelectedSnapshot {
    pub(crate) fn announcement(&self) -> &SnapshotAnnouncement {
        self.read.announcement()
    }
    pub(crate) fn contents(&self) -> &SnapshotContents {
        self.read.contents()
    }
    pub(crate) fn authenticate(&self, history: &History) -> Result<(), SyncError> {
        self.read.authenticate(history)
    }
    /// What the load reads: each file's identity and its staging.
    pub(crate) fn into_source(self) -> SnapshotSource<SnapshotStaging> {
        let announcement = self.read.contents.announcement;
        SnapshotSource::Stored {
            files: announcement
                .ids()
                .zip(self.stagings)
                .map(|(id, input)| SnapshotInput { id, input })
                .collect(),
            audience: announcement.audience,
        }
    }
    /// Remove its staged records.
    pub(crate) async fn discard(self) -> Result<(), SyncError> {
        discard(self.stagings, Ok(())).await
    }
}

/// End a read that `stagings` were made for with `result`: remove the staged
/// records of each.
async fn discard<T>(
    stagings: Vec<SnapshotStaging>,
    result: Result<T, SyncError>,
) -> Result<T, SyncError> {
    let mut result = result;
    for staging in stagings {
        result = SyncError::after_cleanup(result, staging.discard().await.map_err(SyncError::from));
    }
    result
}

impl SequenceHistory {
    /// Stream each of the snapshot's files once, staging nothing: for a caller
    /// that installs none of its rows.
    pub async fn read_snapshot(
        &self,
        announcement: SnapshotAnnouncement,
        ring: &StoreKeyring,
    ) -> Result<ReadSnapshot, SyncError> {
        let (mut files, mut objects) = (Vec::new(), Vec::new());
        for file in announcement.files() {
            let object = self.snapshot_prefix(&announcement, file).await?;
            let read = self.read_file(&announcement, file, &object, ring, None, None).await;
            files.push(read.map_err(|failure| failure.error)?);
            objects.push(object);
        }
        Ok(ReadSnapshot { contents: SnapshotContents::join(announcement, files)?, objects })
    }

    /// Stream one file's body once, staging its plaintext into `staging` if
    /// given, and counting its bytes in `progress`. Only the prefix it read is
    /// kept, released for eviction.
    async fn read_file(
        &self,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        object: &SnapshotObject,
        ring: &StoreKeyring,
        staging: Option<&mut SnapshotStaging>,
        progress: Option<&mut BodyProgress<'_>>,
    ) -> Result<ReadFile, BodyFailure> {
        let started = self.clock.elapsed();
        let body = object
            .read_body_confirmed(self.storage.as_ref(), ring, announcement, file, staging, progress)
            .await;
        let body = match (body, object.release().await) {
            (Ok(body), Ok(())) => body,
            (Ok(_), Err(cleanup)) => return Err(cleanup.into()),
            (Err(failure), Ok(())) => return Err(failure),
            (Err(failure), Err(cleanup)) => {
                return Err(BodyFailure {
                    error: SyncError::cleanup(failure.error, cleanup),
                    confirmed: failure.confirmed,
                })
            }
        };
        tracing::info!(
            audience = ?announcement.audience,
            after = file.after,
            through = file.through,
            bytes = file.size,
            time = ?(self.clock.elapsed() - started),
            "streamed a snapshot's file"
        );
        Ok(ReadFile { file: file.clone(), path: object.path().clone(), body })
    }

    /// Read a selected snapshot's files once each and stage their records for
    /// loading, reporting them to `progress` as one Streaming step for its
    /// audience. A failed read removes what it staged before reporting (§16.2),
    /// and a refusal stands only once a second staging agrees (§19.1).
    pub async fn select(
        &self,
        announcement: SnapshotAnnouncement,
        ring: &StoreKeyring,
        progress: Option<&mut ProgressReport<LoadStep>>,
    ) -> Result<SelectedSnapshot, SyncError> {
        self.select_into(announcement, ring, progress, None).await
    }

    /// [`Self::select`], staging into the rebuild's store `rebuild` when
    /// given, which loads it, and into this one's otherwise. A file that
    /// storage doesn't have is named by the failure.
    pub(crate) async fn select_into(
        &self,
        announcement: SnapshotAnnouncement,
        ring: &StoreKeyring,
        mut progress: Option<&mut ProgressReport<LoadStep>>,
        rebuild: Option<&coven_database::RebuildDatabase>,
    ) -> Result<SelectedSnapshot, SyncError> {
        if let Some(progress) = progress.as_deref_mut() {
            let total = announcement.files().iter().map(|file| file.size).sum();
            progress.begin(LoadStep::Streaming(announcement.audience.clone()), total);
        }
        let (mut files, mut objects, mut stagings) = (Vec::new(), Vec::new(), Vec::new());
        let mut before = 0;
        for file in announcement.files() {
            let mut arrived = |bytes| {
                if let Some(progress) = progress.as_deref_mut() {
                    progress.done(before + bytes);
                }
            };
            let staged = match snapshot_object::path(self.store(), &announcement.id(file)) {
                Ok(path) => self
                    .stage_file(&announcement, file, ring, &mut arrived, rebuild)
                    .await
                    .map_err(|error| error.absent_at(&path)),
                Err(error) => Err(error),
            };
            match staged {
                Ok((read, object, staging)) => {
                    files.push(read);
                    objects.push(object);
                    stagings.push(staging);
                }
                Err(error) => return discard(stagings, Err(error)).await,
            }
            before += file.size;
        }
        match SnapshotContents::join(announcement, files) {
            Ok(contents) => {
                Ok(SelectedSnapshot { read: ReadSnapshot { contents, objects }, stagings })
            }
            Err(error) => discard(stagings, Err(error)).await,
        }
    }

    async fn stage_file(
        &self,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        ring: &StoreKeyring,
        progress: &mut BodyProgress<'_>,
        rebuild: Option<&coven_database::RebuildDatabase>,
    ) -> Result<(ReadFile, SnapshotObject, SnapshotStaging), SyncError> {
        let object = self.snapshot_prefix(announcement, file).await?;
        let path = object.path().clone();
        let (id, prefix) = (announcement.id(file), object.prefix().clone());
        let mut staging = match rebuild {
            Some(rebuild) => rebuild.stage_snapshot(id, prefix).await?,
            None => self.database.stage_snapshot(id, prefix).await?,
        };
        let read = self
            .read_file(announcement, file, &object, ring, Some(&mut staging), Some(progress))
            .await;
        let failed = match read {
            Ok(read) => match staging.finish().await {
                Ok(()) => return Ok((read, object, staging)),
                Err(error) => database_failure(&path, error),
            },
            // A refusal the stored object's second read confirmed judged no
            // staged record, so a second staging has nothing to add (§19.1).
            Err(failure) if failure.confirmed => {
                return discard(vec![staging], Err(failure.error)).await
            }
            Err(failure) => failure.error,
        };
        Err(self.end_staged(failed, staging, announcement, file, ring).await)
    }

    /// Bootstrap the floor's history from its store snapshot, read once,
    /// then authenticate the snapshot and the floor against it.
    pub async fn history_from(
        &self,
        floor: &FloorObject,
        snapshot: &ReadSnapshot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<History, SyncError> {
        let restoring = self.clock.elapsed();
        let applied = self.applied_slots().await?;
        let contents = snapshot.contents();
        let covers = contents.announcement().covers;
        // The floor names a snapshot of another history.
        if applied.differs(contents).is_some() {
            return Err(wrong_identity(&floor.object().path));
        }
        let mut history = History::restore(contents.kept(), self.store(), ring, member)?;
        let authenticating = self.clock.elapsed();
        snapshot.authenticate(&history)?;
        tracing::info!(
            originals = contents.kept().len(),
            restoring = ?(authenticating - restoring),
            authenticating = ?(self.clock.elapsed() - authenticating),
            "read the history in the floor's store snapshot"
        );
        let read = self
            .advance_history(
                &mut history,
                Some((&applied, floor)),
                covers,
                floor.header.at,
                ring,
                member,
            )
            .await?;
        if let Advanced::Missing(slot) = read {
            let refused = self.damaged_slot(slot);
            return Err(self.unless_deleted(floor, slot, refused, ring, member).await);
        }
        self.authenticate_floor(floor, &history, ring, member).await?;
        Ok(history)
    }

    /// [`Self::history_from`] for a selected snapshot, whose read it holds.
    pub async fn history_from_selected(
        &self,
        floor: &FloorObject,
        selected: &SelectedSnapshot,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<History, SyncError> {
        self.history_from(floor, &selected.read, ring, member).await
    }
}

#[cfg(test)]
#[path = "sequence_reload_snapshot_tests.rs"]
mod tests;
