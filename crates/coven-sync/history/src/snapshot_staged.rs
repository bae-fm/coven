//! Telling damage to a snapshot's staged records on this device from the
//! snapshot's own (§19.1).

use crate::SequenceHistory;
use coven_crypto::StoreKeyring;
use coven_database::{DbError, SnapshotError, SnapshotStaging, StagedDigest};
use coven_format::sequence::{SnapshotAnnouncement, SnapshotFile};
use coven_sync_base::{write_object::database_failure, SyncError};
use coven_sync_objects::snapshot_object;

impl SequenceHistory {
    /// Judge `error`, a failed load over stagings: a failure
    /// in one file of a stored snapshot, one that `stored` names, is judged at
    /// that file's object as `judge_staged` does,
    /// and any other failure is returned. A failed removal of the stagings
    /// the failure ends is this device's and says nothing about the
    /// snapshot's bytes, so it is reported beside that verdict, never in its
    /// place (§19.1).
    pub(crate) async fn judge_staged_body(
        &self,
        error: DbError,
        stored: &[SnapshotAnnouncement],
        ring: &StoreKeyring,
    ) -> SyncError {
        let (error, cleanup) = match error {
            DbError::StagingCleanup { operation, cleanup } => (*operation, Some(*cleanup)),
            error => (error, None),
        };
        let judged = match error {
            DbError::Snapshot(SnapshotError::Body { snapshot, error, staged }) => {
                let named = stored.iter().find_map(|announcement| {
                    let mut files = announcement.files().iter();
                    let file = files.find(|file| announcement.id(file) == snapshot)?;
                    Some((announcement, file))
                });
                match named {
                    Some((announcement, file)) => {
                        match snapshot_object::path(self.store(), &snapshot) {
                            Ok(path) => {
                                let failed = database_failure(&path, *error);
                                self.judge_staged(failed, staged, announcement, file, ring).await
                            }
                            Err(error) => error,
                        }
                    }
                    None => {
                        DbError::Snapshot(SnapshotError::Body { snapshot, error, staged }).into()
                    }
                }
            }
            error => error.into(),
        };
        match cleanup {
            None => judged,
            Some(cleanup) => SyncError::cleanup(judged, cleanup.into()),
        }
    }

    /// Judge `failed`, a failure of the snapshot's file `file` met by
    /// a check of its records as one staging held them, `staged`. Staging is
    /// a function of the file's bytes, so a refusal stands only when a
    /// second staging, from another read of the file, holds the same
    /// records: different records mean this device's disk changed the first,
    /// and the failure is the local database's (§19.1). A failure that
    /// carries no digest had no staging to read back: a bug.
    pub(crate) async fn judge_staged(
        &self,
        failed: SyncError,
        staged: Option<StagedDigest>,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        ring: &StoreKeyring,
    ) -> SyncError {
        if !matches!(failed, SyncError::Damaged(_)) {
            return failed;
        }
        let Some(staged) = staged else {
            return DbError::Invariant { what: "a staged body's failure carries its digest" }
                .into();
        };
        match self.stage_again(announcement, file, ring).await {
            Ok(again) if again == staged => failed,
            Ok(_) => {
                tracing::warn!(
                    error = %failed,
                    "a snapshot's staged records changed on this device"
                );
                DbError::DamagedDatabase.into()
            }
            Err(error) => error,
        }
    }

    /// End `staging`, which failed with `failed` before a load
    /// took it: a refusal reads back its digest first, its records are
    /// removed (§16.2), and the refusal is judged as `judge_staged` does.
    pub(crate) async fn end_staged(
        &self,
        failed: SyncError,
        staging: SnapshotStaging,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        ring: &StoreKeyring,
    ) -> SyncError {
        let staged = match failed {
            SyncError::Damaged(_) => Some(staging.digest().await),
            _ => None,
        };
        let discarded = staging.discard().await;
        let judged = match staged {
            None => failed,
            Some(Ok(staged)) => {
                self.judge_staged(failed, Some(staged), announcement, file, ring).await
            }
            Some(Err(error)) => {
                tracing::warn!(
                    error = %failed,
                    "a snapshot's staged records couldn't be read back"
                );
                error.into()
            }
        };
        match discarded {
            Ok(()) => judged,
            Err(cleanup) => SyncError::cleanup(judged, cleanup.into()),
        }
    }

    /// Read the snapshot's file `file` again into a new staging, and
    /// digest what it holds where staging ended: the stream's end, or a
    /// refusal, as the first staging's did.
    async fn stage_again(
        &self,
        announcement: &SnapshotAnnouncement,
        file: &SnapshotFile,
        ring: &StoreKeyring,
    ) -> Result<StagedDigest, SyncError> {
        let object = self.snapshot_prefix(announcement, file).await?;
        let path = object.path().clone();
        // Its digest alone is read, so it is the one staging of a load that
        // never runs.
        let load = self.database.begin_load().await?;
        let mut staging =
            load.stage_snapshot(announcement.id(file), object.prefix().clone()).await?;
        let staged = async {
            object
                .read_body(
                    self.storage.as_ref(),
                    ring,
                    announcement,
                    file,
                    Some(&mut staging),
                    None,
                )
                .await?;
            staging.finish().await.map_err(|error| database_failure(&path, error))
        }
        .await;
        let digest = match staged {
            Ok(()) | Err(SyncError::Damaged(_)) => staging.digest().await.map_err(SyncError::from),
            Err(error) => Err(error),
        };
        let discarded = staging.discard().await.map_err(SyncError::from);
        let digest = SyncError::after_cleanup(digest, discarded);
        SyncError::after_cleanup(digest, object.release().await)
    }
}
