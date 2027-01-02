//! What a read of a file settles and records. A read of a stored file records
//! nothing: its failure goes to its caller, whose next read tries again
//! (§17.7). A read of a file that this device uploads settles or records its
//! source's failure (§17.9).

use super::file_failure::{upload_subject, FileFailure};
use super::file_status::Uploading;
use super::FilesMode;
use crate::{files::FilesInner, FileReadError};
use coven_database::{DbError, FileRef};
use coven_foundation::id_source::FileId;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject};

impl<M: FilesMode> FilesInner<M> {
    /// A read-ahead fetches for a read in order, and no caller receives its
    /// failure: the reader's next read fetches that range itself and meets
    /// it, so the failure is only logged. A bug in it reaches only the store's
    /// bug sink.
    pub(super) fn read_ahead_failed(&self, file: &FileRef, error: &FileReadError) {
        if !coven_foundation::task::report_carried(self.database.bugs().as_ref(), error) {
            tracing::debug!(file = %file.id(), "a read-ahead failed: {error}");
        }
    }

    /// Local reads of a file this device uploads can settle only a local
    /// source failure: of coven's copy, on the upload's bytes, or of the
    /// user's original, on its move, not an upload's provider condition. A
    /// read that finds the original changed fails the move (§17.3). An
    /// already-open local stream remains usable after its store closes,
    /// when no pending transaction can run. Only the writer, which keeps
    /// file records, knows a file's upload.
    pub(super) async fn complete_local_read<T>(
        &self,
        file: FileId,
        uploading: &Uploading,
        result: Result<T, FileReadError>,
    ) -> Result<T, FileReadError> {
        let Some(records) = self.database.records() else {
            return result;
        };
        if self.closed.load(std::sync::atomic::Ordering::Acquire)
            || result.as_ref().is_err_and(unrecorded)
        {
            return result;
        }
        let recorded = match &result {
            Ok(_) => self.settle_source(uploading).await,
            Err(error) => {
                let record = self.source_record(
                    &uploading.location,
                    uploading.of,
                    FileFailure::ReturnedRead(error),
                );
                if record.retry() == coven_sync_base::Retry::AppAction
                    && matches!(record.reason, PendingReason::Original { .. })
                {
                    records.fail_move(uploading.upload, record).await.map_err(Into::into)
                } else {
                    let waits = self.waits.clone();
                    match records
                        .fail_local_read(file, record, move |previous| {
                            waits.next(previous.as_ref())
                        })
                        .await
                    {
                        Ok(Some((subject, wait))) => {
                            self.waits.arm(subject, &wait);
                            Ok(())
                        }
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    }
                }
            }
        };
        combine(result, recorded)
    }

    /// A read or upload of this upload's source succeeded: the source
    /// failure recorded about its copy, on its bytes, and about its
    /// original going missing, on its move, both end.
    pub(super) async fn settle_source(
        &self,
        uploading: &Uploading,
    ) -> Result<(), coven_sync_base::SyncError> {
        self.settled_source(uploading.upload, &uploading.location, uploading.of).await
    }

    /// `settle_source` for the upload `upload`, whose bytes go to
    /// `location`, of move `of`.
    pub(super) async fn settled_source(
        &self,
        upload: i64,
        location: &coven_database::FileLocation,
        of: coven_database::MoveId,
    ) -> Result<(), coven_sync_base::SyncError> {
        let Some(records) = self.database.records() else {
            return Ok(());
        };
        let subject = upload_subject(location);
        let object = (location.uploader(), location.object());
        let retry = records
            .clear_upload_pending::<PendingRecord>(object, subject.clone(), |record| {
                source_failure(&record.reason)
            })
            .await?;
        self.waits.failure_cleared(&subject, source_failure);
        if let Some(retry) = retry {
            self.waits.forget(retry);
        }
        let moving = PendingSubject::Move { id: of };
        if let Some(path) = records
            .clear_original::<PendingRecord>(upload, moving.clone(), |record, path| {
                original_missing(&record.reason, path)
            })
            .await?
        {
            self.waits.forget(coven_database::RetrySubject::Upload(upload));
            self.waits.failure_cleared(&moving, move |reason| original_missing(reason, &path));
        }
        Ok(())
    }
}

/// Whether `reason` says the original at `path` is missing.
fn original_missing(reason: &PendingReason, path: &std::path::Path) -> bool {
    matches!(
        reason,
        PendingReason::Original {
            path: missing,
            failure: coven_sync_base::FileSourceFailure::Missing,
        } if missing == path
    )
}

/// A failure of the staged original's source, which only reading it
/// again settles.
fn source_failure(reason: &PendingReason) -> bool {
    matches!(reason, PendingReason::FileUnavailable(coven_sync_base::FileMissingReason::Source(_)))
}

/// Invalid arguments, a closed store and a file whose record went are no
/// failure of the upload's source.
fn unrecorded(error: &FileReadError) -> bool {
    matches!(
        error,
        FileReadError::RangeOutOfBounds { .. }
            | FileReadError::DeviceOnly { .. }
            | FileReadError::Database(DbError::StoreClosed | DbError::FileAbsent { .. })
    )
}

fn combine<T>(
    result: Result<T, FileReadError>,
    recorded: Result<(), coven_sync_base::SyncError>,
) -> Result<T, FileReadError> {
    match (result, recorded) {
        (result, Ok(())) => result,
        (Ok(_), Err(error)) => Err(error.into()),
        (Err(operation), Err(cleanup)) => Err(coven_sync_base::SyncError::cleanup(
            coven_sync_base::SyncError::Failed {
                failure: coven_sync_base::LocalFailure::Operation,
                source: std::sync::Arc::new(operation),
            },
            cleanup,
        )
        .into()),
    }
}
