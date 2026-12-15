//! Fixed snapshot bytes and each provider-confirmed upload session share a journal.

use crate::sequence_sync::OperationState;
use crate::sequence_sync::{
    sequence_operations::{OperationProgress, OperationStep, Request, SequenceOperation},
    snapshot_capture::{Capture, SnapshotArtifact},
    Operations,
};
use coven_database::OperationRecord;
use coven_foundation::files::StoreDirAccess;
use coven_storage::UploadSession;
use coven_sync_base::SyncError;
use coven_sync_files::recorded_upload::{self, UploadSource, Uploaded};

struct SnapshotUploadSource<'a> {
    sync: &'a Operations,
    record: OperationRecord,
    request: Request,
    artifact: SnapshotArtifact,
    reader: coven_foundation::files::FileReader,
    _lock: coven_foundation::files::StoreReadLock,
}
impl UploadSource for SnapshotUploadSource<'_> {
    type Error = SyncError;
    async fn read(&mut self, offset: u64, length: usize) -> Result<Vec<u8>, SyncError> {
        Ok(self.reader.read_at(offset, length)?)
    }
    async fn save(&mut self, session: UploadSession) -> Result<(), SyncError> {
        self.artifact.session = Some(session);
        let work = SequenceOperation {
            request: self.request.clone(),
            progress: OperationProgress::Running(OperationStep::Uploading(self.artifact.clone())),
        };
        let update = work.update(&self.record)?;
        let next = update.last_step;
        self.sync.history.database.advance_operation(update).await?;
        self.record.last_step = next;
        Ok(())
    }
    fn keep_going(&self) -> bool {
        true
    }
}
impl Operations {
    pub(crate) async fn upload_snapshot(
        &self,
        record: OperationRecord,
        request: Request,
        artifact: SnapshotArtifact,
    ) -> Result<(), SyncError> {
        let path =
            coven_sync_objects::snapshot_object::path(self.history.store(), &artifact.capture.id)?;
        let lock = self.history.directory.lock_read_only()?;
        let reader = self.artifact_file(&artifact.capture.name)?.open_reader()?;
        let mut source =
            SnapshotUploadSource { sync: self, record, request, artifact, reader, _lock: lock };
        let total = source.artifact.size;
        let recorded = source.artifact.session.clone();
        let publication = match recorded_upload::create(
            self.history.storage.as_ref(),
            &path,
            total,
            recorded,
            &mut source,
        )
        .await?
        {
            Uploaded::Stored(object) => object,
            Uploaded::Occupied(expected) => {
                if !coven_sync_base::identity::occupant_is(
                    self.history.storage.as_ref(),
                    &path,
                    expected,
                )
                .await?
                {
                    return self.recapture_under_next_number(source).await;
                }
                None
            }
            Uploaded::Paused => unreachable!("an operation owns its active request"),
        };
        let object = match publication {
            Some(object) => object,
            None => self.immutable_metadata(&path).await?,
        };
        coven_sync_base::object_input::ObjectInput::observe(&self.history.database, &object)
            .await?;
        self.history
            .database
            .advance_operation(
                SequenceOperation {
                    request: source.request,
                    progress: OperationProgress::Running(OperationStep::Announcing(
                        source.artifact,
                    )),
                }
                .update(&source.record)?,
            )
            .await?;
        Ok(())
    }

    /// Another copy of this device's id left different bytes at the path of
    /// this snapshot. The body is sealed for its path, so the number is
    /// burned: the capture is journaled again under the next number, and the
    /// other copy's bytes stay where they are (§19.3).
    async fn recapture_under_next_number(
        &self,
        source: SnapshotUploadSource<'_>,
    ) -> Result<(), SyncError> {
        let SnapshotUploadSource { record, request, artifact, reader, _lock, .. } = source;
        drop(reader);
        drop(_lock);
        self.remove_artifact(&artifact.capture.name).await?;
        let number = self.history.database.reserve_snapshot_number().await?.get();
        let capture = Capture {
            id: coven_format::admin::SnapshotId { number, ..artifact.capture.id },
            name: format!("snapshot-{number}.sealed"),
            ..artifact.capture
        };
        self.history
            .database
            .advance_operation(
                SequenceOperation {
                    request,
                    progress: OperationProgress::Running(OperationStep::Capturing(capture)),
                }
                .update(&record)?,
            )
            .await?;
        Ok(())
    }
}
