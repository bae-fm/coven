//! A floor's body and pointer bytes survive every interrupted part.
use super::*;
use coven_foundation::files::StoreDirAccess;
use coven_storage::UploadSession;
use coven_sync_files::recorded_upload::{self, UploadSource, Uploaded};
use coven_sync_objects::floor_object::FloorObject;

struct FloorUploadSource<'a> {
    sync: &'a Retention,
    record: &'a mut OperationRecord,
    artifact: &'a mut FloorArtifact,
    reader: coven_foundation::files::FileReader,
    _lock: coven_foundation::files::StoreReadLock,
}
impl UploadSource for FloorUploadSource<'_> {
    type Error = SyncError;
    async fn read(&mut self, offset: u64, length: usize) -> Result<Vec<u8>, SyncError> {
        Ok(self.reader.read_at(offset, length)?)
    }
    async fn save(&mut self, session: UploadSession) -> Result<(), SyncError> {
        self.artifact.session = Some(session);
        let update = RetentionWork::Floor(self.artifact.clone()).update(self.record)?;
        let next = update.last_step;
        self.sync.history.database.advance_operation(update).await?;
        self.record.last_step = next;
        Ok(())
    }
    fn keep_going(&self) -> bool {
        true
    }
}
/// How a floor body's upload ended.
pub(super) enum FloorUpload {
    /// The body is stored and the pointer names it.
    Published,
    /// Other bytes occupy the body's path, left by another copy of this
    /// device's id. The body is sealed for that path, so the number is burned
    /// and the floor is captured again under the next one (§19.3).
    Burned,
}

impl Retention {
    /// Upload the body at the device's own numbered name, then replace the
    /// pointer once, conditional on the pointer observed (§16.6). A body that
    /// is already stored with these bytes, after a lost reply, counts as
    /// uploaded.
    pub(super) async fn upload_floor(
        &self,
        record: &mut OperationRecord,
        artifact: &mut FloorArtifact,
    ) -> Result<FloorUpload, SyncError> {
        let body = artifact.capture.body_path(self.history.store(), self.history.device);
        let lock = self.history.directory.lock_read_only()?;
        let reader = self.operations.artifact_file(&artifact.capture.name)?.open_reader()?;
        let total = artifact.size;
        let recorded = artifact.session.clone();
        let mut source = FloorUploadSource { sync: self, record, artifact, reader, _lock: lock };
        match recorded_upload::upload(
            self.history.storage.as_ref(),
            &body,
            total,
            recorded,
            &mut source,
        )
        .await?
        {
            Uploaded::Stored(_) => (),
            Uploaded::Paused => unreachable!("retention owns its active request"),
            Uploaded::Occupied(expected) => {
                // This device's own earlier attempt stored this body before a
                // reply was lost; a reader checks its digest against the
                // pointer's. Different bytes are another copy's.
                if !coven_sync_base::identity::occupant_is(
                    self.history.storage.as_ref(),
                    &body,
                    expected,
                )
                .await?
                {
                    return Ok(FloorUpload::Burned);
                }
            }
        }
        let pointer = &artifact.pointer;
        match &artifact.capture.previous {
            Some(previous) => self.history.storage.replace(previous, pointer).await?,
            None => {
                self.history
                    .storage
                    .create(&ObjectPath::floor(self.history.store()), pointer)
                    .await?;
            }
        }
        Ok(FloorUpload::Published)
    }

    /// Drop this write's local bytes and its upload session, and delete its
    /// body unless the floor now names it: a pointer moves forward only, so a
    /// body it doesn't name never becomes the floor again (§16.6).
    pub(super) async fn cleanup_floor(
        &self,
        artifact: &FloorArtifact,
        floor: Option<&FloorObject>,
    ) -> Result<(), SyncError> {
        if let Some(session) = &artifact.session {
            self.history.storage.abort_upload(session).await?;
        }
        let named = floor
            .is_some_and(|floor| floor.body() == (self.history.device, artifact.capture.number));
        if !named {
            self.history
                .storage
                .delete(&artifact.capture.body_path(self.history.store(), self.history.device))
                .await?;
        }
        self.operations.remove_artifact(&artifact.capture.name).await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "floor_upload_tests.rs"]
mod tests;
