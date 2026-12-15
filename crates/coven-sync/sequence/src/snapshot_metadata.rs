//! One observation of a stored object, which supplies its publication time
//! for every later pass (§16.6, §20.5).
use crate::sequence_sync::Operations;
use coven_storage::{ObjectPath, StorageFailure, StoredObject};
use coven_sync_base::{object_input::ObjectInput, SyncError};

impl Operations {
    /// One immutable observation supplies publication age for all later passes.
    pub(crate) async fn immutable_metadata(
        &self,
        path: &ObjectPath,
    ) -> Result<StoredObject, SyncError> {
        Ok(self.observed_metadata(path).await?.ok_or(StorageFailure::NotFound)?)
    }

    /// The object's one immutable observation, or none when storage holds no
    /// object at `path`.
    pub(crate) async fn observed_metadata(
        &self,
        path: &ObjectPath,
    ) -> Result<Option<StoredObject>, SyncError> {
        if let Some(input) = ObjectInput::retained(&self.history.database, path).await? {
            return Ok(Some(input.object().clone()));
        }
        let Some(object) = self.history.storage.status(path).await? else {
            return Ok(None);
        };
        ObjectInput::observe(&self.history.database, &object).await?;
        Ok(Some(object))
    }
}
