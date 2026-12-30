//! Listing snapshot folders for files that no load can read: this
//! device's own, once it forgets an announcement of its own (§16.8), and
//! those of a device gone for good, with the uploads it never finished and
//! the floor bodies the floor does not name (§16.6, §17.10). A gone device
//! never returns to clear them itself, and the devices that delete its files
//! delete these too.

use crate::retention_facet::kept_snapshots::JournaledWork;
use crate::Retention;
use coven_foundation::id_source::DeviceId;
use coven_storage::{ObjectPrefix, StorageFailure};
use coven_sync_base::SyncError;
use coven_sync_history::Session;

impl Retention {
    /// End the uploads `device` left, with every session at a slot this
    /// device has applied, whoever began it, then delete each snapshot file
    /// in its folders that no load can read, and each floor body the
    /// floor does not name. Uploads go first: a session ended here can't
    /// store a file after the listing. A failure leaves the caller to clear
    /// again from the start.
    pub(super) async fn clear_gone_storage(
        &self,
        session: &Session,
        device: DeviceId,
    ) -> Result<(), SyncError> {
        self.state.check()?;
        self.storage.end_device_uploads(self.history.store(), device).await?;
        self.storage.end_settled_claims(self.history.store(), session.through()).await?;
        self.list_snapshots(session, device).await?;
        self.list_gone_floor_bodies(session, device).await
    }

    /// List `device`'s floor bodies and delete every one the floor does not
    /// name. The body it does name is deleted once a newer floor replaces it
    /// (`RetentionWork::LiveBody`).
    async fn list_gone_floor_bodies(
        &self,
        session: &Session,
        device: DeviceId,
    ) -> Result<(), SyncError> {
        let named = session.floor().map(|floor| floor.body());
        for object in
            self.storage.list(&ObjectPrefix::device_floors(self.history.store(), device)).await?
        {
            let (writer, number) = object
                .path
                .floor_body_id()
                .filter(|(writer, _)| *writer == device)
                .ok_or_else(|| {
                    StorageFailure::Protocol.with_source("floor body listing names another folder")
                })?;
            if named == Some((writer, number.into())) {
                continue;
            }
            self.state.check()?;
            self.storage.delete(&object.path).await?;
        }
        Ok(())
    }

    /// List `device`'s folder of each audience's snapshots and delete each
    /// file there that no load can read and no open operation owns
    /// ([`Retention::stored_snapshot_files`]). A file uploaded and not yet
    /// announced is its operation's (§16.8), and a device gone for good
    /// announces none any more. A failure leaves the operation to list again
    /// from the start.
    pub(super) async fn list_snapshots(
        &self,
        session: &Session,
        device: DeviceId,
    ) -> Result<(), SyncError> {
        let journaled = JournaledWork::read(&self.database.operations().await?)?;
        let stored = self.stored_snapshot_files(session, &journaled).await?;
        for audience in session.history().introduced_audiences() {
            let folder =
                ObjectPrefix::device_snapshots(self.history.store(), audience.clone(), device);
            for object in self.storage.list(&folder).await? {
                let id = object
                    .path
                    .snapshot_file_id()
                    .filter(|id| id.audience == audience && id.device == device)
                    .ok_or_else(|| {
                        StorageFailure::Protocol
                            .with_source("snapshot listing names another folder")
                    })?;
                if stored.contains(&id) {
                    continue;
                }
                self.state.check()?;
                self.storage.delete(&object.path).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sequence_gone_storage_tests.rs"]
mod tests;
