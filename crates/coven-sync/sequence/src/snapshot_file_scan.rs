//! Listing the file folder of an uploader gone for good: once when the entry
//! that stopped it applies, and again whenever the app asks (§17.10).
//! Nothing the device writes after that entry counts (§14.1), so every file a
//! listing finds is judged by the reference evidence alone, whenever the
//! listing is taken.
use crate::sequence_sync::Retention;
use coven_foundation::id_source::DeviceId;
use coven_merge::Slot;
use coven_storage::{ObjectPrefix, StorageFailure};
use coven_sync_base::SyncError;
use coven_sync_objects::history::History;
use std::collections::BTreeSet;

pub(crate) struct UploaderScan {
    device: DeviceId,
    stop: Slot,
}

/// Which gone uploaders' folders to list.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Listing {
    /// Each folder not yet listed at the latest counted entry that stopped
    /// its device: what a pass lists, so it lists a folder once per entry.
    AtStop,
    /// Every folder again, for the app's cleanup: a gone device whose key
    /// still works may have uploaded since.
    Every,
}

impl Retention {
    pub(crate) async fn uploader_scans(
        &self,
        history: &History,
        uploaders: &BTreeSet<DeviceId>,
        listing: Listing,
    ) -> Result<Vec<UploaderScan>, SyncError> {
        let mut scans = Vec::new();
        for device in uploaders {
            let Some(stop) = history.latest_stop(*device) else {
                continue;
            };
            if listing == Listing::AtStop
                && self.history.database.file_scan(*device).await? == Some(stop)
            {
                continue;
            }
            scans.push(UploaderScan { device: *device, stop });
        }
        Ok(scans)
    }

    pub(crate) async fn scan_uploaders(&self, scans: Vec<UploaderScan>) -> Result<(), SyncError> {
        for scan in scans {
            let mut objects = BTreeSet::new();
            for listed in self
                .history
                .storage
                .list(&ObjectPrefix::device_files(self.history.store(), scan.device))
                .await?
            {
                match (listed.path.device(), listed.path.object_id()) {
                    (Some(device), Some(object)) if device == scan.device => {
                        objects.insert(object);
                    }
                    _ => {
                        return Err(StorageFailure::Protocol
                            .with_source("file listing names another folder")
                            .into())
                    }
                }
            }
            if !self.history.database.complete_file_scan(scan.device, scan.stop, objects).await? {
                return Err(StorageFailure::CatchUpRequired.into());
            }
        }
        Ok(())
    }
}
