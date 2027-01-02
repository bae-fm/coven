//! Finding and ending the uploads another device left (§17.10, Appendix
//! E.10). A copy profile stages every session and temporary in the device's
//! reserved folder; conditional completion puts a session at its destination,
//! whose path names the device only for its files and snapshots.
use super::*;
use crate::left_upload::{Left, LeftUpload};
use coven_foundation::id_source::{DeviceId, StoreId};

impl S3Storage {
    /// `device`'s unfinished multipart uploads in its reserved folder and at
    /// its file and snapshot destinations, then the objects it staged in its
    /// folder. Sessions come first, so ending them stops any from assembling
    /// another temporary before the temporaries go.
    pub(super) async fn left_uploads(
        &self,
        store: StoreId,
        device: DeviceId,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        let folder = self.uploads_folder(store, device);
        let mut left = Vec::new();
        for prefix in [
            folder.clone(),
            ObjectPrefix::device_files(store, device).as_str().to_owned(),
            // Its snapshots sit in one folder per audience, and storage
            // doesn't know the store's circles: the whole snapshots folder is
            // listed, and a session kept when its path names the device.
            ObjectPrefix::snapshots(store).as_str().to_owned(),
        ] {
            for (key, id) in self.unfinished_uploads(&prefix, None).await? {
                let named = key.starts_with(&folder)
                    || ObjectPath::parse(&key).is_ok_and(|path| path.device() == Some(device));
                if named {
                    left.push(LeftUpload(Left::S3Multipart { key, id: SecretText::new(id) }));
                }
            }
        }
        for key in self.keys_under(&folder, self.client.settings().listing).await? {
            left.push(LeftUpload(Left::Staged(key)));
        }
        Ok(left)
    }

    /// The unfinished multipart uploads at slots 1 to `through`. Only
    /// conditional completion puts a claim's session at its slot's path; a
    /// copy profile stages it in its device's folder, so nothing is listed.
    pub(super) async fn settled_claims(
        &self,
        store: StoreId,
        through: u64,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        if self.client.settings().copy_publication.multipart().is_some() {
            return Ok(Vec::new());
        }
        let mut left = Vec::new();
        let slots = ObjectPrefix::slots(store);
        for (key, id) in self.unfinished_uploads(slots.as_str(), None).await? {
            let settled = ObjectPath::parse(&key)
                .ok()
                .and_then(|path| path.slot_number())
                .is_some_and(|slot| slot.get() <= through);
            if settled {
                left.push(LeftUpload(Left::S3Multipart { key, id: SecretText::new(id) }));
            }
        }
        Ok(left)
    }

    /// Abort a left multipart upload, or delete a staged object or a
    /// detection probe. One already completed, aborted or deleted succeeds.
    pub(super) async fn end_left(&self, upload: &LeftUpload) -> Result<(), StorageError> {
        match &upload.0 {
            Left::S3Multipart { key, id } => self.abort_multipart(key, id.as_str(), None).await,
            Left::Staged(key) | Left::Probe(key) => self.delete_key(key).await,
            // Another provider's: not this one's to end.
            Left::OwnComputerSession { .. } | Left::ServiceUpload { .. } => {
                Err(StorageFailure::SessionMismatch.into())
            }
            #[cfg(target_vendor = "apple")]
            Left::CloudKitRoot(_) => Err(StorageFailure::SessionMismatch.into()),
            #[cfg(any(test, feature = "test-utils"))]
            Left::Memory(_) => Err(StorageFailure::SessionMismatch.into()),
        }
    }

    /// Every unfinished multipart upload under `prefix`: its key and upload
    /// id. The requests count
    /// under `publication` when one is given. A page that doesn't say
    /// whether another follows is a protocol failure, never the last.
    pub(super) async fn unfinished_uploads(
        &self,
        prefix: &str,
        publication: Option<&PublicationRequest>,
    ) -> Result<Vec<(String, String)>, StorageError> {
        let mut after = None;
        let mut uploads = Vec::new();
        let mut pages = Pagination::new();
        loop {
            let list = ListMultipartUploads { prefix, after: after.as_ref() };
            let page = self.client.send(&list, publication).await?;
            for (key, _) in &page.uploads {
                crate::object_listing::listed_within(key, prefix)?;
            }
            uploads.extend(page.uploads);
            let Some(next) = page.next else {
                return Ok(uploads);
            };
            pages.check(&format!("{}/{}", next.key, next.id))?;
            after = Some(next);
        }
    }

    /// Every object key under `prefix`, across all pages.
    pub(super) async fn keys_under(
        &self,
        prefix: &str,
        listing: S3Listing,
    ) -> Result<Vec<String>, StorageError> {
        let mut marker = None;
        let mut keys = Vec::new();
        let mut pages = Pagination::new();
        loop {
            let page = self.list_page(listing, prefix, None, marker.as_deref(), None).await?;
            for object in page.contents {
                crate::object_listing::listed_within(&object.key, prefix)?;
                keys.push(object.key);
            }
            let Some(next) = page.next else {
                return Ok(keys);
            };
            pages.check(&next)?;
            marker = Some(next);
        }
    }
}
