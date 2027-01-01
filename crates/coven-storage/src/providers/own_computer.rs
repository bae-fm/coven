//! The provider of a store that this computer keeps (§20.2, Appendix E.13):
//! each object is a file at its path in the store's own storage folder.
//!
//! `KeptStorage` gives a file its name in one step and answers with no name
//! that a power loss could undo. `KeptObjects` reads what is in a file: an
//! object's record with its bytes, or with the description of the person's
//! original that it makes the bytes from (format.md D10).

mod object;
mod upload;
mod walk;

use crate::left_upload::Left;
use crate::transfer::with_cleanup;
use crate::*;
use coven_crypto::ComputerKey;
use coven_foundation::{
    clock::ClockRef,
    files::{KeptFile, KeptFiles, KeptStorage, KeptStorageError, ObservationError, Publication},
    id_source::{canonical_uuid, DeviceId, IdSourceRef, StoreId},
    task::{blocking_completing, Bug, CarriesBug},
};
use coven_kept_objects::{KeptObject, KeptObjectError, KeptObjects, ObjectRecord, RECORD_LEN};
use object::KeptBody;
use std::io;
use uuid::Uuid;

/// The storage folder of the store that this computer keeps.
pub(crate) struct OwnComputerStorage {
    key: ComputerKey,
    objects: KeptObjects,
    clock: ClockRef,
    ids: IdSourceRef,
}

impl OwnComputerStorage {
    /// Connect to the folder of `objects`, refusing a missing folder.
    pub(crate) async fn connect(
        key: ComputerKey,
        objects: KeptObjects,
        clock: ClockRef,
        ids: IdSourceRef,
    ) -> Result<Self, StorageError> {
        let connected = Self { key, objects, clock, ids };
        connected
            .run("open the store's storage folder", |storage| {
                storage.with_files(|files| Ok(files.check_present()?))
            })
            .await?;
        Ok(connected)
    }

    /// Run `work` on the blocking pool, to its end even when the caller stops
    /// waiting.
    async fn run<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce(&KeptStorage) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        let storage = self.objects.storage();
        blocking_completing(operation, storage.bugs().clone(), move || work(&storage))
            .await
            .unwrap_or_else(|failed| Err(failed.into()))
    }

    /// Write `bytes`, as the object `object` at a new revision, into a file
    /// with no name yet. Then have `name` give the file its name, once
    /// `ready` finds that it may. Returns what `name` answers, with the
    /// record that the file has.
    async fn publish<T: Send + 'static>(
        &self,
        operation: &'static str,
        publication: &PublicationRequest,
        bytes: &[u8],
        object: Uuid,
        ready: impl FnOnce(&KeptFiles<'_>) -> Result<(), StorageError> + Send + 'static,
        name: impl FnOnce(&mut KeptFiles<'_>, KeptFile) -> Result<T, KeptStorageError> + Send + 'static,
    ) -> Result<(T, ObjectRecord), StorageError> {
        let staged = self.ids.new_id().to_string();
        let revision = self.ids.new_id();
        let (publication, bytes, clock) = (publication.clone(), bytes.to_vec(), self.clock.clone());
        self.run(operation, move |storage| {
            let file = storage.with_files(|files| files.stage(&staged))?;
            let written = storage
                .write_at(&file, RECORD_LEN, &bytes)
                .map_err(StorageError::from)
                .and_then(|()| Ok(ObjectRecord::write(storage, &file, &clock, object, revision)?));
            let record = match written {
                Ok(record) => record,
                Err(error) => return with_cleanup(Err(error), discard(file)),
            };
            let mut unnamed = Some(file);
            let named = storage.with_files(|files| {
                ready(files)?;
                // Checked here, since the wait for the folder may have lasted
                // for another call's flush, or through a sleep.
                publication.check()?;
                let file = unnamed.take().expect("the file waits for its name");
                Ok(name(files, file)?)
            });
            match unnamed {
                Some(file) => with_cleanup(named, discard(file)),
                None => named,
            }
            .map(|named| (named, record))
        })
        .await
    }
}

/// Delete a file that gets no name.
fn discard(file: KeptFile) -> Result<(), StorageError> {
    Ok(file.discard()?)
}

/// The refusal of a request about a provider account: a computer that keeps a
/// store has none, and the store's history says who may reach it.
pub(crate) fn no_computer_account<T>() -> Result<T, StorageError> {
    Err(StorageFailure::InvalidConfiguration
        .with_source("a computer that keeps a store has no accounts to share it with"))
}

/// A failure of this provider, with its cause.
pub(crate) fn provider_error(
    failure: StorageFailure,
    source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> StorageError {
    StorageError::Provider { provider: CloudProvider::OwnComputer, failure, source: source.into() }
}

impl From<KeptStorageError> for StorageError {
    fn from(error: KeptStorageError) -> Self {
        if let Some(bug) = error.bug().cloned() {
            return Bug::into(bug);
        }
        let failure = match &error {
            KeptStorageError::Missing(_) => StorageFailure::ContainerNotFound,
            KeptStorageError::NotWriting
            | KeptStorageError::Read(ObservationError::Missing(_) | ObservationError::Changed(_)) => {
                StorageFailure::File
            }
            KeptStorageError::Unflushed(error)
            | KeptStorageError::File(error)
            | KeptStorageError::Read(ObservationError::File(error)) => {
                error.io_kind().map_or(StorageFailure::File, io_failure)
            }
        };
        provider_error(failure, error)
    }
}

impl From<KeptObjectError> for StorageError {
    fn from(error: KeptObjectError) -> Self {
        if let Some(bug) = error.bug().cloned() {
            return Bug::into(bug);
        }
        let failure = match error {
            KeptObjectError::Folder(error) => return error.into(),
            KeptObjectError::Original { problem, .. } => StorageFailure::Original(problem),
            KeptObjectError::Clock(_) => StorageFailure::ClockSkew,
            KeptObjectError::Malformed(_)
            | KeptObjectError::Header(_)
            | KeptObjectError::Damaged(_) => StorageFailure::Protocol,
        };
        provider_error(failure, error)
    }
}

/// What the operating system's refusal means to a person: a full disk, a
/// folder that coven may not use, or a disk that failed.
fn io_failure(kind: io::ErrorKind) -> StorageFailure {
    match kind {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => StorageFailure::QuotaExceeded,
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => {
            StorageFailure::PermissionDenied
        }
        _ => StorageFailure::File,
    }
}

#[async_trait::async_trait]
impl ProviderOps for OwnComputerStorage {
    fn config(&self) -> StorageConfig {
        StorageConfig::kept_by(self.key)
    }

    async fn saved_addresses(&self) -> Result<Option<AddressList>, StorageError> {
        self.run("read the computer's address list", crate::computer::saved_addresses).await
    }

    fn single_request_limit(&self) -> u64 {
        session::OWN_COMPUTER_PART_SIZE as u64
    }

    async fn create(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        bytes: &[u8],
        sent: &ByteProgress,
        _device: DeviceId,
    ) -> Result<Option<StoredObject>, StorageError> {
        let object = self.create_object(publication, path, bytes).await?;
        sent.moved(bytes.len() as u64);
        Ok(Some(object))
    }

    async fn replace(
        &self,
        publication: &PublicationRequest,
        previous: &StoredObject,
        bytes: &[u8],
        _device: DeviceId,
    ) -> Result<(), StorageError> {
        self.replace_object(publication, previous, bytes).await
    }

    async fn status(&self, path: &ObjectPath) -> Result<Option<StoredObject>, StorageError> {
        Ok(self.objects.open_available(path).await?.as_ref().map(object::opened))
    }

    async fn stream_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        _received: &ByteProgress,
    ) -> Result<ObjectStream<'_>, StorageError> {
        let object = self.objects.open_available(path).await?.ok_or(StorageFailure::NotFound)?;
        let metadata = object::opened(&object);
        let (start, length) = match range {
            Some(range) => (range.start(), range.byte_count()),
            None => (0, metadata.size),
        };
        ObjectStream::new(metadata, range, KeptBody::new(self, object, start, length))
    }

    async fn list(&self, listing: &mut ObjectListing) -> Result<(), StorageError> {
        let mut walk = self.walk(listing.prefix());
        while let Some(objects) = walk.next(listing).await? {
            for object in objects {
                listing.insert(object)?;
            }
        }
        Ok(())
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StorageError> {
        Ok(self.objects.remove(path).await?)
    }

    async fn grant_access(&self, _account: &str) -> Result<AccessGrant, StorageError> {
        no_computer_account()
    }

    async fn revoke_access(&self, _account: &str) -> Result<Vec<RetainedAccess>, StorageError> {
        no_computer_account()
    }

    async fn begin_upload(
        &self,
        _publication: &PublicationRequest,
        path: &ObjectPath,
        total: u64,
        device: DeviceId,
    ) -> Result<UploadSession, StorageError> {
        let id = self.ids.new_id();
        Ok(UploadSession::planned_on_computer(device, self.config(), path.clone(), total, id))
    }

    async fn resume_upload(
        &self,
        _publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        self.resume(session).await
    }

    async fn upload_part(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
        bytes: &[u8],
        end: u64,
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        self.write_part(publication, session, bytes).await?;
        session.confirmed = end;
        sent.moved(bytes.len() as u64);
        Ok(())
    }

    async fn finish_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        self.finish(publication, session).await
    }

    async fn abort_upload(
        &self,
        _publication: &PublicationRequest,
        session: &UploadSession,
    ) -> Result<(), StorageError> {
        self.remove(upload::session_file(session)?).await
    }

    /// The device's unfinished sessions. A one-request create's file has no
    /// device's name: the next opening of the store deletes it.
    async fn device_uploads(
        &self,
        store: StoreId,
        device: DeviceId,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        let folder = coven_format::path::device_uploads(store, device);
        let listed = folder.clone();
        let entries = self
            .run("list a device's upload sessions", move |storage| {
                storage.with_files(|files| Ok(files.entries(&listed)?))
            })
            .await?;
        Ok(entries
            .into_iter()
            .filter(|entry| !entry.folder)
            .filter_map(|entry| match canonical_uuid(&entry.name) {
                Ok(id) => Some(LeftUpload(Left::OwnComputerSession { store, device, id })),
                Err(error) => {
                    tracing::warn!(%error, "a file among a device's upload sessions is none");
                    None
                }
            })
            .collect())
    }

    /// A claim's session is in its device's reserved folder, not at its slot.
    async fn settled_claim_uploads(
        &self,
        _store: StoreId,
        _through: u64,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        Ok(Vec::new())
    }

    async fn end_left_upload(&self, upload: &LeftUpload) -> Result<(), StorageError> {
        match upload.0 {
            Left::OwnComputerSession { store, device, id } => {
                self.remove(upload::named_session(store, device, id)).await
            }
            _ => Err(StorageFailure::SessionMismatch.into()),
        }
    }
}

impl OwnComputerStorage {
    /// Create the object at `path` once.
    pub(crate) async fn create_object(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        bytes: &[u8],
    ) -> Result<StoredObject, StorageError> {
        let name = path.as_str().to_owned();
        let (published, record) = self
            .publish(
                "create a stored object",
                publication,
                bytes,
                self.ids.new_id(),
                |_| Ok(()),
                move |files, file| files.publish_new(file, &name),
            )
            .await?;
        match published {
            Publication::Published => {
                Ok(object::metadata(&record, path.clone(), bytes.len() as u64))
            }
            Publication::Occupied => Err(StorageFailure::AlreadyExists.into()),
        }
    }

    /// Replace the observed object.
    pub(crate) async fn replace_object(
        &self,
        publication: &PublicationRequest,
        previous: &StoredObject,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        let observed = object::recorded_id(&previous.revision)?;
        let name = previous.path.as_str().to_owned();
        let replaced = previous.path.clone();
        self.publish(
            "replace a stored object",
            publication,
            bytes,
            object::recorded_id(&previous.object_id)?,
            move |files| match KeptObject::open(files, &replaced)? {
                Some(current) if current.record().revision == observed => Ok(()),
                _ => Err(StorageFailure::Conflict.into()),
            },
            move |files, file| files.publish_over(file, &name),
        )
        .await?;
        Ok(())
    }

    /// Remove the file at `name`. An absent one is removed.
    async fn remove(&self, name: String) -> Result<(), StorageError> {
        self.run("remove a stored file", move |storage| {
            Ok(storage.with_files(|files| files.remove(&name))?)
        })
        .await
    }
}

#[cfg(test)]
#[path = "own_computer_tests.rs"]
mod tests;
