//! The reads of the computer that keeps the store (§20.3): a stored file comes
//! from the person's original or from the object in the store's own folder,
//! with no connection to storage, and nothing of it goes into the cache.

use super::*;
use crate::files::file_status::complete;
use coven_kept_objects::{KeptFileReader, KeptObjectError};

/// A stored file open in the store's own folder.
pub(super) struct KeptStream<M: FilesMode> {
    reader: KeptFileReader,
    owner: Arc<FilesInner<M>>,
    file: FileRef,
    location: FileLocation,
    hash: ContentHash,
    _lock: StoreReadLock,
}

impl<M: FilesMode> KeptStream<M> {
    /// Open the stored `file` in the own folder of the store that `owner`
    /// serves, in `place`.
    pub(super) async fn open(
        owner: Arc<FilesInner<M>>,
        file: &FileRef,
        place: LeasePlace,
    ) -> Result<Self, FileReadError> {
        let (location, hash) = stored(file)?;
        let lock = owner.lock_store().await?;
        let key = location.reference()?.key;
        let path = location.path(owner.directory.id());
        let reader = owner
            .objects
            .open_file(&path, key, place)
            .await
            .map_err(|error| failed(file, location, error))?
            .ok_or_else(|| owner.absence_error(file, location))?;
        complete(file, reader.object_size())?;
        if reader.plaintext_size() != file.size() {
            return Err(integrity(file));
        }
        let (file, location) = (file.clone(), location.clone());
        Ok(Self { reader, owner, file, location, hash, _lock: lock })
    }

    pub(super) fn plaintext_size(&self) -> u64 {
        self.reader.plaintext_size()
    }

    /// The SHA-256 of the file's bytes, which a whole read checks.
    pub(super) fn hash(&self) -> ContentHash {
        self.hash
    }

    /// Exactly `len` bytes from `offset` on, each chunk of them checked.
    pub(super) async fn read_at(&self, offset: u64, len: u64) -> Result<Vec<u8>, FileReadError> {
        self.owner.check_open()?;
        check_range(&self.file, offset, len)?;
        self.reader
            .read_at(offset, range_length(len)?)
            .await
            .map_err(|error| failed(&self.file, &self.location, error))
    }

    /// The bytes read in order are not the file's.
    pub(super) fn integrity(&self) -> FileReadError {
        integrity(&self.file)
    }
}

/// Why the store's own folder gave no bytes of `file`, stored at `location`.
fn failed(file: &FileRef, location: &FileLocation, error: KeptObjectError) -> FileReadError {
    match error {
        KeptObjectError::Damaged(error) => FileReadError::chunk(file.id().to_string(), error),
        KeptObjectError::Header(error) => header_refused(file, error),
        error => FileReadError::of_stored(file, location, error.into()),
    }
}
