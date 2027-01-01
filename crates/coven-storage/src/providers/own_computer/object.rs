//! What the provider says of an object in the folder, and the body of a read.

use super::{provider_error, OwnComputerStorage};
use crate::{ObjectBody, ObjectPath, StorageError, StorageFailure, StoredObject};
use coven_kept_objects::{KeptObject, ObjectRecord};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// The provider's answer about the object at `path`, whose encrypted bytes
/// are `size` long.
pub(super) fn metadata(record: &ObjectRecord, path: ObjectPath, size: u64) -> StoredObject {
    StoredObject {
        path,
        size,
        stored_at: record.stored_at,
        time_resolution: Duration::from_nanos(1),
        object_id: record.object.to_string(),
        revision: record.revision.to_string(),
        replace_token: record.revision.to_string(),
        checksum: None,
    }
}

/// The provider's answer about an opened object.
pub(super) fn opened(object: &KeptObject) -> StoredObject {
    metadata(object.record(), object.path().clone(), object.size())
}

/// An id that `metadata` wrote as text.
pub(super) fn recorded_id(text: &str) -> Result<Uuid, StorageError> {
    coven_foundation::id_source::canonical_uuid(text)
        .map_err(|error| provider_error(StorageFailure::Protocol, error))
}

/// The bytes of one object, read a stretch at a time off the async threads.
/// The opened object keeps the revision it was opened at.
pub(super) struct KeptBody<'a> {
    provider: &'a OwnComputerStorage,
    object: Arc<KeptObject>,
    /// Where the next stretch starts in the object.
    position: u64,
    /// Where the read ends.
    end: u64,
    stretch: io::Cursor<Vec<u8>>,
}

impl<'a> KeptBody<'a> {
    pub(super) fn new(
        provider: &'a OwnComputerStorage,
        object: KeptObject,
        start: u64,
        length: u64,
    ) -> Self {
        Self {
            provider,
            // A range past the object's end was refused before its first read.
            end: start.saturating_add(length).min(object.size()),
            object: Arc::new(object),
            position: start,
            stretch: io::Cursor::default(),
        }
    }
}

#[async_trait::async_trait]
impl ObjectBody for KeptBody<'_> {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        let read = ObjectBody::read(&mut self.stretch, output).await?;
        if read > 0 || self.position >= self.end {
            return Ok(read);
        }
        let stretch = self.provider.objects.read(&self.object, self.position, self.end).await?;
        self.position += stretch.len() as u64;
        self.stretch = io::Cursor::new(stretch);
        ObjectBody::read(&mut self.stretch, output).await
    }
}
