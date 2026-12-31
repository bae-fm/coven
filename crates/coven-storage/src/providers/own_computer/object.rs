//! An object's file: its record, then its bytes (format.md D10).

use super::{provider_error, OwnComputerStorage};
use crate::{ObjectBody, ObjectPath, StorageError, StorageFailure, StoredObject};
use coven_format::value::StorageTime;
use coven_foundation::clock::ClockRef;
use coven_foundation::files::{FileReader, KeptFile, KeptStorage, KeptStorageError};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// The first eight bytes: the kind of file, and the version of its layout.
const KIND: [u8; 8] = *b"covenob\x01";

/// The length of the record: the kind, the publication time's seconds and
/// nanoseconds, the object's id and its revision.
pub(super) const RECORD_LEN: u64 = 8 + 8 + 4 + 16 + 16;

/// How many of an object's bytes one read of its file takes in.
const READ_AHEAD: u64 = 1024 * 1024;

/// What the provider says of an object, written in front of its bytes, so
/// one step publishes both.
#[derive(Clone, Copy)]
pub(super) struct ObjectRecord {
    /// This computer's time as the object was published or replaced.
    pub(super) stored_at: StorageTime,
    /// The object's identity, which a replacement keeps.
    pub(super) object: Uuid,
    /// New with each replacement.
    pub(super) revision: Uuid,
}

impl ObjectRecord {
    /// Write the record in front of the bytes in `file`, with the time that
    /// `clock` reads now, and flush the file. It comes after the bytes, so
    /// that the time is the publication's and not the start of the work.
    pub(super) fn write(
        storage: &KeptStorage,
        file: &KeptFile,
        clock: &ClockRef,
        object: Uuid,
        revision: Uuid,
    ) -> Result<Self, StorageError> {
        let stored_at = StorageTime::from_system_time(clock.now())
            .map_err(|error| provider_error(StorageFailure::ClockSkew, error))?;
        let record = Self { stored_at, object, revision };
        storage.write_at(file, 0, &record.encode())?;
        storage.flush_file(file)?;
        Ok(record)
    }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(RECORD_LEN as usize);
        bytes.extend(KIND);
        bytes.extend(self.stored_at.seconds().to_be_bytes());
        bytes.extend(self.stored_at.nanos().to_be_bytes());
        bytes.extend(self.object.as_bytes());
        bytes.extend(self.revision.as_bytes());
        bytes
    }

    /// Read the record of `file` and the length of the object's bytes after
    /// it. A file without a whole record is a failure, not an absent object.
    pub(super) fn read(file: &FileReader) -> Result<(Self, u64), StorageError> {
        let malformed = |source: Box<dyn std::error::Error + Send + Sync>| {
            provider_error(StorageFailure::Protocol, source)
        };
        let Some(length) = file.size().checked_sub(RECORD_LEN) else {
            return Err(malformed("a stored object's file is shorter than its record".into()));
        };
        let mut kind = [0; 8];
        let mut seconds = [0; 8];
        let mut nanos = [0; 4];
        let mut object = [0; 16];
        let mut revision = [0; 16];
        let bytes = file.read_at(0, RECORD_LEN as usize).map_err(KeptStorageError::Read)?;
        let mut rest = &bytes[..];
        for field in [&mut kind[..], &mut seconds, &mut nanos, &mut object, &mut revision] {
            let (value, after) = rest.split_at(field.len());
            field.copy_from_slice(value);
            rest = after;
        }
        if kind != KIND {
            return Err(malformed("a stored object's file is of an unknown kind".into()));
        }
        let stored_at = StorageTime::new(u64::from_be_bytes(seconds), u32::from_be_bytes(nanos))
            .map_err(|error| malformed(error.into()))?;
        let record = Self {
            stored_at,
            object: Uuid::from_bytes(object),
            revision: Uuid::from_bytes(revision),
        };
        Ok((record, length))
    }

    pub(super) fn metadata(&self, path: ObjectPath, size: u64) -> StoredObject {
        StoredObject {
            path,
            size,
            stored_at: self.stored_at,
            time_resolution: Duration::from_nanos(1),
            object_id: self.object.to_string(),
            revision: self.revision.to_string(),
            replace_token: self.revision.to_string(),
            checksum: None,
        }
    }
}

/// An id that `ObjectRecord::metadata` wrote as text.
pub(super) fn recorded_id(text: &str) -> Result<Uuid, StorageError> {
    coven_foundation::id_source::canonical_uuid(text)
        .map_err(|error| provider_error(StorageFailure::Protocol, error))
}

/// The bytes of one object's file, read a stretch at a time off the async
/// threads. The open file keeps the revision it was opened at.
pub(super) struct FileBody<'a> {
    provider: &'a OwnComputerStorage,
    file: Arc<FileReader>,
    /// Where the next stretch starts in the file.
    offset: u64,
    /// The bytes after `offset` still to read.
    remaining: u64,
    stretch: io::Cursor<Vec<u8>>,
}

impl<'a> FileBody<'a> {
    pub(super) fn new(
        provider: &'a OwnComputerStorage,
        file: FileReader,
        start: u64,
        length: u64,
    ) -> Self {
        Self {
            provider,
            file: Arc::new(file),
            offset: RECORD_LEN.saturating_add(start),
            remaining: length,
            stretch: io::Cursor::default(),
        }
    }
}

#[async_trait::async_trait]
impl ObjectBody for FileBody<'_> {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        let read = ObjectBody::read(&mut self.stretch, output).await?;
        if read > 0 || self.remaining == 0 {
            return Ok(read);
        }
        let (file, offset) = (self.file.clone(), self.offset);
        let length = self.remaining.min(READ_AHEAD);
        let stretch = self
            .provider
            .run("read a stored object", move |_| {
                Ok(file.read_at(offset, length as usize).map_err(KeptStorageError::Read)?)
            })
            .await?;
        self.offset += length;
        self.remaining -= length;
        self.stretch = io::Cursor::new(stretch);
        ObjectBody::read(&mut self.stretch, output).await
    }
}
