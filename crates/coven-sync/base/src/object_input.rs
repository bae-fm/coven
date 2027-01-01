//! Reuse the exact bytes of a durable observation across consumers and reopening.

use crate::SyncError;
use coven_database::{RetainedInput, StoreDatabase};
use coven_storage::{ByteRange, ObjectPath, ObjectStream, Storage, StorageFailure, StoredObject};

#[path = "input_stream.rs"]
mod stream;

/// A stored object as one observation saw it, with the bytes of it this device has retained.
#[derive(Clone)]
pub struct ObjectInput {
    retained: RetainedInput,
    object: StoredObject,
}

/// The bytes that tell two observations of one path apart: the size, the publication time and, for
/// a replaceable object, the revision.
fn identity(object: &StoredObject) -> Result<Vec<u8>, SyncError> {
    Ok(serde_json::to_vec(&(
        object.size,
        object.stored_at,
        object.path.is_replaceable().then_some(&object.revision),
    ))?)
}

impl ObjectInput {
    /// The file evidence kept with this observation, if any.
    pub async fn files(&self) -> Result<Option<coven_database::FileEvidence>, SyncError> {
        Ok(self.retained.files().await?)
    }
    /// Keep `files` as this observation's file evidence.
    pub async fn keep_files(&self, files: coven_database::FileEvidence) -> Result<(), SyncError> {
        Ok(self.retained.keep_files(files).await?)
    }
    /// The wait saved when storage last said this object is still there, if
    /// it has (§17.10).
    pub async fn presence_wait(&self) -> Result<Option<coven_database::RetryWait>, SyncError> {
        Ok(self.retained.presence_wait().await?)
    }
    /// Replace the wait saved with this observation with `wait`.
    pub async fn keep_presence_wait(
        &self,
        wait: coven_database::RetryWait,
    ) -> Result<(), SyncError> {
        Ok(self.retained.keep_presence_wait(wait).await?)
    }
    /// Keep the retained bytes this observation's claim needs.
    pub async fn keep_claim_bytes(&self) -> Result<(), SyncError> {
        Ok(self.retained.keep_claim_bytes().await?)
    }
    /// Drop the retained byte ranges.
    pub async fn release(self) -> Result<(), SyncError> {
        Ok(self.retained.release_ranges().await?)
    }
    /// Keep `response`, the first `requested` bytes of the object at `path`,
    /// under the observation it describes.
    pub async fn receive_prefix(
        database: &StoreDatabase,
        path: &ObjectPath,
        response: coven_storage::ObjectRead,
        requested: u64,
    ) -> Result<Self, SyncError> {
        if response.metadata.path != *path || response.bytes.len() as u64 != requested {
            return Err(StorageFailure::Protocol
                .with_source("snapshot prefix response differs from its request")
                .into());
        }
        let input = Self::observe(database, &response.metadata).await?;
        input.retained.keep_range(0, response.bytes).await?;
        Ok(input)
    }
    /// At most two header ranges. If the first buffer cannot expose
    /// every count/length field, extend to the format's maximum header boundary.
    /// Any body bytes in that extension remain in the shared retained input.
    pub async fn prefix(
        &self,
        storage: &dyn Storage,
        maximum: usize,
        exact_end: fn(&[u8]) -> Result<usize, coven_format::Error>,
    ) -> Result<Vec<u8>, SyncError> {
        let mut bytes = if self.object.size == 0 {
            Vec::new()
        } else {
            self.read(storage, ByteRange::new(0, self.object.size.min(64))?).await?
        };
        let end = match exact_end(&bytes) {
            Ok(end) => end,
            Err(coven_format::Error::Truncated) => maximum,
            Err(error) => return crate::write_object::checked(&self.object.path, Err(error)),
        };
        let end = (end as u64).min(self.object.size);
        if end > bytes.len() as u64 {
            bytes.extend(self.read(storage, ByteRange::new(bytes.len() as u64, end)?).await?);
        }
        let length = crate::write_object::checked(&self.object.path, exact_end(&bytes))?;
        if length > bytes.len() {
            return crate::write_object::checked(
                &self.object.path,
                Err(coven_format::Error::Truncated),
            );
        }
        bytes.truncate(length);
        Ok(bytes)
    }

    /// The observation whose bytes this input retains.
    pub fn object(&self) -> &StoredObject {
        &self.object
    }
    /// Read received bytes inside a database transaction without provider I/O.
    pub async fn local_bytes(&self) -> Result<coven_database::RetainedBytes, SyncError> {
        Ok(self.retained.local_bytes(self.object.size).await?)
    }
    /// Retain a whole-object GET's response under the observation it
    /// describes: a next-number hit is the object itself (§6.1). Bytes this
    /// observation already retains are used first, and the response then
    /// supplies none of them.
    pub async fn receive_response(
        database: &StoreDatabase,
        storage: &dyn Storage,
        path: &ObjectPath,
        response: ObjectStream<'_>,
    ) -> Result<Self, SyncError> {
        if &response.metadata().path != path {
            return Err(StorageFailure::Protocol.with_source("stream names another path").into());
        }
        let input = Self::observe(database, response.metadata()).await?;
        let mut response = Some(response);
        let receiving = match input.retained.receiving_if_free() {
            Some(receiving) => receiving,
            None => {
                // Another consumer receives the object, and may wait for the
                // connection that this response has.
                response = None;
                input.retained.receiving().await
            }
        };
        let retains = input.retains_bytes().await?;
        let mut stream = input.stream_under(storage, receiving);
        // The missing suffix of retained bytes needs its own response and
        // download capacity.
        if let Some(response) = response.filter(|_| !retains) {
            stream.start_with(response);
        }
        stream.drain().await?;
        drop(stream);
        Ok(input)
    }

    /// The observation already retained at `path`, if any, with whatever of
    /// its bytes are retained.
    #[expect(
        clippy::map_err_ignore,
        reason = "a stored value that won't convert or decode is DamagedDatabase"
    )]
    pub async fn retained(
        database: &StoreDatabase,
        path: &ObjectPath,
    ) -> Result<Option<Self>, SyncError> {
        let Some(observation) = database.retained_observation(path.as_str().to_owned()).await?
        else {
            return Ok(None);
        };
        let object: StoredObject = serde_json::from_slice(&observation)
            .map_err(|_| coven_database::DbError::DamagedDatabase)?;
        Self::observe(database, &object).await.map(Some)
    }

    /// Checked while holding this observation's receiving guard.
    async fn retains_bytes(&self) -> Result<bool, SyncError> {
        Ok(self.received().await? || !self.retained.ranges(0, self.object.size).await?.is_empty())
    }

    /// Every byte of the object was received and is still retained, so
    /// reading it needs no request.
    pub async fn held(&self) -> Result<bool, SyncError> {
        Ok(self.received().await? && self.retained.retained_length().await? == self.object.size)
    }

    /// Whether every byte of the object has been received.
    pub(crate) async fn received(&self) -> Result<bool, SyncError> {
        Ok(self.retained.received().await?)
    }
    /// The retained input for `object`, which records the observation if none matches it.
    #[expect(
        clippy::map_err_ignore,
        reason = "a stored value that won't convert or decode is DamagedDatabase"
    )]
    pub async fn observe(
        database: &StoreDatabase,
        object: &StoredObject,
    ) -> Result<Self, SyncError> {
        let retained = database
            .observe_input(
                object.path.as_str().to_owned(),
                identity(object)?,
                serde_json::to_vec(object)?,
                object.path.is_replaceable(),
            )
            .await?
            .ok_or_else(|| {
                StorageFailure::Protocol
                    .with_source("immutable object size or publication time changed")
            })?;
        let object = serde_json::from_slice(&retained.observation().await?)
            .map_err(|_| coven_database::DbError::DamagedDatabase)?;
        Ok(Self { retained, object })
    }

    /// Fetch only gaps between retained ranges. Each completed response commits
    /// before its bytes are given to a parser, including a parser that must wait.
    pub(crate) async fn read(
        &self,
        storage: &dyn Storage,
        range: ByteRange,
    ) -> Result<Vec<u8>, SyncError> {
        let _receiving = self.retained.receiving().await;
        if range.end() > self.object.size {
            return Err(StorageFailure::InvalidRange.into());
        }
        let mut bytes = Vec::new();
        let mut offset = range.start();
        for cached in self.retained.ranges(range.start(), range.end()).await? {
            if cached.offset > offset {
                bytes.extend(self.fetch(storage, ByteRange::new(offset, cached.offset)?).await?);
            }
            offset = cached.offset + cached.bytes.len() as u64;
            bytes.extend(cached.bytes);
        }
        if offset < range.end() {
            bytes.extend(self.fetch(storage, ByteRange::new(offset, range.end())?).await?);
        }
        Ok(bytes)
    }

    /// Whether a fresh read of the object returns exactly the bytes this
    /// input holds whole. It keeps none of the fresh bytes (§19.1).
    pub async fn same_as_stored(&self, storage: &dyn Storage) -> Result<bool, SyncError> {
        let fresh = self.stream_from(storage, 0).await?;
        self.same_as(fresh).await
    }

    /// [`Self::same_as_stored`], where an object of another size or
    /// publication time at the path is other bytes too: for a caller that
    /// forgets this observation whatever the answer, so that the next read
    /// takes the object that storage has then (§19.1).
    pub async fn same_as_object_stored(&self, storage: &dyn Storage) -> Result<bool, SyncError> {
        let fresh = storage.stream_object(&self.object.path, None).await?;
        if fresh.metadata().path != self.object.path {
            return Err(StorageFailure::Protocol
                .with_source("stream is of another object than the one asked for")
                .into());
        }
        if identity(fresh.metadata())? != identity(&self.object)? {
            return Ok(false);
        }
        self.same_as(fresh).await
    }

    /// Whether `fresh`, a stream of the whole object, is the bytes this input
    /// holds.
    async fn same_as(&self, mut fresh: ObjectStream<'_>) -> Result<bool, SyncError> {
        let mut kept = self.local_bytes().await?;
        let (mut read, mut held) = (vec![0; 64 * 1024], vec![0; 64 * 1024]);
        loop {
            let length = fresh.read(&mut read).await?;
            if length == 0 {
                return Ok(true);
            }
            std::io::Read::read_exact(&mut kept, &mut held[..length]).map_err(kept_failure)?;
            if read[..length] != held[..length] {
                return Ok(false);
            }
        }
    }

    /// Whether fresh reads of the ranges this input keeps return exactly the
    /// kept bytes, as for a snapshot's prefix. It keeps none of them (§19.1).
    pub async fn kept_ranges_stored(&self, storage: &dyn Storage) -> Result<bool, SyncError> {
        for kept in self.retained.ranges(0, self.object.size).await? {
            let range = ByteRange::new(kept.offset, kept.offset + kept.bytes.len() as u64)?;
            let read = storage.read_object(&self.object.path, Some(range)).await?;
            if read.metadata.path != self.object.path
                || identity(&read.metadata)? != identity(&self.object)?
            {
                return Err(StorageFailure::Protocol
                    .with_source("read differs from the retained object observation")
                    .into());
            }
            if read.bytes != kept.bytes {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The SHA-256 of the whole object as a fresh read returns it, keeping
    /// none of its bytes: what a snapshot's announcement names (§19.1).
    pub async fn stored_digest(&self, storage: &dyn Storage) -> Result<[u8; 32], SyncError> {
        let mut fresh = self.stream_from(storage, 0).await?;
        let mut hash = coven_crypto::ObjectHasher::new();
        let mut read = vec![0; 64 * 1024];
        loop {
            let length = fresh.read(&mut read).await?;
            if length == 0 {
                return Ok(*hash.finish().as_bytes());
            }
            hash.update(&read[..length]);
        }
    }

    /// Drop the bytes this input holds, which a second read contradicted, so
    /// the next read fetches the object again (§19.1).
    pub async fn discard(self) -> Result<(), SyncError> {
        Ok(self.retained.discard().await?)
    }

    /// One stream of the object's bytes from `start` to its end, of the same
    /// observation, for a reader that keeps none of them (§16.2).
    pub async fn stream_from<'a>(
        &self,
        storage: &'a dyn Storage,
        start: u64,
    ) -> Result<ObjectStream<'a>, SyncError> {
        let stream = storage
            .stream_object(&self.object.path, Some(ByteRange::new(start, self.object.size)?))
            .await?;
        if stream.metadata().path != self.object.path
            || identity(stream.metadata())? != identity(&self.object)?
        {
            return Err(StorageFailure::Protocol
                .with_source("stream differs from the retained observation")
                .into());
        }
        Ok(stream)
    }

    /// Read `range` of the object from storage and retain the bytes.
    pub(crate) async fn fetch(
        &self,
        storage: &dyn Storage,
        range: ByteRange,
    ) -> Result<Vec<u8>, SyncError> {
        let read = storage.read_object(&self.object.path, Some(range)).await?;
        if read.metadata.path != self.object.path
            || identity(&read.metadata)? != identity(&self.object)?
        {
            return Err(StorageFailure::Protocol
                .with_source("read differs from the retained object observation")
                .into());
        }
        if read.bytes.len() as u64 != range.byte_count() {
            return Err(StorageFailure::Protocol
                .with_source("range response has the wrong length")
                .into());
        }
        self.retained.keep_range(range.start(), read.bytes.clone()).await?;
        Ok(read.bytes)
    }
}

/// A read a second read of the same immutable object contradicted: a fault
/// on the way changed one of them (§19.1).
pub fn corrupted(path: &ObjectPath) -> SyncError {
    StorageFailure::Corrupted
        .with_source(format!("a second read of {} returned other bytes", path.as_str()))
        .into()
}

/// The kept bytes failed to read back: the database's own failure, or
/// damage to bytes the input says it holds whole.
fn kept_failure(error: std::io::Error) -> SyncError {
    match error.into_inner().map(|cause| cause.downcast::<coven_database::DbError>()) {
        Some(Ok(failure)) => (*failure).into(),
        _ => coven_database::DbError::DamagedDatabase.into(),
    }
}

#[cfg(test)]
#[path = "object_input_tests.rs"]
pub(crate) mod tests;
