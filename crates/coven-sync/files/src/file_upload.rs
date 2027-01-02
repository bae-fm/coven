//! One attempt to upload a queued file, through its bounded-memory transfer
//! state machine.

use crate::files::{file_error::*, file_failure::upload_subject, FilesInner};
use coven_crypto::FileKey;
use coven_database::FileLocationKey;
use coven_database::TransferMeter;
use coven_database::{DbError, FileUpload, LocalFileStream, RetrySubject};
use coven_format::file::{FileHeader, FILE_HEADER_LEN};
use coven_storage::{ObjectPath, UploadSession};
use coven_sync_base::SyncError;
use std::sync::atomic::{AtomicBool, Ordering};

/// How an upload attempt ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Attempted {
    /// Storage holds the bytes, and the files waiting for them switch with
    /// their move.
    Stored,
    /// Storage holds the bytes, but no file waited for them any more: the
    /// upload retired, storing no file (§17.3).
    Retired,
    /// The attempt failed: the upload stays queued, its failure the file's
    /// pending record.
    Failed,
    /// A hold stopped the attempt, and nothing failed: the upload stays
    /// queued.
    Held,
    /// Sync stopping, a connection change or the device going offline stopped
    /// the attempt at a part, and nothing failed: the upload stays queued, not
    /// yet tried to its end.
    Interrupted,
}

impl Attempted {
    /// How the attempt's transfer ended, for the upload watch (E7).
    pub(super) fn transfer_end(self) -> coven_database::TransferEnd {
        use coven_database::TransferEnd;
        match self {
            Attempted::Stored | Attempted::Retired => TransferEnd::Finished,
            Attempted::Failed => TransferEnd::Failed,
            Attempted::Held | Attempted::Interrupted => TransferEnd::Held,
        }
    }
}

impl FilesInner {
    /// How this attempt ended. A failure becomes the file's pending record,
    /// which holds its error as the cause in this process. The pause and a
    /// metered network hold a trailing upload only (§17.4, §17.9).
    pub(super) async fn attempt_upload(
        &self,
        item: FileUpload,
        meter: TransferMeter,
    ) -> Result<Attempted, SyncError> {
        if item.holds.is_none() && self.trailing_held() {
            return Ok(Attempted::Held);
        }
        let seen = self.changes_seen();
        self.forget_change_wait(RetrySubject::Upload(item.id));
        match self.upload(&item, meter).await {
            Ok(attempted) => {
                if !matches!(attempted, Attempted::Held | Attempted::Interrupted) {
                    self.waits.forget(RetrySubject::Upload(item.id));
                    self.waits.failure_cleared(&upload_subject(&item.location), |_| true);
                }
                Ok(attempted)
            }
            // Nobody waits for the attempt: a bug its failure carries goes
            // to the sink, and the record keeps the failure for its retry
            // (E15).
            Err(error) => {
                coven_foundation::task::report_carried(self.database.bugs().as_ref(), &error);
                self.record_failure(&item, error, seen).await?;
                Ok(Attempted::Failed)
            }
        }
    }
    /// Send the file to the path and key its staging write fixed, telling
    /// `meter` how far through the encrypted object the bytes handed over
    /// reach. Confirmed storage switches its files to the cloud and retires
    /// the queue row (§17.9). A trailing upload held between parts, or whose
    /// completion a self-replacement's pause holds, stays queued.
    pub(super) async fn upload(
        &self,
        item: &FileUpload,
        meter: TransferMeter,
    ) -> Result<Attempted, TransferError> {
        let coven_format::file_reference::FileReference { key, .. } =
            item.location.reference().map_err(FileReadError::from)?;
        let path = item.location.path(self.directory.id());
        let storage = super::file_storage::connected(self.storage_state())?;
        // The queue fixed this source at staging; the rows naming its files
        // may have changed since without affecting it (§17.9).
        // The upload takes its place before it opens the source and holds it
        // until it ends: it holds no other place, and nothing it awaits
        // while it sends waits for one (§17.9).
        let place =
            self.files.lease(1).await.expect("a budget has at least one place").place().await;
        let source =
            self.database.open_upload_source(item, place).await?.ok_or(FileReadError::Database(
                DbError::Invariant { what: "a queued upload keeps the source fixed at staging" },
            ))?;
        let total = item.bytes_total;
        let mut transfer = FileTransfer {
            owner: self,
            item,
            source,
            key: &key,
            path: &path,
            total,
            meter,
            interrupted: AtomicBool::new(false),
        };
        let session = item
            .session
            .as_ref()
            .map(|bytes| UploadSession::decode(bytes.as_bytes()))
            .transpose()?;
        match crate::recorded_upload::create(storage.as_ref(), &path, total, session, &mut transfer)
            .await?
        {
            crate::recorded_upload::Uploaded::Stored(_) => {}
            crate::recorded_upload::Uploaded::Paused => {
                return Ok(match transfer.interrupted.load(Ordering::Acquire) {
                    true => Attempted::Interrupted,
                    false => Attempted::Held,
                })
            }
            crate::recorded_upload::Uploaded::Occupied(expected) => {
                self.settle_occupied(storage.as_ref(), &path, expected).await?;
            }
        }
        // Storage holds bytes the source gave: whatever was recorded
        // about the source failing ends.
        self.settled_source(item.id, &item.location, item.of).await.map_err(FileReadError::from)?;
        match self.database.complete_upload(item.id, upload_subject(&item.location)).await {
            Ok(coven_database::UploadCompletion::Stored) => Ok(Attempted::Stored),
            Ok(coven_database::UploadCompletion::Retired) => Ok(Attempted::Retired),
            // A self-replacement paused writes while the file was sent. The
            // stored bytes wait under their path, and the upload stays
            // queued, held, until a run after the pause finds them and
            // completes it (§12.3, §17.4).
            Err(DbError::MemberKeysChanging) => {
                self.writes_were_paused();
                Ok(Attempted::Held)
            }
            Err(error) => Err(FileReadError::from(error).into()),
        }
    }
    /// Different bytes at a file path fail this upload attempt (§19.3).
    async fn settle_occupied(
        &self,
        storage: &dyn coven_storage::Storage,
        path: &coven_storage::ObjectPath,
        expected: (u64, coven_crypto::ObjectDigest),
    ) -> Result<(), TransferError> {
        coven_storage::PublicationGate::check(self.send.as_ref(), path)?;
        match coven_sync_base::identity::settle_occupied(storage, path, expected).await {
            Ok(()) => Ok(()),
            Err(SyncError::Storage(error)) => Err(error.into()),
            Err(SyncError::Damaged(object)) => Err(TransferError::Refused(object.failure)),
            Err(error) => Err(coven_storage::StorageFailure::Protocol.with_source(error).into()),
        }
    }
}

struct FileTransfer<'a> {
    owner: &'a FilesInner,
    item: &'a FileUpload,
    source: LocalFileStream,
    key: &'a FileKey,
    path: &'a ObjectPath,
    total: u64,
    /// This attempt's progress: how many of the object's bytes it has moved.
    meter: TransferMeter,
    /// What stops every transfer told the upload to stop
    /// (`transfers_interrupted`).
    interrupted: AtomicBool,
}
impl FileTransfer<'_> {
    #[expect(
        clippy::map_err_ignore,
        reason = "a value past the target integer breaks the named invariant"
    )]
    async fn read_encrypted(&self, offset: u64, length: usize) -> Result<Vec<u8>, TransferError> {
        let header = FileHeader::new(self.item.size);
        let end = offset
            .checked_add(length as u64)
            .filter(|end| *end <= self.total)
            .ok_or(DbError::Invariant { what: "an upload part lies inside the encrypted file" })?;
        let mut bytes = Vec::with_capacity(length);
        let mut position = offset;
        if position < FILE_HEADER_LEN as u64 {
            let next = end.min(FILE_HEADER_LEN as u64);
            bytes.extend_from_slice(&header.encode()[position as usize..next as usize]);
            position = next;
        }
        while position < end {
            let chunk = header.chunk_at(position).map_err(|_| DbError::Invariant {
                what: "an upload part's chunks exist in the file",
            })?;
            let index = chunk.index;
            let expected =
                self.owner.database.upload_chunk_hash(&self.item.location, index).await?;
            let plain = self
                .source
                .read_verified_at(chunk.plaintext_start(), chunk.plaintext_length as u64, expected)
                .await?;
            // The exact buffer checked above is the only input to encryption.
            // Re-reading after checking would permit a source change between them.
            let sealed = header.seal_chunk(self.key, self.path.as_str(), index, &plain).map_err(
                |error| FileReadError::chunk(self.item.location.object().to_string(), error),
            )?;
            let start = (position - chunk.offset) as usize;
            let count = (end - position).min((sealed.len() - start) as u64) as usize;
            bytes.extend_from_slice(&sealed[start..start + count]);
            position += count as u64;
        }
        Ok(bytes)
    }
}
impl crate::recorded_upload::UploadSource for FileTransfer<'_> {
    type Error = TransferError;
    async fn read(&mut self, offset: u64, length: usize) -> Result<Vec<u8>, TransferError> {
        self.read_encrypted(offset, length).await
    }
    async fn save(&mut self, session: UploadSession) -> Result<(), TransferError> {
        let progress = crate::UploadProgress {
            bytes_confirmed: session.confirmed_bytes(),
            bytes_total: session.total_bytes(),
        };
        self.owner.database.record_session(self.item.id, session.encode()?, progress).await?;
        Ok(())
    }
    /// A bound reference's upload is one that holds writes (§17.4).
    fn note(&self) -> coven_storage::ObjectNote {
        match self.item.holds {
            Some(_) => coven_storage::ObjectNote::Bound,
            None => coven_storage::ObjectNote::Plain,
        }
    }
    fn hears(&self) -> Option<std::sync::Arc<dyn Fn(u64) + Send + Sync>> {
        let meter = self.meter.clone();
        Some(std::sync::Arc::new(move |bytes| meter.reached(bytes)))
    }
    fn spare_connection(&self) -> Option<crate::files::SpareConnection> {
        self.owner.spare_connection(super::file_upload_pool::Lane::of(self.item))
    }
    fn keep_going(&self) -> bool {
        // What stops every transfer stops either lane (§17.9).
        if self.owner.transfers_interrupted() {
            self.interrupted.store(true, Ordering::Release);
            return false;
        }
        // The pause and a metered network hold a trailing upload only.
        (self.item.holds.is_some() || !self.owner.trailing_held())
            && self.owner.send.files_allowed()
    }
}
