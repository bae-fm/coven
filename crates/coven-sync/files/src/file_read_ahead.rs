//! What an open file fetches ahead of a reader that reads it in order (§17.7).

use super::{check_range, ChunkDestination, ChunkStep, UploadedFile, CHUNK_SIZE, REQUEST_BYTES};
use crate::files::{file_error::TransferError, file_storage::connected, FilesMode};
use crate::FileReadError;
use coven_foundation::task::{spawn_owned, OwnedTask};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// How much one run fetches through a relay, which sleeps between the runs
/// (§20.2): at the 1 MiB of a direct path a song keeps it awake to its end.
const RUN_BYTES: u64 = 16 * 1024 * 1024;

/// The next run through a relay begins once the reader has less than this
/// ahead of it.
const LEAST_AHEAD: u64 = 2 * 1024 * 1024;

/// A fetch ahead of the reader, which its drop ends.
pub(super) struct ReadAhead {
    task: OwnedTask,
    /// Where the plaintext fetched so far ends.
    reached: Arc<AtomicU64>,
}

impl ReadAhead {
    /// What `file` fetches ahead of a reader that has read it in order up to
    /// `position`, where `earlier` is what it fetched ahead until now.
    pub(super) fn after<M: FilesMode>(
        earlier: Option<Self>,
        file: &Arc<UploadedFile<M>>,
        position: u64,
    ) -> Option<Self> {
        if !file.through_relay() {
            // The earlier one ends first.
            drop(earlier);
            return Self::start(file, position, REQUEST_BYTES);
        }
        let Some(earlier) = earlier else {
            return Self::start(file, position, RUN_BYTES);
        };
        let reached = earlier.reached.load(Ordering::SeqCst);
        if !earlier.task.is_finished() || reached >= position + LEAST_AHEAD {
            return Some(earlier);
        }
        // Nothing is left to fetch of a file that one reached the end of.
        Self::start(file, position.max(reached), RUN_BYTES).or(Some(earlier))
    }

    /// Fetch the next `length` bytes of `file` from `from` on, or what there is
    /// of them.
    fn start<M: FilesMode>(file: &Arc<UploadedFile<M>>, from: u64, length: u64) -> Option<Self> {
        let length = length.min(file.header.size().checked_sub(from)?);
        if length == 0 {
            return None;
        }
        let reached = Arc::new(AtomicU64::new(from));
        let (ahead, fetched) = (file.clone(), reached.clone());
        // Nobody waits for it: a panic in it goes to the store's bug sink, and
        // the next read fetches what it would have.
        let task = spawn_owned(
            "a read-ahead",
            file.owner.database.bugs().clone(),
            async move {
                let result = ahead.fetch_ahead(from, length, &fetched).await;
                let result = result.map_err(TransferError::from);
                ahead.owner.finish_read_ahead(&ahead.file, result).await;
            },
            |_| async {},
        );
        Some(Self { task, reached })
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<M: FilesMode> UploadedFile<M> {
    /// Whether a relay carries the requests to storage now.
    fn through_relay(&self) -> bool {
        connected(self.owner.storage_state()).is_ok_and(|storage| storage.through_relay())
    }

    /// Put `length` bytes from `from` on in the cache, one request after
    /// another, and tell `reached` how far they go.
    async fn fetch_ahead(
        &self,
        from: u64,
        length: u64,
        reached: &AtomicU64,
    ) -> Result<(), FileReadError> {
        self.owner.check_open()?;
        check_range(&self.file, from, length)?;
        let chunk = CHUNK_SIZE as u64;
        let (mut index, last) = (from / chunk, (from + length - 1) / chunk);
        while index <= last {
            let ChunkStep::Read(end, _) =
                self.chunks(index, last, ChunkDestination::Cache(None)).await?
            else {
                unreachable!("only a pin's download waits for the network")
            };
            index = end + 1;
            reached.store((index * chunk).min(self.header.size()), Ordering::SeqCst);
        }
        Ok(())
    }
}
