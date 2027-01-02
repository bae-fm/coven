//! What an open file fetches ahead of a reader that reads it in order (§17.7).

use super::{check_range, ChunkDestination, ChunkStep, UploadedFile, CHUNK_SIZE, REQUEST_BYTES};
use crate::files::{file_error::TransferError, FilesMode};
use crate::FileReadError;
use coven_foundation::task::{spawn_owned, OwnedTask};
use std::sync::Arc;

/// A fetch ahead of the reader, which its drop ends.
pub(super) struct ReadAhead(OwnedTask);

impl ReadAhead {
    /// Fetch what comes next in `file` after `position`, which a reader has
    /// read it in order up to.
    pub(super) fn start<M: FilesMode>(file: &Arc<UploadedFile<M>>, position: u64) -> Self {
        let length = (file.header.size() - position).min(REQUEST_BYTES);
        let ahead = file.clone();
        // Nobody waits for it: a panic in it goes to the store's bug sink, and
        // the next read fetches what it would have.
        Self(spawn_owned(
            "a read-ahead",
            file.owner.database.bugs().clone(),
            async move {
                let result = ahead.fetch_ahead(position, length).await.map_err(TransferError::from);
                ahead.owner.finish_read_ahead(&ahead.file, result).await;
            },
            |_| async {},
        ))
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<M: FilesMode> UploadedFile<M> {
    /// Put `length` bytes from `from` on in the cache, one request after
    /// another.
    async fn fetch_ahead(&self, from: u64, length: u64) -> Result<(), FileReadError> {
        self.owner.check_open()?;
        check_range(&self.file, from, length)?;
        let chunk = CHUNK_SIZE as u64;
        let (mut index, last) = (from / chunk, (from + length - 1) / chunk);
        while index <= last {
            let ChunkStep::Read(end, _) =
                self.chunks(index, last, ChunkDestination::Cache(None)).await?
            else {
                unreachable!("only a pin's download is held")
            };
            index = end + 1;
        }
        Ok(())
    }
}
