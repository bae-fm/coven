//! Pinning stored files whole, and the cache's budgets (§17.8).

use super::file_downloads::Ran;
use super::file_error::{FileFault, TransferError};
use super::file_failure::stored;
use crate::{
    files::{Files, FilesInner},
    FileReadError,
};
use coven_database::{CacheReservation, DbError, Download, FileRef, PreparedPin};
use coven_foundation::files::{FileArea, FileName, FileWriter, StoreDirAccess};
use coven_foundation::id_source::FileId;
use futures_util::{StreamExt, TryStreamExt};
use std::sync::Arc;
use tokio::sync::watch;

/// What preparing one file's pin found: a whole copy written for it, or one
/// already kept.
enum PreparedFile {
    Copy(CacheReservation),
    Kept(FileRef),
}

impl Files {
    /// The namespace's budget, declared or since set (E8).
    pub async fn get_cache_budget(&self, namespace: &str) -> Result<u64, DbError> {
        self.inner.check_open()?;
        self.inner.database.budget(namespace).await
    }
}
impl FilesInner {
    /// One run of a pin (§17.8): download what each of its files lacks, then
    /// pin them all and end the download in one write, so none is pinned
    /// before the rest. A stop drops the downloads where they are, and the
    /// bytes they kept stay for the next run.
    pub(super) async fn run_pin(
        self: &Arc<Self>,
        download: &Download,
        files: &[FileId],
        stopped: &mut watch::Receiver<bool>,
    ) -> Result<Ran, FileFault> {
        let whole = |error: DbError| FileFault::of(None, error);
        let prepare = async {
            let mut refs = Vec::new();
            for &file in files {
                let named = self.database.file_ref(file).await;
                refs.push(named.map_err(|error| FileFault::of(Some(file), error))?);
            }
            self.prepare_pin(refs).await
        };
        let prepared = tokio::select! {
            biased;
            prepared = prepare => prepared?,
            () = super::file_downloads::told(stopped) => return Ok(Ran::Stopped),
        };
        let pinned = self.database.finish_pin(download.clone(), prepared).await.map_err(whole)?;
        Ok(if pinned { Ran::Finished } else { Ran::Stopped })
    }

    /// Prepare the pin of stored files: download what each lacks, up to the
    /// download limit at once, into a whole cache copy written, synced and
    /// checked against its content hash, or note a checked whole copy already
    /// kept. Nothing is pinned until a write commits the result.
    async fn prepare_pin(self: &Arc<Self>, files: Vec<FileRef>) -> Result<PreparedPin, FileFault> {
        let limit = self.transfers.limits().downloads.get();
        let prepared: Vec<PreparedFile> = futures_util::stream::iter(files)
            .map(|file| async move {
                let id = file.id();
                let prepared = async {
                    stored(&file)?;
                    if self.database.kept(&file).await? {
                        return Ok::<_, TransferError>(PreparedFile::Kept(file));
                    }
                    Ok(PreparedFile::Copy(self.download_whole(file).await?))
                };
                prepared.await.map_err(|error| FileFault::of(Some(id), error))
            })
            .buffer_unordered(limit)
            .try_collect()
            .await?;
        let (mut copies, mut kept) = (Vec::new(), Vec::new());
        for file in prepared {
            match file {
                PreparedFile::Copy(copy) => copies.push(copy),
                PreparedFile::Kept(file) => kept.push(file),
            }
        }
        self.database.prepared_pin(copies, kept).map_err(|error| FileFault::of(None, error))
    }

    /// Reserve a whole cache file of `file` and create it for writing. The
    /// writer syncs its bytes on finishing; the reservation then publishes
    /// them, and a dropped one leaves them to their recorded removal.
    pub(crate) async fn create_cache_file(
        &self,
        file: &FileRef,
    ) -> Result<(CacheReservation, FileWriter), FileReadError> {
        let name = FileName::new(self.ids.new_id().to_string()).expect("UUID cache name");
        let reservation = self.database.reserve_cache_file(file, name.clone()).await?;
        let directory = self.directory.clone();
        // Cleanup cannot release the name while creation still runs after a
        // cancelled await; the blocking task retains its reservation.
        // A panic in the creation, or the pool dropping it unstarted, drops
        // the reservation with it, which leaves the name to its recorded
        // removal. The reservation comes back with the writer, or with why
        // it wasn't made, so a caller that stopped waiting drops both, and
        // only a panic goes to the sink.
        let (reservation, writer) = coven_foundation::task::blocking_completing(
            "create a cache file",
            self.database.bugs().clone(),
            move || {
                let writer =
                    directory.create_writer(FileArea::Cache, &name).map_err(FileReadError::from);
                Ok::<_, std::convert::Infallible>((reservation, writer))
            },
        )
        .await
        .map_err(coven_foundation::files::FileError::from)?
        .unwrap_or_else(|never| match never {});
        Ok((reservation, writer?))
    }
}
