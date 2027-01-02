//! The records behind a move of files to this device (§17.3): who may, the
//! copies a run of the move writes into the person's folder, recorded before
//! any of their bytes exist, and the write that switches the move's files to
//! them.

use super::{BytesWriting, DatabaseInner, FileDatabase, StoreDatabase};
use coven_database_base::file_hashes::FileHashes;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, DownloadId};
use coven_database_domains::files::{file_downloads, folder_copies};
use coven_database_domains::{FileRef, FolderCopy, MadeCopy};
use coven_foundation::task::{BugSinkRef, CarriesBug, TaskFailed};
use coven_foundation::{files::ObservedFile, id_source::FileId};
use std::path::{Path, PathBuf};
use std::sync::Arc;

impl FileDatabase {
    /// Each file as its record stands, once this device may make it
    /// device-only (§17.3): in the cloud, of a user namespace, in an
    /// audience this device's member is in, and referenced by no row this
    /// device's member may not change: a row of an `owner_only` table another
    /// member created, or, unless the member is an admin, a row of an
    /// `admin_only` table. Read in one committed
    /// state; the write switching the files checks again.
    pub async fn device_only_files(&self, files: Vec<FileId>) -> Result<Vec<FileRef>, DbError> {
        self.database
            .call(move |inner| {
                inner.access.with_committed(|db, call| {
                    files
                        .iter()
                        .map(|file| {
                            coven_database_transactions::local::file_write::permitted(
                                db,
                                call,
                                &inner.access.write_schema,
                                inner.access.device,
                                *file,
                            )
                            .and_then(FileRef::of)
                        })
                        .collect()
                })
            })
            .await
    }

    /// Resolves once no removal of copies is under way. A move asked for anew
    /// plans its copies then, and so finds none of those that the move before
    /// it made, nor a folder that is about to go.
    pub async fn copies_removed(&self) {
        self.database.facts.copy_removals().done().await;
    }

    /// The copies that earlier runs of the move `download` recorded, by path,
    /// held for this run to go on with. None when no run recorded any.
    pub async fn made_copies(
        &self,
        download: DownloadId,
    ) -> Result<Option<(CopiesWriting, Vec<MadeCopy>)>, DbError> {
        let writing = BytesWriting::of(&self.database).await;
        self.database
            .call(move |inner| {
                inner.access.with_writer(|writer, call| {
                    let made = coven_database_base::transaction_constants::read_with_constants(
                        writer,
                        call,
                        || folder_copies::made(writer, download),
                    )?;
                    if made.is_empty() {
                        return Ok(None);
                    }
                    let held = CopiesWriting::hold(
                        inner,
                        made.iter().map(|copy| &copy.copy.path),
                        writing,
                    )?;
                    Ok(Some((held, made)))
                })
            })
            .await
    }

    /// Record `copies`, which the move `download` writes, before any of their
    /// folders or bytes exist, so a crash leaves nothing unrecorded, and hold
    /// them for this run. None when the app no longer asks for the move. A
    /// path another copy is recorded at is `CopyPathTaken`.
    pub async fn record_copies(
        &self,
        download: DownloadId,
        copies: Vec<FolderCopy>,
    ) -> Result<Option<CopiesWriting>, DbError> {
        let writing = BytesWriting::of(&self.database).await;
        self.database
            .call(move |inner| {
                inner.access.with_writer(|writer, _| {
                    let recorded = writer.transaction(|db: &StoreSql| {
                        if !file_downloads::asked(db, download)? {
                            return Ok(false);
                        }
                        folder_copies::record(db, download, &copies)?;
                        Ok::<_, DbError>(true)
                    })?;
                    if !recorded {
                        return Ok(None);
                    }
                    CopiesWriting::hold(inner, copies.iter().map(|copy| &copy.path), writing)
                        .map(Some)
                })
            })
            .await
    }

    /// The move's own mkdir made `folder`: it is the move's to remove, once
    /// empty. A folder that was there already is never marked.
    pub async fn made_folder(&self, folder: PathBuf) -> Result<(), DbError> {
        self.database.change_copies(move |db| folder_copies::made_folder(db, &folder)).await
    }

    /// The copy for `path` is whole and synced under its temporary name, with
    /// the size and modification time `observed` read, over the bytes `hashes`
    /// names. Its move renames it to `path` next.
    pub async fn place_copy(
        &self,
        path: PathBuf,
        observed: ObservedFile,
        hashes: FileHashes,
    ) -> Result<(), DbError> {
        self.database
            .change_copies(move |db| folder_copies::place(db, &path, &observed, &hashes))
            .await
    }

    /// The placed copy isn't at `path`: its move writes it again, from what its
    /// temporary name still has.
    pub async fn write_copy_again(&self, path: PathBuf) -> Result<(), DbError> {
        self.database.change_copies(move |db| folder_copies::write_again(db, &path)).await
    }
}

impl StoreDatabase {
    async fn change_copies(
        &self,
        change: impl FnOnce(&StoreSql) -> Result<(), DbError> + Send + 'static,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| writer.transaction(|db: &StoreSql| change(db)))
        })
        .await
    }
}

/// The copies one run of a move is writing, which no removal takes while it
/// is held or a step it runs is under way. Once both end, the copies of a move
/// that the app still asks for stay for its next run, and the next write
/// removes the others.
pub struct CopiesWriting {
    held: Arc<Held>,
}

struct Held {
    // The paths go before the store the writing holds can close.
    _paths: folder_copies::CopiesHeld,
    _writing: BytesWriting,
}

impl CopiesWriting {
    /// Hold the copies at `paths`. The caller is under the writer, so no
    /// write's removal runs between the records it read and the hold.
    fn hold<'p>(
        inner: &DatabaseInner,
        paths: impl Iterator<Item = &'p PathBuf>,
        writing: BytesWriting,
    ) -> Result<Self, DbError> {
        let paths = paths
            .map(|path: &PathBuf| folder_copies::text(Path::new(path)).map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            held: Arc::new(Held { _paths: inner.facts.hold_copies(paths), _writing: writing }),
        })
    }

    /// Run `work`, a step of the move named `operation` that makes a name in
    /// the person's folder, as its own task, holding the move's copies, so
    /// it runs to its end with its record though the run is dropped
    /// meanwhile: until it ends, no write's removal takes the move's copies,
    /// and closing the store waits for it (§17.3). Its panic comes back to a
    /// caller still waiting, and goes to `bugs` once none is (E15).
    pub async fn run_step<T: Send + 'static, E: CarriesBug + Send + 'static>(
        &self,
        operation: &'static str,
        bugs: BugSinkRef,
        work: impl std::future::Future<Output = Result<T, E>> + Send + 'static,
    ) -> Result<Result<T, E>, TaskFailed> {
        let held = self.held.clone();
        let stepped = coven_foundation::task::spawn_completing(operation, bugs, async move {
            // Declared first, so it goes last as a panic unwinds the work.
            let held = held;
            // A value comes back with the hold, so whatever it keeps open,
            // such as a copy's file, closes before the hold goes, also when
            // no caller waits for it any more.
            work.await.map(|value| (value, held))
        })
        .await?;
        Ok(stepped.map(|(value, _held)| value))
    }
}

#[cfg(test)]
#[path = "file_database_copies_tests.rs"]
pub(crate) mod tests;
