//! The records behind making cloud files device-only (§17.3): who may, the
//! copies a call writes into the person's folder, recorded before any of
//! their bytes exist, the write switching the call's files to them, and the
//! removal of what a failing call made.

use super::{BytesWriting, FileDatabase, StoreDatabase};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::files::folder_copies::{text, CopyDownload, CopyNames, FolderCopy};
use coven_database_domains::{FileRef};
use coven_database_transactions::{DeviceOnlyCopy};
use coven_foundation::task::{BugSinkRef, CarriesBug, TaskFailed};
use coven_foundation::{
    files::{Flushed, ObservedFile},
    id_source::FileId,
};
use sqlive::rusqlite::params;
use std::path::{Path, PathBuf};
use std::sync::Arc;

impl FileDatabase {
    /// List a reserved copy's path as downloading until the guard drops or
    /// the copy is placed. The view reads the file from the copy's record.
    pub fn downloading_copy(&self, copy: &FolderCopy) -> Result<CopyDownload, DbError> {
        self.database.facts.downloading_copy(text(&copy.path)?.to_owned())
    }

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

    /// Record the copies one call writes, before any of their folders or
    /// bytes exist (`StoreDatabase::record_copies`). A path another call is
    /// writing a copy at is `CopyPathTaken`; the returned reservation keeps
    /// the copies from other writes' removals while it is held.
    pub async fn record_copies(&self, copies: Vec<FolderCopy>) -> Result<CopyReservation, DbError> {
        self.database.record_copies(copies).await
    }

    /// The call's own mkdir made `folder`: it is the call's to remove, once
    /// empty. A folder that was there already is never marked.
    pub async fn made_folder(&self, folder: &Path) -> Result<(), DbError> {
        self.database.made_folder(folder).await
    }

    /// A copy is whole and synced at its path, renamed there from its
    /// temporary name, with the size and modification time `observed` read.
    pub async fn place_copy(&self, observed: &ObservedFile) -> Result<(), DbError> {
        self.database.place_copy(observed).await
    }

    /// The copies a call placed, ready for the write that switches their
    /// files to them (§17.3). It takes the flush of the batch the copies
    /// were written in: they are on the drive before the commit that records
    /// them (Appendix C.3).
    pub fn prepared_device_only(
        &self,
        mut reservation: CopyReservation,
        copies: Vec<DeviceOnlyCopy>,
        _flushed: Flushed,
    ) -> Result<PreparedDeviceOnly, DbError> {
        // The copies stay reserved, now for the prepared call, which holds
        // nothing close or a reopen waits for.
        let _writing = reservation.writing.take();
        let database = &self.database;
        Ok(PreparedDeviceOnly { database: database.clone(), reservation, copies })
    }

    /// Remove what a failing call made: the copies at `paths` it left
    /// unswitched, if they are as it left them, and the folders it made for
    /// them, if they are empty. A failed removal keeps its record, and the
    /// next open removes it.
    pub async fn abandon_copies(&self, paths: Vec<PathBuf>) -> Result<(), DbError> {
        let paths = paths
            .iter()
            .map(|path| text(path).map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        self.database.abandon_copies(paths).await
    }
}

impl StoreDatabase {
    /// Record the copies one call writes, before any of their folders or
    /// bytes exist, so a failure or a crash leaves nothing unrecorded. A path
    /// another call is writing a copy at is `CopyPathTaken`. While the
    /// returned reservation is held, no other write's removal takes the
    /// copies; once it drops without the call's switch, as when the call's
    /// future is dropped, the next write removes them (Appendix C.3). Until
    /// the copies are prepared or it drops, closing the store waits for it,
    /// and so does a reopen once the last handle drops.
    pub(crate) async fn record_copies(
        &self,
        copies: Vec<FolderCopy>,
    ) -> Result<CopyReservation, DbError> {
        let paths = copies
            .iter()
            .map(|copy| text(&copy.path).map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        let writing = BytesWriting::of(self).await;
        self.call(move |inner| {
            let names = inner.access.with_writer(|writer, _| {
                writer.transaction(|db: &StoreSql| {
                    for copy in &copies {
                        let path = text(&copy.path)?;
                        if db.execute(
                            "INSERT INTO _coven_copies(path,file,temporary,state)
                             VALUES(?1,?2,?3,'writing')
                             ON CONFLICT(path) DO NOTHING",
                            params![path, copy.file, text(&copy.temporary)?],
                        )? != 1
                        {
                            return Err(DbError::CopyPathTaken { path: copy.path.clone() });
                        }
                        for folder in &copy.folders {
                            db.execute(
                                "INSERT INTO _coven_copy_folders(folder,copy) VALUES(?1,?2)",
                                params![text(folder)?, path],
                            )?;
                        }
                    }
                    Ok(())
                })?;
                // Registered under the writer, so no write's removal
                // runs between the records and the registration.
                Ok::<_, DbError>(inner.facts.reserve_copies(paths))
            })?;
            Ok(CopyReservation { names: Arc::new(names), writing: Some(Arc::new(writing)) })
        })
        .await
    }

    /// The call's own mkdir made `folder`: it is the call's to remove, once
    /// empty. A folder that was there already is never marked.
    pub(crate) async fn made_folder(&self, folder: &Path) -> Result<(), DbError> {
        let folder = text(folder)?.to_owned();
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db: &StoreSql| {
                    db.execute("UPDATE _coven_copy_folders SET made=1 WHERE folder=?1", [&folder])?;
                    Ok(())
                })
            })
        })
        .await
    }

    /// A copy is whole and synced at its path, renamed there from its
    /// temporary name, with the size and modification time `observed` read.
    pub(crate) async fn place_copy(&self, observed: &ObservedFile) -> Result<(), DbError> {
        let path = text(observed.path())?.to_owned();
        let size = coven_database_base::sqlite::integer("file size", observed.size())?;
        let modified_at = coven_database_base::user_file::encode_time(observed.modified_at());
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db: &StoreSql| {
                    if db.execute(
                        "UPDATE _coven_copies SET state='placed',size=?2,modified_at=?3
                         WHERE path=?1 AND state='writing'",
                        params![path, size, modified_at],
                    )? != 1
                    {
                        return Err(DbError::Invariant {
                            what: "a copy placed is one its call is writing",
                        });
                    }
                    Ok(())
                })
            })
        })
        .await
    }

    /// Remove what a failing call made: the copies at `paths` it left
    /// unswitched, if they are as it left them, and the folders it made for
    /// them, if they are empty, once the writer is free. A failed removal
    /// keeps its record, and the next open removes it.
    pub(crate) async fn abandon_copies(&self, paths: Vec<String>) -> Result<(), DbError> {
        self.call(move |inner| {
            let chosen = inner.access.with_writer(|writer, call| {
                Ok::<_, DbError>(coven_database_domains::files::file_removals::choose_copies(
                    writer, call, &paths,
                ))
            })?;
            inner.finish_removals(Ok::<_, DbError>(()), chosen)
        })
        .await
    }
}

/// Cloud files downloaded to copies in the person's folder, ready for one
/// write to make them device-only here (§17.3, E8). It holds nothing close
/// waits for. Committed by no write, its copies stay reserved while it is
/// held, and the next write or open removes them once it drops; `abandon`
/// removes them at once.
pub struct PreparedDeviceOnly {
    database: StoreDatabase,
    reservation: CopyReservation,
    copies: Vec<DeviceOnlyCopy>,
}

impl PreparedDeviceOnly {
    /// The copies' paths, as the store reserving them records them.
    pub(crate) fn paths(&self) -> Vec<String> {
        self.reservation.names.paths()
    }

    /// Switch these copies' files to them in the write `files`, which lets
    /// the reservation go once it has decided. Every copy must be reserved in
    /// that write's store (`PreparedElsewhere`).
    pub(crate) fn switch(
        mut self,
        files: &coven_database_transactions::local::file_write::FileWrite<'_>,
    ) -> Result<(), DbError> {
        files.make_prepared_device_only(&self.reservation.names, std::mem::take(&mut self.copies))
    }

    /// Remove the copies, and the folders made for them, now, instead of
    /// at the next write or open (§17.3). A failed removal keeps its record,
    /// and the next open removes it.
    pub async fn abandon(self) -> Result<(), DbError> {
        let paths = self.paths();
        let database = self.database.clone();
        drop(self);
        database.abandon_copies(paths).await
    }
}

impl std::fmt::Debug for PreparedDeviceOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedDeviceOnly")
            .field("copies", &self.copies.len())
            .finish_non_exhaustive()
    }
}

/// The copies one call to make files device-only is writing, which no other
/// write's removal takes while it is held or a step it runs is under way.
/// Once both end, whatever became of the call, the next write removes those
/// its switch didn't keep.
pub struct CopyReservation {
    // The names go before the store the writing holds can close.
    names: Arc<CopyNames>,
    /// Held while the copies are written, until they are prepared.
    writing: Option<Arc<BytesWriting>>,
}

impl CopyReservation {
    /// Run `work`, a step of the call named `operation` that makes a name in
    /// the person's folder, as its own task, holding the call's copies, so
    /// it runs to its end with its record though the call is dropped
    /// meanwhile: until it ends, no write's removal takes the call's copies,
    /// and closing the store waits for it (§17.3). Its panic comes back to a
    /// caller still waiting, and goes to `bugs` once none is (E15).
    pub async fn run_step<T: Send + 'static, E: CarriesBug + Send + 'static>(
        &self,
        operation: &'static str,
        bugs: BugSinkRef,
        work: impl std::future::Future<Output = Result<T, E>> + Send + 'static,
    ) -> Result<Result<T, E>, TaskFailed> {
        // The names go before the store the writing holds can close.
        let held = (self.names.clone(), self.writing.clone());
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

impl Drop for CopyReservation {
    fn drop(&mut self) {
        self.names.abandon();
    }
}

#[cfg(test)]
#[path = "file_database_copies_tests.rs"]
pub(crate) mod tests;
