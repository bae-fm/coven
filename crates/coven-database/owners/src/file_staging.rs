//! Staging files before the write that puts them in rows (§17.2): async
//! sources are consumed without holding SQLite or a blocking worker. On the
//! computer that keeps the store, a staging then makes each file's object in
//! the store's folder (§20.3).

use super::{finish_blocking, DatabaseInner, StoreDatabase};
use coven_database_base::file_hashes::FileHasher;
use coven_database_base::file_location::{FileLocation, FileLocationKey};
use coven_database_base::write_batch::{BatchFile, BatchSource};
use coven_database_base::{keeping, DbError, FileSource, Place, WriteBatch};
use coven_database_domains::files::file_queue::StagedSource;
use coven_database_domains::files::file_removals::{self, OwnedFile};
use coven_database_transactions::local::file_write::{StagedBytes, StagedFile};
use coven_database_transactions::StagedFiles;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::files::{FileName, FlushBatch, Flushed, StagedName, WriterFolder};
use coven_foundation::id_source::FileId;
use coven_foundation::locks::read_unpoisoned;
use coven_foundation::task::blocking_completing;
use coven_kept_objects::{make_objects, NewObject, NewObjectSource};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock};
use tokio::sync::OwnedRwLockReadGuard;

impl StoreDatabase {
    /// Stage files for a later write (§17.2): `stage` names each file's
    /// namespace and place and returns what that write's SQL needs, such as
    /// the ids staging gave them. App bytes are streamed to coven's own
    /// copies, each synced, and flushed, before this returns; a user's
    /// original stays where it is. On the computer that keeps the store, each
    /// file's object is made in the store's folder too, durable before this
    /// returns (§20.3). Close waits for that, and for its cleanup if it fails
    /// or is cancelled. The result holds nothing close waits for. A write
    /// takes it with `put_staged`.
    pub async fn stage_files<F, T, E>(&self, stage: F) -> Result<StagedFiles<T>, E>
    where
        F: FnOnce(&mut WriteBatch<'_>) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: coven_database_base::WriteFailure + Send + 'static,
    {
        let lease = self.writer.file_tasks.clone().read_owned().await;
        let database = self.inner.clone();
        let (staging, value) = finish_blocking(
            blocking_completing(
                "stage files",
                self.bugs.clone(),
                coven_database_base::commit_task::bind(move || {
                    FileStaging::new(database, lease, stage)
                }),
            )
            .await,
        )?;
        let (staging, flushed) =
            staging.write().await.map_err(|failed| E::from(DbError::from(failed)))?;
        match flushed {
            Ok(_flushed) => Ok(staging.into_staged(value)),
            // A failed copy or flush removes what the staging wrote.
            // The discard's result is the call's failure, so a bug it
            // carries reaches the sink too once no caller waits.
            Err(error) => finish_blocking(
                blocking_completing(
                    "discard staged files",
                    self.bugs.clone(),
                    coven_database_base::commit_task::bind(move || {
                        Err::<std::convert::Infallible, E>(staging.discard::<E>(error))
                    }),
                )
                .await,
            )
            .map(|never| match never {}),
        }
    }
}

/// App bytes still to write to coven's copy of them, and where their file is
/// to be.
struct StagingSource {
    copy: StagingCopy,
    source: FileSource,
}

/// Where a staged copy is to be and what it is for, apart from its bytes.
struct StagingCopy {
    /// The file's position in the batch.
    position: usize,
    namespace: String,
    id: FileId,
    name: StagedName,
    place: Place,
}

type StagingReader = std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>>;

/// Sources in the order the batch put them: the copies of bytes the app
/// holds, then the stream that ends them, if the batch has one.
struct Run {
    bytes: Vec<(StagingCopy, Vec<u8>)>,
    stream: Option<(StagingCopy, StagingReader)>,
}

impl StagingCopy {
    /// The copy as staged, once its `size` bytes were written and hashed.
    fn staged(self, size: u64, hash: FileHasher) -> StagedFile {
        StagedFile {
            id: self.id,
            namespace: self.namespace,
            size,
            hashes: hash.finish(),
            bytes: StagedBytes::Here { source: StagedSource::Copy(self.name), place: self.place },
        }
    }
}

pub(super) struct FileStaging {
    database: Arc<RwLock<Option<DatabaseInner>>>,
    /// The names the store reserves, these among them until they go.
    reserved: Arc<coven_database_domains::files::reserved_names::ReservedNames>,
    // Close waits until publication or cancellation releases the reservation.
    lease: Option<OwnedRwLockReadGuard<()>>,
    names: Vec<OwnedFile>,
    sources: VecDeque<StagingSource>,
    /// The files staged so far, each by its position in the batch, which is
    /// the order in which the write takes them (§17.3).
    staged: BTreeMap<usize, StagedFile>,
    /// Where each file's object goes, when this computer keeps the store.
    objects: BTreeMap<FileId, FileLocation>,
}

/// What a staging's first transaction decided: the app bytes to copy, the
/// files whose bytes stay where they are, where each object goes when this
/// computer keeps the store, and the names recorded for removal.
#[derive(Default)]
struct Chosen {
    names: Vec<OwnedFile>,
    sources: VecDeque<StagingSource>,
    /// The files whose bytes stay where they are, each by its position in the
    /// batch.
    staged: BTreeMap<usize, StagedFile>,
    objects: BTreeMap<FileId, FileLocation>,
}

impl FileStaging {
    pub(super) fn new<T, E: coven_database_base::WriteFailure>(
        database: Arc<RwLock<Option<DatabaseInner>>>,
        lease: OwnedRwLockReadGuard<()>,
        build: impl FnOnce(&mut WriteBatch<'_>) -> Result<T, E>,
    ) -> Result<(Self, T), E> {
        let (chosen, value, reserved) = {
            let slot = read_unpoisoned(&database);
            let inner = slot.as_ref().ok_or(DbError::StoreClosed)?;
            if let Some(error) = inner.access.observer.error() {
                return Err(DbError::from(error).into());
            }
            // A panic in the batch fails the staging with `DbError::Bug`, as
            // a refused batch fails it.
            let built = coven_foundation::task::caught_sync("stage files", || {
                let mut batch = WriteBatch::new(inner.ids.as_ref());
                let value = build(&mut batch)?;
                Ok::<_, E>((batch.into_files(), value))
            })
            .unwrap_or_else(|bug| Err(E::from(DbError::Bug(bug))));
            let prepared = inner.access.with_writer(|writer, call| {
                let prepared = built.and_then(|(files, value)| {
                    if files.is_empty() {
                        return Ok((Chosen::default(), value));
                    }
                    writer
                        .transaction(|db| {
                            let mut chosen = Chosen::default();
                            let keeping = keeping::keeping(db)?;
                            // The staging's own folder, which its copies'
                            // names name (Appendix C.3).
                            let folder = FileName::new(inner.ids.new_id().to_string())
                                .expect("UUID is a portable filename");
                            for (position, file) in files.into_iter().enumerate() {
                                let BatchFile { id, namespace, source, place } = file;
                                inner
                                    .access
                                    .write_schema
                                    .namespace_of(&namespace, source.provenance())?;
                                if keeping {
                                    let location =
                                        FileLocation::new(inner.access.device, inner.ids.as_ref())?;
                                    chosen.names.push(new_object(db, &location)?);
                                    chosen.objects.insert(id, location);
                                }
                                let source = match source {
                                    BatchSource::App(source) => source,
                                    BatchSource::User(prepared) => {
                                        let original = StagedFile {
                                            id,
                                            namespace,
                                            size: prepared.original.size,
                                            hashes: prepared.hashes,
                                            bytes: StagedBytes::Here {
                                                source: StagedSource::Original(prepared.original),
                                                place,
                                            },
                                        };
                                        chosen.staged.insert(position, original);
                                        continue;
                                    }
                                };
                                let copy = FileName::new(inner.ids.new_id().to_string())
                                    .expect("UUID is a portable filename");
                                let name = StagedName::new(&folder, &copy);
                                if !file_removals::record_unnamed(db, name.as_str())? {
                                    return Err(DbError::FileNameReused {
                                        name: name.as_str().to_owned(),
                                    });
                                }
                                chosen.names.push(OwnedFile::Staged(name.clone()));
                                chosen.sources.push_back(StagingSource {
                                    copy: StagingCopy { position, namespace, id, name, place },
                                    source,
                                });
                            }
                            Ok((chosen, value))
                        })
                        .map_err(E::from)
                });
                match prepared {
                    Ok((chosen, value)) => {
                        inner.staging.reserve(chosen.names.iter().cloned());
                        Ok::<_, E>(Ok((chosen, value)))
                    }
                    Err(error) => {
                        Ok(Err((error, inner.removing(super::released(writer, call, inner)))))
                    }
                }
            })?;
            // A refused batch's recorded names go once the writer is free.
            match prepared {
                Ok((chosen, value)) => (chosen, value, inner.staging.clone()),
                Err((error, (chosen, _copies))) => {
                    return inner.finish_removals(Err(error), chosen)
                }
            }
        };
        Ok((
            Self {
                reserved,
                database,
                lease: Some(lease),
                names: chosen.names,
                sources: chosen.sources,
                staged: chosen.staged,
                objects: chosen.objects,
            },
            value,
        ))
    }

    /// Write each app source to coven's copy of it in the staging's own
    /// folder, made with the first copy, each synced with a plain sync, then
    /// flush the batch: the folders and the drive's cache, once, so every
    /// copy is on the drive before the commit that records it
    /// (Appendix C.3). A failed flush fails the write. The bytes the app
    /// already holds are written in one blocking task per run of them; a
    /// stream's copy is created on the blocking pool and then read and
    /// written as the stream yields. Only the creation of a copy failing on
    /// the blocking pool ends the staging here: a panic in it, or the pool
    /// dropping it unstarted as its runtime shuts down. The staging went
    /// with it, and its drop released its names; their recorded removals
    /// take any bytes written before (E15).
    pub(super) async fn write(
        mut self,
    ) -> Result<(Self, Result<Flushed, DbError>), coven_foundation::task::TaskFailed> {
        let (bugs, mut batch) = {
            let slot = read_unpoisoned(&self.database);
            let inner = slot.as_ref().expect("staging holds close guard");
            let bugs = inner.access.directory.bugs().clone();
            let batch = FlushBatch::new(bugs.clone());
            #[cfg(any(test, feature = "test-utils"))]
            let batch = batch
                .with_hook(coven_foundation::locks::lock_unpoisoned(&inner.flush_hook).clone());
            (bugs, batch)
        };
        let mut folder = None;
        loop {
            let Run { bytes: run, stream } = self.next_run();
            if !run.is_empty() {
                // The staging guard goes with the task, so cancellation
                // cannot remove a name before this call creates its bytes.
                let held = folder.take();
                let (next, written) = coven_foundation::task::blocking_completing(
                    "stage copies",
                    bugs.clone(),
                    coven_database_base::commit_task::bind(move || {
                        let written = (|| -> Result<_, DbError> {
                            let held =
                                held_folder(&self.database, held, &run[0].0.name, &mut batch)?;
                            let mut staged = Vec::with_capacity(run.len());
                            for (copy, bytes) in run {
                                held.write_whole(&copy.name.copy(), &bytes, &mut batch)?;
                                let mut hash = FileHasher::new();
                                hash.update(&bytes);
                                let position = copy.position;
                                staged.push((position, copy.staged(bytes.len() as u64, hash)));
                            }
                            Ok((held, batch, staged))
                        })();
                        Ok::<_, std::convert::Infallible>((self, written))
                    }),
                )
                .await?
                .unwrap_or_else(|never| match never {});
                self = next;
                match written {
                    Ok((held, returned, staged)) => {
                        folder = Some(held);
                        batch = returned;
                        self.staged.extend(staged);
                    }
                    Err(error) => return Ok((self, Err(error))),
                }
            }
            let Some((copy, mut reader)) = stream else { break };
            // Creation owns the staging guard until it finishes. Cancellation
            // cannot remove a name before this blocking call creates its bytes.
            let file_name = copy.name.clone();
            let held = folder.take();
            let mut creating = batch;
            // The staging comes back with the writer, or with why it wasn't
            // made, so no error reaches the sink unread: a dropped caller's
            // staging releases its names as it drops.
            let (next, writer, returned) = coven_foundation::task::blocking_completing(
                "create a staged copy",
                bugs.clone(),
                coven_database_base::commit_task::bind(move || {
                    let writer = (|| -> Result<_, DbError> {
                        let held = held_folder(&self.database, held, &file_name, &mut creating)?;
                        let writer = held.create(&file_name.copy())?;
                        Ok((held, writer))
                    })();
                    Ok::<_, std::convert::Infallible>((self, writer, creating))
                }),
            )
            .await?
            .unwrap_or_else(|never| match never {});
            self = next;
            batch = returned;
            let writer = match writer {
                Ok((held, writer)) => {
                    folder = Some(held);
                    writer
                }
                Err(error) => return Ok((self, Err(error))),
            };
            let mut hash = FileHasher::new();
            let mut size = 0;
            let written = |bytes: &[u8]| {
                hash.update(bytes);
                size += bytes.len() as u64;
            };
            if let Err(error) = writer.write_from(&mut reader, written, &mut batch).await {
                return Ok((self, Err(error.into())));
            }
            let position = copy.position;
            self.staged.insert(position, copy.staged(size, hash));
        }
        match batch.flush().await {
            Ok(flushed) => self.store(bugs, flushed).await,
            Err(error) => Ok((self, Err(error.into()))),
        }
    }

    /// On the computer that keeps the store, make each file's object in the
    /// store's folder, durable when this returns (§20.3). Coven's copies of the
    /// app bytes have then served: their names go free, so the next removal
    /// takes them.
    async fn store(
        mut self,
        bugs: coven_foundation::task::BugSinkRef,
        flushed: Flushed,
    ) -> Result<(Self, Result<Flushed, DbError>), coven_foundation::task::TaskFailed> {
        if self.objects.is_empty() {
            return Ok((self, Ok(flushed)));
        }
        Ok(coven_foundation::task::blocking_completing(
            "store staged files",
            bugs,
            coven_database_base::commit_task::bind(move || {
                let stored = self.make_objects();
                Ok::<_, std::convert::Infallible>((self, stored.map(|()| flushed)))
            }),
        )
        .await?
        .unwrap_or_else(|never| match never {}))
    }

    fn make_objects(&mut self) -> Result<(), DbError> {
        let slot = read_unpoisoned(&self.database);
        let inner = slot.as_ref().expect("staging holds close guard");
        let access = &inner.access;
        let mut objects = Vec::with_capacity(self.staged.len());
        for file in self.staged.values() {
            let StagedBytes::Here { source, .. } = &file.bytes else { continue };
            let location = &self.objects[&file.id];
            objects.push(new_object_of(access, location, source, file.size, &file.hashes)?);
        }
        let damaged = make_objects(&access.storage, &inner.clock, inner.ids.as_ref(), &objects)?;
        if let Some(path) = damaged.first() {
            return Err(DbError::StorageFolder(
                format!("coven's copy of the bytes for {} changed", path.as_str()).into(),
            ));
        }
        for file in self.staged.values_mut() {
            let Some(location) = self.objects.remove(&file.id) else { continue };
            let StagedBytes::Here { source, .. } = &file.bytes else { continue };
            let original = match source {
                StagedSource::Original(original) => Some(original.clone()),
                StagedSource::Copy(_) => None,
            };
            file.bytes = StagedBytes::Stored { location, original };
        }
        let (copies, objects) = std::mem::take(&mut self.names)
            .into_iter()
            .partition::<Vec<_>, _>(|name| matches!(name, OwnedFile::Staged(_)));
        self.names = objects;
        inner.release_file_reservations(&copies);
        Ok(())
    }

    /// The sources up to the next stream, in order, as the bytes the app
    /// already holds, and that stream with its reader.
    fn next_run(&mut self) -> Run {
        let mut bytes = Vec::new();
        while let Some(StagingSource { copy, source }) = self.sources.pop_front() {
            match source {
                FileSource::Bytes(held) => bytes.push((copy, held)),
                FileSource::Stream(reader) => return Run { bytes, stream: Some((copy, reader)) },
            }
        }
        Run { bytes, stream: None }
    }

    /// Fail the staging with `error`: its names go free and the bytes it
    /// wrote are removed now, with any other released bytes, as a failed
    /// write's are; a removal that fails joins the error and keeps its
    /// record for the next write or open (Appendix C.3).
    pub(super) fn discard<E: coven_database_base::WriteFailure>(mut self, error: DbError) -> E {
        let database = self.database.clone();
        let slot = read_unpoisoned(&database);
        let inner = slot.as_ref().expect("staging holds close guard");
        inner.release_file_reservations(&self.names);
        self.names.clear();
        let chosen = inner.access.with_writer(|writer, call| {
            Ok::<_, DbError>(inner.removing(super::released(writer, call, inner)))
        });
        let failures = match chosen {
            Ok((chosen, _copies)) => inner.remove_chosen(chosen),
            Err(cleanup) => vec![cleanup],
        };
        let _lease = self.lease.take();
        if failures.is_empty() {
            E::from(error)
        } else {
            E::with_cleanup(E::from(error), failures)
        }
    }

    /// The staged files, with what the batch returned, for the write that
    /// puts them in rows. The names stay reserved until that write has
    /// decided or the files are dropped; the lease close waits for ends here.
    pub(super) fn into_staged<T>(mut self, value: T) -> StagedFiles<T> {
        let _lease = self.lease.take();
        StagedFiles::new(
            self.reserved.clone(),
            std::mem::take(&mut self.names),
            std::mem::take(&mut self.staged).into_values().collect(),
            value,
        )
    }
}

/// Record the object to make at `location` for removal, and return its name.
pub(crate) fn new_object(
    db: &coven_database_base::sqlite::StoreSql,
    location: &FileLocation,
) -> Result<OwnedFile, DbError> {
    let (uploader, object) = (location.uploader(), location.object());
    if !file_removals::record_unnamed_object(db, uploader, object)? {
        return Err(DbError::FileNameReused { name: object.0.to_string() });
    }
    Ok(OwnedFile::Stored { uploader, object })
}

/// The object to make at `location` in the folder of the store that `access`
/// has open, from `source`.
pub(crate) fn new_object_of<L>(
    access: &super::DatabaseAccess<L>,
    location: &FileLocation,
    source: &StagedSource,
    size: u64,
    hashes: &coven_database_base::file_hashes::FileHashes,
) -> Result<NewObject, DbError> {
    let source = match source {
        StagedSource::Original(original) => NewObjectSource::Original(original.clone()),
        StagedSource::Copy(name) => {
            NewObjectSource::Copy { file: access.directory.staged_file(name), size }
        }
    };
    let path = location.path(access.directory.id());
    Ok(NewObject::new(path, location.reference()?.key, hashes.chunks().to_vec(), source))
}

/// The staging's folder, which its copies are made in: `held` once the
/// staging has it, else made for `first`, its first copy, in the store
/// `database` holds open, for `batch` to flush with the copies.
fn held_folder(
    database: &RwLock<Option<DatabaseInner>>,
    held: Option<WriterFolder>,
    first: &StagedName,
    batch: &mut FlushBatch,
) -> Result<WriterFolder, DbError> {
    match held {
        Some(held) => Ok(held),
        None => {
            let slot = read_unpoisoned(database);
            let inner = slot.as_ref().expect("staging holds close guard");
            Ok(inner.access.directory.staging_folder(&first.folder(), batch)?)
        }
    }
}

impl Drop for FileStaging {
    fn drop(&mut self) {
        let Some(_lease) = self.lease.take() else {
            return;
        };
        self.reserved.release(&self.names);
    }
}

#[cfg(test)]
#[path = "file_staging_tests.rs"]
mod tests;
