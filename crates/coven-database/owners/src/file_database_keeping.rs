//! The setup that makes this computer keep the store (§20.3): each file here
//! becomes stored in the store's own folder, in one write.

use super::{BytesWriting, DatabaseInner, FileDatabase};
use crate::database::file_staging::{new_object, new_object_of};
use coven_database_base::file_location::FileLocation;
use coven_database_base::DbError;
use coven_database_domains::files::file_removals::OwnedFile;
use coven_database_domains::files::reserved_names::ReservedNames;
use coven_database_transactions::local::file_write::{files_here, hashes_here, BytesHere};
use coven_foundation::id_source::FileId;
use coven_kept_objects::make_objects;
use std::collections::BTreeMap;
use std::sync::Arc;

/// How many files' chunk hashes are in memory together while their objects
/// are made.
const MADE_TOGETHER: usize = 32;

/// The objects this computer makes for its files before the write that names
/// them. Removals skip them until this drops.
struct Objects {
    /// Each object's location, by the bytes it is made from.
    locations: BTreeMap<BytesHere, FileLocation>,
    names: Vec<OwnedFile>,
    reserved: Arc<ReservedNames>,
    // Last, so that the names go free before the store may close.
    _writing: BytesWriting,
}

impl Drop for Objects {
    fn drop(&mut self) {
        self.reserved.release(&self.names);
    }
}

impl FileDatabase {
    /// Make this computer keep the store, whose storage folder is there
    /// (§20.3): make an object of each file on this device only in the
    /// folder, each recorded for removal first, and then store the files at
    /// them in the one write that records that this computer keeps the store.
    /// That write ends each queued upload, download, move and request to keep
    /// a file here; `subject` names an upload's pending record. A file staged while
    /// the objects were made gets its own before that write. An original is
    /// described as its staging recorded it, whatever became of it since; a
    /// file whose bytes in coven's own copy are gone or damaged gets a
    /// location with no object, and reads as lost. A call that is repeated
    /// finds nothing left to store.
    pub async fn keep_store<S: serde::Serialize + Send + 'static>(
        &self,
        subject: impl Fn(&FileLocation) -> S + Send + Sync + 'static,
    ) -> Result<(), DbError> {
        let writing = BytesWriting::of(&self.database).await;
        self.database
            .call(move |inner| {
                let mut objects = Objects {
                    locations: BTreeMap::new(),
                    names: Vec::new(),
                    reserved: inner.staging.clone(),
                    _writing: writing,
                };
                loop {
                    let files = inner.locate(&mut objects)?;
                    inner.make(&mut objects, &files)?;
                    let kept = inner.with_files("keep the store", |writer, call, files| {
                        coven_database_transactions::local::local_write::local_write(
                            writer,
                            call,
                            &inner.access.write_schema,
                            inner.access.device,
                            inner.clock.now(),
                            files,
                            |files| files.keep_store(&objects.locations, &subject),
                        )
                    })?;
                    if kept {
                        return Ok(());
                    }
                }
            })
            .await
    }
}

impl DatabaseInner {
    /// Give the bytes of each file on this device only that `objects` lacks a
    /// location, recorded for removal, and return those bytes with their
    /// files.
    fn locate(&self, objects: &mut Objects) -> Result<Vec<(BytesHere, Vec<FileId>)>, DbError> {
        self.access.with_writer(|writer, _| {
            let located = writer.transaction(|db| {
                files_here(db, self.access.device)?
                    .into_iter()
                    .filter(|(bytes, _)| !objects.locations.contains_key(bytes))
                    .map(|(bytes, files)| {
                        let location = FileLocation::new(self.access.device, self.ids.as_ref())?;
                        let name = new_object(db, &location)?;
                        Ok((bytes, files, location, name))
                    })
                    .collect::<Result<Vec<_>, DbError>>()
            })?;
            let mut files = Vec::with_capacity(located.len());
            for (bytes, over, location, name) in located {
                self.staging.reserve([name.clone()]);
                objects.names.push(name);
                objects.locations.insert(bytes.clone(), location);
                files.push((bytes, over));
            }
            Ok(files)
        })
    }

    /// Make the objects of `files` at their locations in `objects`. Bytes
    /// whose files all went meanwhile get none, and `objects` loses their
    /// location, whose removal record stays: a later file over equal bytes
    /// gets a location of its own.
    fn make(
        &self,
        objects: &mut Objects,
        files: &[(BytesHere, Vec<FileId>)],
    ) -> Result<(), DbError> {
        for together in files.chunks(MADE_TOGETHER) {
            let hashes = self.access.with_committed(|db, _| {
                together
                    .iter()
                    .map(|(bytes, files)| hashes_here(db, bytes, files))
                    .collect::<Result<Vec<_>, DbError>>()
            })?;
            let mut new = Vec::with_capacity(together.len());
            for ((bytes, _), hashes) in together.iter().zip(hashes) {
                let Some(hashes) = hashes else {
                    objects.locations.remove(bytes);
                    continue;
                };
                let location = &objects.locations[bytes];
                new.push(new_object_of(
                    &self.access,
                    location,
                    &bytes.source,
                    bytes.size,
                    &hashes,
                )?);
            }
            let damaged = make_objects(&self.access.storage, &self.clock, self.ids.as_ref(), &new)?;
            for path in damaged {
                tracing::warn!(
                    path = path.as_str(),
                    "a file's bytes here are gone or damaged, so the store has no object of it"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "file_database_keeping_tests.rs"]
mod tests;
