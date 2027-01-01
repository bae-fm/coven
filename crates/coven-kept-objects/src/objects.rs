//! The objects of one open store's storage folder, and what this computer
//! finds wrong with the person's originals as it reads them.

use crate::findings::{Findings, OriginalProblemWatch, UnavailableObject};
use crate::object::{checked_chunk, encrypted_bytes, open_original};
use crate::plain::KeptFileReader;
use crate::{KeptObject, KeptObjectError};
use coven_crypto::FileKey;
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_foundation::files::{FileBudget, FileLease, KeptStorage, LeasePlace};
use coven_foundation::id_source::StoreId;
use coven_foundation::task::blocking_completing;
use std::sync::Arc;

/// How many objects one step of a check opens.
const CHECKED_TOGETHER: usize = 256;

/// The storage folder's objects, for each part of an open store that reads
/// them: the connection, the server and the computer's own reads. Cloning
/// shares the findings. The folder exists on disk only on the computer that
/// keeps the store.
#[derive(Clone)]
pub struct KeptObjects {
    storage: KeptStorage,
    /// The app's places for open files, which each open of an original takes.
    files: FileBudget,
    findings: Arc<Findings>,
}

impl std::fmt::Debug for KeptObjects {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptObjects").field("storage", &self.storage).finish_non_exhaustive()
    }
}

impl KeptObjects {
    /// The objects in `storage`, whose originals open in places of `files`,
    /// with nothing found yet.
    pub fn new(storage: KeptStorage, files: FileBudget) -> Self {
        Self { storage, files, findings: Arc::new(Findings::new()) }
    }

    /// The folder they are in, for the parts of the open store that write it.
    pub fn storage(&self) -> KeptStorage {
        self.storage.clone()
    }

    /// Run `work` on the blocking pool, to its end even when the caller stops
    /// waiting.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce(&Self) -> Result<T, KeptObjectError> + Send + 'static,
    ) -> Result<T, KeptObjectError> {
        let objects = self.clone();
        blocking_completing(operation, self.storage.bugs().clone(), move || work(&objects))
            .await
            .unwrap_or_else(|failed| Err(failed.into()))
    }

    /// The object at `path`, or `None` when there is none.
    pub async fn open(&self, path: &ObjectPath) -> Result<Option<KeptObject>, KeptObjectError> {
        let path = path.clone();
        self.run("open a stored object", move |objects| {
            objects.storage.with_files(|files| KeptObject::open(files, &path))
        })
        .await
    }

    /// The object at `path`, once the original that it is made from, if it is,
    /// has the size and modification time that its staging recorded.
    pub async fn open_available(
        &self,
        path: &ObjectPath,
    ) -> Result<Option<KeptObject>, KeptObjectError> {
        let Some(object) = self.open(path).await? else {
            return Ok(None);
        };
        if object.original().is_none() {
            return Ok(Some(object));
        }
        let lease = self.lease().await;
        self.run("check an original", move |objects| {
            objects.check_facts(&object, lease.place_blocking())?;
            Ok(Some(object))
        })
        .await
    }

    /// The next bytes of `object` from `start` on, at most up to `end`: as
    /// many as one read takes in, and at least one. For bytes made from an
    /// original, the read opens it, checks it, and closes it before it
    /// returns, so a slow receiver keeps no place.
    pub async fn read(
        &self,
        object: &Arc<KeptObject>,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>, KeptObjectError> {
        let object = object.clone();
        let lease = match object.original() {
            Some(_) => Some(self.lease().await),
            None => None,
        };
        self.run("read a stored object", move |objects| match lease {
            Some(lease) => {
                let original = objects.original(&object, lease.place_blocking())?;
                let mut checked = Vec::new();
                let bytes = encrypted_bytes(&object, &original, start, end, &mut checked);
                objects.found(&object, |findings| findings.checked_chunks(&object, checked))?;
                bytes
            }
            None => object.stored_bytes(start, end),
        })
        .await
    }

    /// The plaintext of the file at `path`, whose record gives `key`, for this
    /// computer's own reads, or `None` when there is no object. The reader
    /// keeps `place` until it drops.
    pub async fn open_file(
        &self,
        path: &ObjectPath,
        key: FileKey,
        place: LeasePlace,
    ) -> Result<Option<KeptFileReader>, KeptObjectError> {
        let Some(object) = self.open(path).await? else {
            return Ok(None);
        };
        self.run("open a stored file", move |objects| {
            KeptFileReader::open(objects.clone(), object, key, place).map(Some)
        })
        .await
    }

    /// Open the original of `object` in `place`, and record what its size and
    /// time show. Blocks.
    pub(crate) fn original(
        &self,
        object: &KeptObject,
        place: LeasePlace,
    ) -> Result<coven_foundation::files::FileReader, KeptObjectError> {
        let opened = open_original(object, place);
        let problem = opened.as_ref().err().and_then(KeptObjectError::original_problem);
        if opened.is_ok() || problem.is_some() {
            self.found(object, |findings| findings.checked_facts(object, problem))?;
        }
        opened
    }

    fn check_facts(&self, object: &KeptObject, place: LeasePlace) -> Result<(), KeptObjectError> {
        self.original(object, place).map(drop)
    }

    /// Record what a check of `object`'s original found. A delete that ran
    /// meanwhile has forgotten the object already, so a finding stays only
    /// while the object does.
    pub(crate) fn found(
        &self,
        object: &KeptObject,
        record: impl FnOnce(&Findings),
    ) -> Result<(), KeptObjectError> {
        record(&self.findings);
        if self.findings.has(object.path())
            && self.storage.with_files(|files| files.open(object.path().as_str()))?.is_none()
        {
            self.findings.forget(object.path());
        }
        Ok(())
    }

    /// Remove the object at `path`. An absent one is removed. The person's
    /// original stays where it is.
    pub async fn remove(&self, path: &ObjectPath) -> Result<(), KeptObjectError> {
        let path = path.clone();
        self.run("remove a stored object", move |objects| {
            objects.storage.with_files(|files| files.remove(path.as_str()))?;
            objects.findings.forget(&path);
            Ok(())
        })
        .await
    }

    /// The originals that this computer can't serve, by what opening, requests
    /// and reads found.
    pub fn unavailable(&self) -> Vec<UnavailableObject> {
        self.findings.unavailable()
    }

    /// A watch on that list.
    pub fn watch(&self) -> OriginalProblemWatch {
        self.findings.watch()
    }

    /// End each watch on that list, as the store closes.
    pub fn close(&self) {
        self.findings.close();
    }

    /// Check each listed original again: its size and time, and then the bytes
    /// of each chunk that failed.
    pub async fn check_unavailable(&self) -> Result<(), KeptObjectError> {
        for listed in self.unavailable() {
            let lease = self.lease().await;
            self.run("check an original again", move |objects| {
                let path = listed.object;
                settled(&path, objects.check_again(&path, &lease))
            })
            .await?;
        }
        Ok(())
    }

    fn check_again(&self, path: &ObjectPath, lease: &FileLease) -> Result<(), KeptObjectError> {
        let opened = self.storage.with_files(|files| KeptObject::open(files, path))?;
        let Some(object) = opened.filter(|object| object.original().is_some()) else {
            self.findings.forget(path);
            return Ok(());
        };
        let original = self.original(&object, lease.place_blocking())?;
        let header = object.header()?;
        for index in self.findings.failed_chunks(path) {
            let chunk = header.chunk(index).map_err(KeptObjectError::malformed)?;
            let mut checked = Vec::new();
            let read = checked_chunk(&object, &original, &chunk, &mut checked);
            self.found(&object, |findings| findings.checked_chunks(&object, checked))?;
            settled(path, read.map(drop))?;
        }
        Ok(())
    }

    /// Check the size and time of the original of each described file of
    /// `store`, as opening does in the background.
    pub async fn check_all(&self, store: StoreId) -> Result<(), KeptObjectError> {
        let root = ObjectPrefix::files(store).folder().to_owned();
        let devices = self.folder(root.clone()).await?;
        for device in devices.into_iter().filter(|entry| entry.folder) {
            let folder = format!("{root}/{}", device.name);
            let mut paths = Vec::new();
            for entry in self.folder(folder.clone()).await? {
                match ObjectPath::parse(&format!("{folder}/{}", entry.name)) {
                    Ok(path) if !entry.folder => paths.push(path),
                    _ => tracing::debug!(folder, name = entry.name, "this entry is no stored file"),
                }
            }
            for paths in paths.chunks(CHECKED_TOGETHER) {
                let paths = paths.to_vec();
                let lease = self.lease().await;
                self.run("check the originals of stored objects", move |objects| {
                    for path in paths {
                        settled(&path, objects.check_original(&path, &lease))?;
                    }
                    Ok(())
                })
                .await?;
            }
        }
        Ok(())
    }

    /// Check the size and time of the original of the object at `path`, if it
    /// has one. An object deleted since its folder was listed needs no check.
    fn check_original(&self, path: &ObjectPath, lease: &FileLease) -> Result<(), KeptObjectError> {
        match self.storage.with_files(|files| KeptObject::open(files, path))? {
            Some(object) if object.original().is_some() => {
                self.check_facts(&object, lease.place_blocking())
            }
            _ => Ok(()),
        }
    }

    async fn folder(
        &self,
        name: String,
    ) -> Result<Vec<coven_foundation::files::KeptEntry>, KeptObjectError> {
        self.run("list a folder of stored objects", move |objects| {
            Ok(objects.storage.with_files(|files| files.entries(&name))?)
        })
        .await
    }

    async fn lease(&self) -> FileLease {
        self.files.lease(1).await.expect("every budget has a place")
    }
}

/// What the check of the object at `path` leaves to its caller, which checks
/// more of them. An original's problem is on the list. Another failure of this
/// one object says nothing of the others, and is logged.
fn settled(path: &ObjectPath, checked: Result<(), KeptObjectError>) -> Result<(), KeptObjectError> {
    match checked {
        Err(error) if error.is_of_one_object() => {
            if error.original_problem().is_none() {
                tracing::warn!(path = path.as_str(), %error, "a stored object can't be read");
            }
            Ok(())
        }
        checked => checked,
    }
}

#[cfg(test)]
#[path = "objects_tests.rs"]
mod tests;
