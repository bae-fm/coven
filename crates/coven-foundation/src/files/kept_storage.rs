//! The folder in a store's directory where a computer keeps the store's
//! storage (coven.md Appendix E.13): the file system's half of the promises
//! a provider makes. The provider above it decides what a file's bytes mean.
//!
//! - One process writes it, the one that holds the store's writer lock, which
//!   makes the folder's one writer (`StoreLock::kept_storage`). A write in
//!   progress keeps that lock taken until it ends.
//! - A name is never answered before it survives a power loss. A folder
//!   whose entries changed is flushed before the change's call returns; when
//!   that flush fails, the next call flushes it before it answers.
//! - A folder that is gone is never made again, and never reads as empty.

use super::lock::RegisteredLock;
use super::{atomic_file, FileError, FileReader, ObservationError, StoreDir, StoreDirAccess};
use crate::locks::lock_unpoisoned;
use crate::task::BugSinkRef;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::watch;

/// The folder's name in the store's directory.
pub(super) const KEPT_STORAGE: &str = "storage";

/// The folder in it where a file gets its bytes before it gets its name. No
/// caller's name starts with a dot at the top of the folder.
const STAGED: &str = ".coven-staged";

/// Why the folder gave no answer.
#[derive(Debug, thiserror::Error)]
pub enum KeptStorageError {
    /// The folder is gone. An empty one in its place would answer that no
    /// object exists, so nothing makes it again.
    #[error("the folder of the store's storage is missing: {}", .0.display())]
    Missing(PathBuf),
    /// The store closed, or it is open only for reading, so nothing may
    /// change the folder.
    #[error("the store is not open for writing, which its storage folder needs")]
    NotWriting,
    /// The change has its name, and flushing the folder that holds the name
    /// failed: a power loss may still undo the change. No call answers with
    /// it before a later flush succeeds.
    #[error("a change to the store's storage folder is not yet durable: {0}")]
    Unflushed(#[source] FileError),
    /// A stored file could not be opened or read.
    #[error(transparent)]
    Read(#[from] ObservationError),
    /// A file operation failed, and changed no name.
    #[error(transparent)]
    File(#[from] FileError),
}

/// What publishing a file under a name did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publication {
    /// The name has the file's bytes, and keeps them through a power loss.
    Published,
    /// Another file had the name, which it keeps. The published file is gone.
    Occupied,
}

/// One entry of a listed folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptEntry {
    /// Its name in the folder.
    pub name: String,
    /// Whether it is a folder.
    pub folder: bool,
}

/// The step of a change that a test's hook hears before the step runs.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeptStorageStep {
    /// Writing bytes into a file that has no published name.
    Write,
    /// Flushing those bytes.
    FlushFile,
    /// Giving the file its name.
    Name,
    /// Flushing the folders whose entries changed.
    FlushFolders,
}

/// A test's hook: it hears each step before the step runs, and an error it
/// returns fails the step.
#[cfg(any(test, feature = "test-utils"))]
pub type KeptStorageHook = Arc<dyn Fn(KeptStorageStep) -> io::Result<()> + Send + Sync>;

/// The folder of one store's storage, for a connection to read and write.
/// Each connection of the process that opened the store has one, over the
/// same folder. It exists on disk only once setup made it.
#[derive(Clone)]
pub struct KeptStorage(Arc<StorageFolder>);

/// What the connections of one process share of the folder. The store's
/// writer lock keeps it while the store is open.
pub(super) struct StorageFolder {
    path: PathBuf,
    /// The store's writer lock, which a write takes a hold on: closing the
    /// store releases it once each of them ends. None for a folder that only
    /// reads, which another process may be writing.
    writer: Option<Weak<RegisteredLock>>,
    changes: Mutex<Changes>,
    /// The bytes of what is in the folder, once a call measured it.
    size: watch::Sender<Option<u64>>,
    /// Where a bug in the store's work that nobody waits for goes (E15).
    bugs: BugSinkRef,
    #[cfg(any(test, feature = "test-utils"))]
    hook: Mutex<Option<KeptStorageHook>>,
}

/// What this process changed in the folder.
#[derive(Default)]
struct Changes {
    /// Whether a call has settled the folder since the lock was taken.
    settled: bool,
    /// The folders whose entries changed and may not survive a power loss.
    unflushed: BTreeSet<PathBuf>,
}

impl std::fmt::Debug for KeptStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptStorage").field("path", &self.0.path).finish_non_exhaustive()
    }
}

impl std::fmt::Debug for StorageFolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageFolder").field("path", &self.path).finish_non_exhaustive()
    }
}

impl StorageFolder {
    /// The folder of the store at `directory`, to write under `writer`, the
    /// store's writer lock, just taken: the first call settles the folder,
    /// since a crash may have cut the last writer. With no `writer`, the
    /// folder is read beside the process that may be writing it.
    pub(super) fn new(
        directory: &Path,
        writer: Option<Weak<RegisteredLock>>,
        bugs: BugSinkRef,
    ) -> Self {
        Self {
            path: directory.join(KEPT_STORAGE),
            writer,
            changes: Mutex::default(),
            size: watch::channel(None).0,
            bugs,
            #[cfg(any(test, feature = "test-utils"))]
            hook: Mutex::new(None),
        }
    }

    /// Take the folder in hand, once each change a writer of this process
    /// made survives a power loss.
    fn enter(&self) -> Result<KeptFiles<'_>, KeptStorageError> {
        let mut changes = lock_unpoisoned(&self.changes);
        let lock = match &self.writer {
            None => None,
            Some(writer) => {
                let lock = writer.upgrade().ok_or(KeptStorageError::NotWriting)?;
                if !changes.settled {
                    self.settle()?;
                    changes.settled = true;
                    changes.unflushed.clear();
                }
                self.flush(&mut changes.unflushed).map_err(KeptStorageError::File)?;
                Some(lock)
            }
        };
        Ok(KeptFiles { folder: self, changes, lock, looked_into: Cell::default() })
    }

    fn write_all_at(&self, file: &KeptFile, offset: u64, bytes: &[u8]) -> Result<(), FileError> {
        #[cfg(any(test, feature = "test-utils"))]
        self.before(KeptStorageStep::Write).map_err(|source| file.at(source))?;
        atomic_file::write_all_at(&file.file, offset, bytes).map_err(|source| file.at(source))
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn before(&self, step: KeptStorageStep) -> io::Result<()> {
        let hook = lock_unpoisoned(&self.hook).clone();
        hook.map_or(Ok(()), |hook| hook(step))
    }

    /// Delete the files that never got a name, then flush each folder and
    /// measure what is there.
    fn settle(&self) -> Result<(), KeptStorageError> {
        self.check_present()?;
        let staged = self.path.join(STAGED);
        match fs::remove_dir_all(&staged) {
            Err(source) if source.kind() != io::ErrorKind::NotFound => {
                return Err(FileError::at("delete unnamed files", &staged, source).into())
            }
            _ => {}
        }
        fs::create_dir(&staged)
            .map_err(|source| FileError::at("create the unnamed files' folder", &staged, source))?;
        let size = flush_tree(&self.path)?;
        self.size.send_replace(Some(size));
        Ok(())
    }

    /// Flush each of `folders`, and take out those flushed.
    fn flush(&self, folders: &mut BTreeSet<PathBuf>) -> Result<(), FileError> {
        #[cfg(any(test, feature = "test-utils"))]
        if !folders.is_empty() {
            self.before(KeptStorageStep::FlushFolders)
                .map_err(|source| FileError::at("flush a storage folder", &self.path, source))?;
        }
        while let Some(folder) = folders.first() {
            flush_folder(folder)?;
            folders.pop_first();
        }
        Ok(())
    }

    /// `Missing` when the folder is gone.
    fn check_present(&self) -> Result<(), KeptStorageError> {
        if atomic_file::exists("inspect the storage folder", &self.path)? {
            return Ok(());
        }
        self.emptied();
        Err(KeptStorageError::Missing(self.path.clone()))
    }

    /// The folder is gone, with each file in it.
    fn emptied(&self) {
        self.size.send_if_modified(|size| size.replace(0) != Some(0));
    }

    fn grew(&self, bytes: u64) {
        self.size.send_if_modified(|size| match size {
            Some(size) => {
                *size = size.saturating_add(bytes);
                bytes != 0
            }
            None => false,
        });
    }

    fn shrank(&self, bytes: u64) {
        self.size.send_if_modified(|size| match size {
            Some(size) => {
                *size = size.saturating_sub(bytes);
                bytes != 0
            }
            None => false,
        });
    }
}

impl KeptStorage {
    /// The folder of the store at `directory`, to read beside the process
    /// that may be writing it.
    pub fn reading(directory: &StoreDir) -> Self {
        Self::of(Arc::new(StorageFolder::new(&directory.path, None, directory.bugs().clone())))
    }

    /// `folder`, for one more connection.
    pub(super) fn of(folder: Arc<StorageFolder>) -> Self {
        Self(folder)
    }

    /// Make the folder, for a store whose setup keeps its storage on this
    /// computer. One that is there already stays as it is.
    pub fn create(&self) -> Result<(), KeptStorageError> {
        let mut changes = lock_unpoisoned(&self.0.changes);
        let writer = self.0.writer.as_ref().ok_or(KeptStorageError::NotWriting)?;
        let _lock = writer.upgrade().ok_or(KeptStorageError::NotWriting)?;
        super::creation::create_directory(&self.0.path)
            .map_err(|source| FileError::at("create the storage folder", &self.0.path, source))?;
        changes.settled = false;
        Ok(())
    }

    /// Delete the folder and what is in it, for a first setup that is undone,
    /// which nothing has read from yet. An absent folder is deleted.
    pub fn delete(&self) -> Result<(), KeptStorageError> {
        let mut changes = lock_unpoisoned(&self.0.changes);
        let writer = self.0.writer.as_ref().ok_or(KeptStorageError::NotWriting)?;
        let _lock = writer.upgrade().ok_or(KeptStorageError::NotWriting)?;
        match fs::remove_dir_all(&self.0.path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(source) => {
                let error = FileError::at("delete the storage folder", &self.0.path, source);
                return Err(error.into());
            }
        }
        *changes = Changes::default();
        self.0.emptied();
        Ok(flush_folder(atomic_file::parent(&self.0.path))?)
    }

    /// Run `work` with the folder in its hands, and return what it answers
    /// once that survives a power loss. A call waits here for the one before
    /// it. The first call since the store's writer lock was taken deletes
    /// the files that a crash left before they had a name, and flushes each
    /// folder. A call beside a writer in another process flushes the folders
    /// that `work` looked into, since the writer may not have flushed them
    /// yet. Blocks on the file system.
    pub fn with_files<T, E: From<KeptStorageError>>(
        &self,
        work: impl FnOnce(&mut KeptFiles<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut files = self.0.enter()?;
        let answer = work(&mut files)?;
        for folder in files.looked_into.take() {
            flush_folder(&folder).map_err(KeptStorageError::File)?;
        }
        Ok(answer)
    }

    /// Where a bug in work on the folder that nobody waits for goes (E15).
    pub fn bugs(&self) -> &BugSinkRef {
        &self.0.bugs
    }

    /// Write `bytes` into `file` from `offset` on.
    pub fn write_at(
        &self,
        file: &KeptFile,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), KeptStorageError> {
        if !file.counted {
            return Ok(self.0.write_all_at(file, offset, bytes)?);
        }
        let before = file.length()?;
        let written = self.0.write_all_at(file, offset, bytes);
        // A write that failed partway made the file longer too.
        match (written, file.length()) {
            (written, Ok(after)) => {
                self.0.grew(after.saturating_sub(before));
                Ok(written?)
            }
            (Ok(()), Err(length)) => Err(length.into()),
            (Err(write), Err(length)) => {
                Err(FileError::Cleanup { operation: Box::new(write), cleanup: Box::new(length) }
                    .into())
            }
        }
    }

    /// Cut `file` back to its first `length` bytes, which gives the disk back
    /// what a failed write took. A shorter file stays as it is.
    pub fn cut(&self, file: &KeptFile, length: u64) -> Result<(), KeptStorageError> {
        let before = file.length()?;
        if before > length {
            file.file.set_len(length).map_err(|source| file.at(source))?;
            if file.counted {
                self.0.shrank(before - length);
            }
        }
        Ok(())
    }

    /// Make the bytes written into `file` so far survive a power loss.
    pub fn flush_file(&self, file: &KeptFile) -> Result<(), KeptStorageError> {
        #[cfg(any(test, feature = "test-utils"))]
        self.0.before(KeptStorageStep::FlushFile).map_err(|source| file.at(source))?;
        Ok(file.file.sync_all().map_err(|source| file.at(source))?)
    }

    /// Make the bytes written into each of `files` so far survive a power
    /// loss, with one flush of the drive's cache for all of them.
    pub fn flush_files(&self, files: &[KeptFile]) -> Result<(), KeptStorageError> {
        let Some((last, others)) = files.split_last() else { return Ok(()) };
        for file in others {
            atomic_file::sync_file(&file.file).map_err(|source| file.at(source))?;
        }
        // The cache is the drive's, so flushing it for the last file covers
        // what the others handed to it.
        self.flush_file(last)
    }

    /// A view of the size of what is in the folder.
    pub fn size(&self) -> KeptStorageSize {
        KeptStorageSize { size: self.0.size.subscribe() }
    }

    /// Have `hook` hear each step of a change before the step runs.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_hook(&self, hook: Option<KeptStorageHook>) {
        *lock_unpoisoned(&self.0.hook) = hook;
    }

    /// The folder's path, for a test that looks at its files.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn path(&self) -> &Path {
        &self.0.path
    }
}

/// A host's view of the size in bytes of what is in the folder, which each
/// change sends as it ends.
pub struct KeptStorageSize {
    size: watch::Receiver<Option<u64>>,
}

impl KeptStorageSize {
    /// The size now, or `None` until a call has measured it. A later
    /// `changed` waits for a size after this one.
    pub fn bytes(&mut self) -> Option<u64> {
        *self.size.borrow_and_update()
    }

    /// Wait until the size differs from the one this view last returned, and
    /// return the new size: `None` once nothing uses the folder any more.
    pub async fn changed(&mut self) -> Option<u64> {
        self.size.changed().await.ok()?;
        self.bytes()
    }
}

/// Flush `folder` and each folder in it, and add up the sizes of the files.
fn flush_tree(folder: &Path) -> Result<u64, FileError> {
    let failed = |source| FileError::at("list a storage folder", folder, source);
    let mut size = 0u64;
    for entry in fs::read_dir(folder).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let metadata = entry.metadata().map_err(failed)?;
        size = size.saturating_add(if metadata.is_dir() {
            flush_tree(&entry.path())?
        } else {
            metadata.len()
        });
    }
    flush_folder(folder)?;
    Ok(size)
}

/// Make the entries of `folder` survive a power loss. Windows writes a
/// rename through as it happens, so there the function does nothing.
#[cfg_attr(not(unix), expect(unused_variables, reason = "Windows writes renames through"))]
fn flush_folder(folder: &Path) -> Result<(), FileError> {
    #[cfg(unix)]
    match atomic_file::sync_directory(folder) {
        Ok(()) => {}
        // Its entries are gone with it.
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(source) => return Err(FileError::at("flush a storage folder", folder, source)),
    }
    Ok(())
}

/// The folder in one call's hands: no other call reads or changes a name
/// until it drops. Names are relative to the folder, with `/` between their
/// parts.
pub struct KeptFiles<'a> {
    folder: &'a StorageFolder,
    changes: MutexGuard<'a, Changes>,
    /// The store's writer lock while this process writes.
    lock: Option<Arc<RegisteredLock>>,
    /// The folders a call beside another process's writer looked into, to
    /// flush before the call answers. None while this process writes.
    looked_into: Cell<BTreeSet<PathBuf>>,
}

impl KeptFiles<'_> {
    /// `Missing` when the storage folder is gone.
    pub fn check_present(&self) -> Result<(), KeptStorageError> {
        self.folder.check_present()
    }

    /// Open the file at `name`, or `None` when no file has the name and the
    /// folder is there. What the file holds stays readable after another
    /// file takes its name.
    pub fn open(&self, name: &str) -> Result<Option<FileReader>, KeptStorageError> {
        let path = self.path(name);
        self.looks_into(atomic_file::parent(&path));
        match FileReader::open(&path) {
            Ok(file) => Ok(Some(file)),
            Err(ObservationError::Missing(_)) => {
                self.folder.check_present()?;
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Each entry of the folder at `name`, in order of name: none when the
    /// folder at `name` is absent and the storage folder is there.
    pub fn entries(&self, name: &str) -> Result<Vec<KeptEntry>, KeptStorageError> {
        let path = self.path(name);
        self.looks_into(&path);
        let failed = |source| FileError::at("list a storage folder", &path, source);
        let listed = match fs::read_dir(&path) {
            Ok(listed) => listed,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.folder.check_present()?;
                return Ok(Vec::new());
            }
            Err(source) => return Err(failed(source).into()),
        };
        let mut entries = Vec::new();
        for entry in listed {
            let entry = entry.map_err(failed)?;
            let folder = entry.file_type().map_err(failed)?.is_dir();
            // Coven's names are ASCII, so another name is no file of coven's.
            match entry.file_name().into_string() {
                Ok(name) => entries.push(KeptEntry { name, folder }),
                Err(name) => {
                    tracing::debug!(folder = %path.display(), ?name, "skipped a file that is not coven's");
                }
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    /// Make an empty file with no published name, called `name` among such
    /// files. A crash leaves it for the next writer to delete.
    pub fn stage(&mut self, name: &str) -> Result<KeptFile, KeptStorageError> {
        self.make(self.folder.path.join(STAGED).join(name), false)
    }

    /// Make an empty file at `name`, which lasts until a caller publishes or
    /// removes it.
    pub fn create(&mut self, name: &str) -> Result<KeptFile, KeptStorageError> {
        self.check_writing()?;
        let path = self.path(name);
        self.make_folders(&path)?;
        let file = self.make(path, true)?;
        self.changed(&file.path);
        self.flush()?;
        Ok(file)
    }

    /// Open the file at `name` for writing, or `None` when no file has the
    /// name and the folder is there.
    pub fn reopen(&mut self, name: &str) -> Result<Option<KeptFile>, KeptStorageError> {
        let lock = self.lock.clone().ok_or(KeptStorageError::NotWriting)?;
        let path = self.path(name);
        match atomic_file::owned_options().read(true).open(&path) {
            Ok(file) => Ok(Some(KeptFile { file, path, counted: true, _lock: lock })),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.folder.check_present()?;
                Ok(None)
            }
            Err(source) => Err(FileError::at("open a stored file", &path, source).into()),
        }
    }

    /// Give `file`, whose bytes are flushed, the name `name` unless another
    /// file has it. The file system refuses an occupied name itself, in the
    /// call that gives the name.
    pub fn publish_new(
        &mut self,
        file: KeptFile,
        name: &str,
    ) -> Result<Publication, KeptStorageError> {
        let published = self.name_new(file, name)?;
        self.flush()?;
        Ok(published)
    }

    /// `publish_new` for each of `files` in turn, with one flush of the
    /// folders that name them. Returns what each did, in order. A failure
    /// leaves the files before it with their names.
    pub fn publish_all_new<'n>(
        &mut self,
        files: impl IntoIterator<Item = (KeptFile, &'n str)>,
    ) -> Result<Vec<Publication>, KeptStorageError> {
        let mut published = Vec::new();
        let mut files = files.into_iter();
        while let Some((file, name)) = files.next() {
            match self.name_new(file, name) {
                Ok(publication) => published.push(publication),
                Err(error) => {
                    // The next writer deletes a file that stays here.
                    for (file, _) in files {
                        if let Err(error) = file.discard() {
                            tracing::warn!(%error, "kept a file that got no name");
                        }
                    }
                    return Err(error);
                }
            }
        }
        self.flush()?;
        Ok(published)
    }

    fn name_new(&mut self, file: KeptFile, name: &str) -> Result<Publication, KeptStorageError> {
        let to = self.path(name);
        self.give_name(file, &to, 0, |file, to| atomic_file::rename_new(&file.path, to))
    }

    /// Put `file`, whose bytes are flushed, in the place of the file at
    /// `name`, in one step.
    pub fn publish_over(&mut self, file: KeptFile, name: &str) -> Result<(), KeptStorageError> {
        let to = self.path(name);
        let replaced = file_size(&to)?;
        self.give_name(file, &to, replaced, |file, to| {
            atomic_file::rename_over(&file.file, &file.path, to)
        })?;
        self.flush()
    }

    /// Remove the file at `name`. An absent one is removed.
    pub fn remove(&mut self, name: &str) -> Result<(), KeptStorageError> {
        self.check_writing()?;
        let path = self.path(name);
        let size = file_size(&path)?;
        self.changed(&path);
        match fs::remove_file(&path) {
            Ok(()) => self.folder.shrank(size),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.folder.check_present()?;
            }
            Err(source) => return Err(FileError::at("remove a stored file", &path, source).into()),
        }
        self.flush()
    }

    fn path(&self, name: &str) -> PathBuf {
        let mut path = self.folder.path.clone();
        path.extend(name.split('/'));
        path
    }

    fn check_writing(&self) -> Result<(), KeptStorageError> {
        match self.lock {
            Some(_) => Ok(()),
            None => Err(KeptStorageError::NotWriting),
        }
    }

    fn make(&self, path: PathBuf, counted: bool) -> Result<KeptFile, KeptStorageError> {
        let lock = self.lock.clone().ok_or(KeptStorageError::NotWriting)?;
        match atomic_file::owned_options().read(true).create_new(true).open(&path) {
            Ok(file) => Ok(KeptFile { file, path, counted, _lock: lock }),
            Err(source) => {
                if source.kind() == io::ErrorKind::NotFound {
                    self.folder.check_present()?;
                }
                Err(FileError::at("create a stored file", &path, source).into())
            }
        }
    }

    /// Give `file` the name `to` with `rename`, which takes the name from a
    /// file of `replaced` bytes. The folder that holds the name owes a flush.
    fn give_name(
        &mut self,
        file: KeptFile,
        to: &Path,
        replaced: u64,
        rename: impl Fn(&KeptFile, &Path) -> io::Result<()>,
    ) -> Result<Publication, KeptStorageError> {
        self.check_writing()?;
        let size = file.length()?;
        // Before the name is there, so a panic after it still leaves the
        // flush owed.
        self.changed(to);
        #[cfg(any(test, feature = "test-utils"))]
        if let Err(source) = self.folder.before(KeptStorageStep::Name) {
            return Err(file.failed(FileError::at("name a stored file", to, source)));
        }
        let mut named = rename(&file, to);
        if named.as_ref().is_err_and(|error| error.kind() == io::ErrorKind::NotFound) {
            if let Err(error) = self.make_folders(to) {
                return Err(match error {
                    KeptStorageError::File(error) => file.failed(error),
                    error => error,
                });
            }
            named = rename(&file, to);
        }
        match named {
            Ok(()) => {
                if !file.counted {
                    self.folder.grew(size);
                }
                self.folder.shrank(replaced);
                Ok(Publication::Published)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let counted = file.counted;
                fs::remove_file(&file.path)
                    .map_err(|source| FileError::at("delete a refused file", &file.path, source))?;
                if counted {
                    self.folder.shrank(size);
                }
                Ok(Publication::Occupied)
            }
            Err(source) => Err(file.failed(FileError::at("name a stored file", to, source))),
        }
    }

    /// Make each missing folder above `path`, inside the storage folder.
    fn make_folders(&mut self, path: &Path) -> Result<(), KeptStorageError> {
        let inside = path
            .parent()
            .and_then(|folder| folder.strip_prefix(&self.folder.path).ok())
            .expect("a stored file is inside the storage folder")
            .to_owned();
        let mut folder = self.folder.path.clone();
        for part in inside.components() {
            folder.push(part);
            match fs::create_dir(&folder) {
                Ok(()) => self.changed(&folder),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(source) => {
                    self.folder.check_present()?;
                    return Err(FileError::at("create a storage folder", &folder, source).into());
                }
            }
        }
        Ok(())
    }

    /// The entry `path` changes: the folder that holds it owes a flush.
    fn changed(&mut self, path: &Path) {
        self.changes.unflushed.insert(atomic_file::parent(path).to_owned());
    }

    /// Flush what this call changed, so the change survives a power loss.
    fn flush(&mut self) -> Result<(), KeptStorageError> {
        self.folder.flush(&mut self.changes.unflushed).map_err(KeptStorageError::Unflushed)
    }

    /// Owe a flush of `folder` and of those above it, up to the storage
    /// folder, when another process may be writing there.
    fn looks_into(&self, folder: &Path) {
        if self.lock.is_some() {
            return;
        }
        let mut looked_into = self.looked_into.take();
        for folder in folder.ancestors() {
            looked_into.insert(folder.to_owned());
            if folder == self.folder.path {
                break;
            }
        }
        self.looked_into.set(looked_into);
    }
}

impl crate::task::CarriesBug for KeptStorageError {
    fn bug(&self) -> Option<&crate::task::Bug> {
        match self {
            Self::Unflushed(error)
            | Self::File(error)
            | Self::Read(ObservationError::File(error)) => error.bug(),
            Self::Missing(_)
            | Self::NotWriting
            | Self::Read(ObservationError::Missing(_) | ObservationError::Changed(_)) => None,
        }
    }
}

/// The size of the file at `path`, and none for an absent one.
fn file_size(path: &Path) -> Result<u64, FileError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(source) => Err(FileError::at("inspect a stored file", path, source)),
    }
}

/// A file of the folder open for writing. It keeps the store's writer lock
/// taken until it drops.
pub struct KeptFile {
    file: fs::File,
    path: PathBuf,
    /// Whether the folder's size counts it: a file with no published name
    /// counts once it gets one.
    counted: bool,
    // Drops after the file closes.
    _lock: Arc<RegisteredLock>,
}

impl KeptFile {
    /// The file's size now.
    pub fn size(&self) -> Result<u64, KeptStorageError> {
        Ok(self.length()?)
    }

    fn length(&self) -> Result<u64, FileError> {
        Ok(self.file.metadata().map_err(|source| self.at(source))?.len())
    }

    /// End a file that no name will be given to: one with no published name
    /// is deleted, since no caller finds it again. Any other stays for its
    /// caller's next call.
    pub fn discard(self) -> Result<(), KeptStorageError> {
        Ok(self.delete_unnamed()?)
    }

    fn delete_unnamed(self) -> Result<(), FileError> {
        if self.counted {
            return Ok(());
        }
        fs::remove_file(&self.path)
            .map_err(|source| FileError::at("delete an unnamed file", &self.path, source))
    }

    /// Discard a file whose use failed with `error`.
    fn failed(self, error: FileError) -> KeptStorageError {
        match self.delete_unnamed() {
            Ok(()) => error.into(),
            Err(cleanup) => {
                FileError::Cleanup { operation: Box::new(error), cleanup: Box::new(cleanup) }.into()
            }
        }
    }

    fn at(&self, source: io::Error) -> FileError {
        FileError::at("write a stored file", &self.path, source)
    }
}

#[cfg(test)]
#[path = "kept_storage_tests.rs"]
mod tests;
