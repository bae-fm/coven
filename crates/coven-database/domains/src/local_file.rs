//! Resolve a file still on this device only to its one local byte source.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_foundation::files::StoreDirAccess;
use coven_foundation::task::{Bug, CarriesBug};
use coven_foundation::{
    files::{
        FileError, FileReader, LeasePlace, ObservationError, StagedName, StoreDir, StoreLockError,
        StoreReadLock, UserOriginal,
    },
    id_source::DeviceId,
};
use std::{path::PathBuf, sync::Arc};

/// A local file operation's typed failure.
#[derive(Debug, thiserror::Error)]
pub enum LocalFileError {
    /// The recorded original is absent.
    #[error("original {id} is missing at {}", path.display())]
    UserFileMissing {
        /// The file's id.
        id: String,
        /// Its recorded original path.
        path: PathBuf,
    },
    /// The recorded original's facts changed.
    #[error("original {id} changed at {}", path.display())]
    UserFileChanged {
        /// The file's id.
        id: String,
        /// Its recorded original path.
        path: PathBuf,
    },
    /// Bytes did not match the file's content or an owned copy disappeared.
    #[error("file {id} failed its content check")]
    Integrity {
        /// The file's id.
        id: String,
    },
    /// The requested range exceeds the file's size.
    #[error("file {id} range {offset}..{end} exceeds {size}")]
    RangeOutOfBounds {
        /// The file's id.
        id: String,
        /// The requested first byte.
        offset: u64,
        /// The requested exclusive end, saturated if addition overflows.
        end: u64,
        /// The file's whole size.
        size: u64,
    },
    /// Looking up the file failed.
    #[error(transparent)]
    Database(DbError),
    /// The filesystem failed.
    #[error(transparent)]
    Disk(FileError),
    /// The store cannot be retained while opening its file.
    #[error(transparent)]
    Lock(StoreLockError),
    /// Opening or reading the file panicked: a bug, which the caller reports
    /// (E15).
    #[error(transparent)]
    Bug(#[from] Bug),
}

impl From<DbError> for LocalFileError {
    fn from(error: DbError) -> Self {
        match error {
            DbError::Bug(bug) => Self::Bug(bug),
            error => Self::Database(error),
        }
    }
}

impl From<FileError> for LocalFileError {
    fn from(error: FileError) -> Self {
        match error {
            FileError::Bug(bug) => Self::Bug(bug),
            error => Self::Disk(error),
        }
    }
}

impl From<StoreLockError> for LocalFileError {
    fn from(error: StoreLockError) -> Self {
        match error {
            StoreLockError::Bug(bug) => Self::Bug(bug),
            error => Self::Lock(error),
        }
    }
}

impl LocalFileError {
    /// Whether this failure judges the bytes a source holds: missing, or
    /// changed from what its record says, rather than a failure to look.
    pub fn judges_bytes(&self) -> bool {
        matches!(
            self,
            Self::UserFileMissing { .. } | Self::UserFileChanged { .. } | Self::Integrity { .. }
        )
    }
}

impl CarriesBug for LocalFileError {
    fn bug(&self) -> Option<&Bug> {
        match self {
            Self::Bug(bug) => Some(bug),
            Self::Database(error) => error.bug(),
            Self::Disk(error) => error.bug(),
            Self::Lock(error) => error.bug(),
            _ => None,
        }
    }
}

/// An open local file checked against its recorded facts. Retaining it keeps
/// the opened bytes readable across its upload completing and file
/// unlinking, and prevents store deletion until its reads and handles have
/// finished. It holds its place of the app's budget until then (§17.3).
pub struct LocalFileStream {
    file: Arc<LocalFileReader>,
    /// Where a panic in a read its caller stopped waiting for goes (E15).
    bugs: coven_foundation::task::BugSinkRef,
}

struct LocalFileReader {
    // An original's reader holds its own place.
    reader: FileReader,
    // Coven's copy holds the stream's place here, which goes back after the
    // open file closes.
    _place: Option<LeasePlace>,
    // Drop the open file before allowing deletion, even on a cancelled read.
    _lock: StoreReadLock,
    id: String,
    original: Option<PathBuf>,
}

impl LocalFileStream {
    /// The complete plaintext byte count.
    pub fn plaintext_size(&self) -> u64 {
        self.file.plaintext_size()
    }

    /// Read a positioned range on a blocking worker, retaining this open
    /// handle. A caller that stops waiting leaves the read to finish, and
    /// its panic goes to the store's bug sink (E15).
    pub async fn read_at(&self, offset: u64, len: u64) -> Result<Vec<u8>, LocalFileError> {
        let file = self.file.clone();
        coven_foundation::task::blocking_completing(
            "read the local file",
            self.bugs.clone(),
            move || file.read_at(offset, len),
        )
        .await
        .map_err(FileError::from)?
    }

    /// Read a complete plaintext chunk and compare its first-read hash before
    /// returning any bytes to an encryptor. Metadata checks alone cannot detect
    /// a same-size overwrite whose modification time was restored.
    pub async fn read_verified_at(
        &self,
        offset: u64,
        len: u64,
        expected: coven_crypto::ContentHash,
    ) -> Result<Vec<u8>, LocalFileError> {
        let bytes = self.read_at(offset, len).await?;
        let mut hash = coven_crypto::ContentHasher::new();
        hash.update(&bytes);
        if hash.finish() != expected {
            return Err(changed(&self.file.id, self.file.original.as_ref()));
        }
        Ok(bytes)
    }
}

impl LocalFileReader {
    fn plaintext_size(&self) -> u64 {
        self.reader.size()
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "a size past the target integer is TooLarge, which names the field and size"
    )]
    fn read_at(&self, offset: u64, len: u64) -> Result<Vec<u8>, LocalFileError> {
        let end = offset.saturating_add(len);
        if offset.checked_add(len).is_none() || end > self.reader.size() {
            return Err(LocalFileError::RangeOutOfBounds {
                id: self.id.clone(),
                offset,
                end,
                size: self.reader.size(),
            });
        }
        let length = usize::try_from(len).map_err(|_| DbError::TooLarge {
            field: "file range",
            actual: len,
            maximum: usize::MAX as u64,
        })?;
        self.reader
            .read_at(offset, length)
            .map_err(|error| observation(error, &self.id, self.original.is_some()))
    }
}

/// What a read of a file here finds in one committed state: its bytes here
/// while its record keeps it on this device only, or else that record, or
/// no record (§17.7).
#[derive(Debug)]
pub enum Located<T> {
    /// The record keeps the file on this device only: its bytes here.
    Here(T),
    /// The record as the read found it, which doesn't keep the file on this
    /// device only: the file is stored, its bytes in the cache or storage,
    /// or it is on another device only. A file whose upload this device
    /// finished since a reference to it was taken is stored.
    Elsewhere(crate::FileRef),
    /// This device has no record of the file.
    Gone,
}

impl<T> Located<T> {
    /// The bytes here, or what the read found instead.
    pub fn here<U>(self) -> Result<T, Located<U>> {
        match self {
            Self::Here(here) => Ok(here),
            Self::Elsewhere(record) => Err(Located::Elsewhere(record)),
            Self::Gone => Err(Located::Gone),
        }
    }
}

/// Where the bytes of `file` are while its record, as this read finds it,
/// keeps it on this device only: the user's original, or coven's copy.
/// This device keeps them while a record puts the file here (§17.11,
/// ResetBytes `reset_finds_bytes`), so such a record with none is a bug.
/// Reads only the database.
pub fn device_only_source(
    db: &StoreSql,
    device: DeviceId,
    file: coven_foundation::id_source::FileId,
) -> Result<Located<LocalSource>, DbError> {
    let record = match super::read(db, file) {
        Ok(record) => record,
        Err(DbError::FileAbsent { .. }) => return Ok(Located::Gone),
        Err(error) => return Err(error),
    };
    if record.place() != (crate::FilePlace::DeviceOnly { device }) {
        return Ok(Located::Elsewhere(record));
    }
    file_source(db, file)?
        .map(Located::Here)
        .ok_or(DbError::Invariant { what: "a file on this device only has its bytes here" })
}

/// Where a file's bytes are on this device: the user's original, as
/// recorded, or coven's own copy.
pub enum LocalSource {
    /// The user's original at `path`, as recorded.
    /// The user's original at this path, with the modification time recorded.
    Original {
        /// The path.
        path: PathBuf,
        /// The modification time recorded for it.
        modified_at: std::time::SystemTime,
    },
    /// Coven's staged copy.
    Copy(StagedName),
}

/// Where this device keeps the bytes of `file`, whose record keeps it on
/// this device only: its original or coven's copy. Reads only the database.
fn file_source(
    db: &StoreSql,
    file: coven_foundation::id_source::FileId,
) -> Result<Option<LocalSource>, DbError> {
    if let Some(original) = coven_database_base::user_file::read(db, file)? {
        return Ok(Some(LocalSource::Original {
            path: original.path,
            modified_at: original.modified_at,
        }));
    }
    db.query("SELECT path FROM _coven_device_files WHERE file=?1", [file], |row| {
        row.get::<_, String>(0)
    })?
    .into_iter()
    .next()
    .map(|name| StagedName::parse(&name).map(LocalSource::Copy).ok_or(DbError::DamagedDatabase))
    .transpose()
}

/// The source an upload's entry fixed at staging; `None` once it is no
/// longer queued. Reads only the database.
pub fn queued_source(db: &StoreSql, upload: i64) -> Result<Option<LocalSource>, DbError> {
    let sources = db.query(
        "SELECT original,modified_at,copy FROM _coven_file_uploads WHERE id=?1",
        [upload],
        |row| {
            Ok((
                row.get::<_, Option<Vec<u8>>>(0)?,
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        },
    )?;
    let Some(source) = sources.into_iter().next() else {
        return Ok(None);
    };
    match source {
        (Some(path), Some(modified_at), None) => Ok(Some(LocalSource::Original {
            path: coven_database_base::user_file::decode_path(path)?,
            modified_at: coven_database_base::user_file::decode_time(&modified_at)?,
        })),
        (None, None, Some(name)) => {
            Ok(Some(LocalSource::Copy(StagedName::parse(&name).ok_or(DbError::DamagedDatabase)?)))
        }
        _ => Err(DbError::DamagedDatabase),
    }
}

/// Open a file's local source in `place`: it must still have the size, and
/// an original the modification time, recorded at staging. Reads then return
/// what's on disk; an upload checks each chunk it sends (§17.9). The stream
/// holds the place until its last read ends. Touches only the disk, never
/// the database. `id` names the file in its errors.
pub fn open_source(
    directory: &StoreDir,
    id: &str,
    size: u64,
    source: LocalSource,
    place: LeasePlace,
) -> Result<LocalFileStream, LocalFileError> {
    let id = id.to_owned();
    let lock = directory.lock_read_only()?;
    let (reader, original, place) = match source {
        LocalSource::Original { path, modified_at } => (
            UserOriginal::at(path.clone())
                .open_reader(place, size, modified_at)
                .map_err(|error| observation(error, &id, true))?,
            Some(path),
            None,
        ),
        LocalSource::Copy(name) => {
            (open_copy_reader(directory, &id, size, &name)?, None, Some(place))
        }
    };
    Ok(stream(directory, LocalFileReader { reader, _place: place, _lock: lock, id, original }))
}

/// Open coven's own copy of a file, which must have its size. No place is
/// held: the copy is coven's file, kept for a pin (§17.8).
pub fn open_copy(
    directory: &StoreDir,
    id: &str,
    size: u64,
    name: &StagedName,
) -> Result<LocalFileStream, LocalFileError> {
    let lock = directory.lock_read_only()?;
    let reader = open_copy_reader(directory, id, size, name)?;
    Ok(stream(
        directory,
        LocalFileReader { reader, _place: None, _lock: lock, id: id.to_owned(), original: None },
    ))
}

fn open_copy_reader(
    directory: &StoreDir,
    id: &str,
    size: u64,
    name: &StagedName,
) -> Result<FileReader, LocalFileError> {
    let reader =
        directory.staged_file(name).open_reader().map_err(|error| observation(error, id, false))?;
    // The stream's size is its open handle's, which must be the file's.
    if reader.size() != size {
        return Err(LocalFileError::Integrity { id: id.to_owned() });
    }
    Ok(reader)
}

fn stream(directory: &StoreDir, reader: LocalFileReader) -> LocalFileStream {
    LocalFileStream { file: Arc::new(reader), bugs: directory.bugs().clone() }
}

fn observation(error: ObservationError, id: &str, original: bool) -> LocalFileError {
    match (error, original) {
        (ObservationError::Missing(path), true) => {
            LocalFileError::UserFileMissing { id: id.into(), path }
        }
        (ObservationError::Changed(path), true) => {
            LocalFileError::UserFileChanged { id: id.into(), path }
        }
        (ObservationError::Missing(_) | ObservationError::Changed(_), false) => {
            LocalFileError::Integrity { id: id.into() }
        }
        (ObservationError::File(error), _) => error.into(),
    }
}

fn changed(id: &str, original: Option<&PathBuf>) -> LocalFileError {
    match original {
        Some(path) => LocalFileError::UserFileChanged { id: id.into(), path: path.clone() },
        None => LocalFileError::Integrity { id: id.into() },
    }
}

#[cfg(test)]
#[path = "local_file_tests.rs"]
mod tests;
