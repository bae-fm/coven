//! Typed file read and upload failures shared with the application facade.

use coven_database::{DbError, LocalFileError};
use coven_foundation::{
    files::{CopyPathError, FileError, OriginalProblem, StoreLockError},
    id_source::{DeviceId, FileId},
};
use coven_storage::StorageError;
use std::path::PathBuf;

/// Reading a file failed with a cause the app can distinguish (E8).
#[derive(Debug, thiserror::Error)]
pub enum FileReadError {
    /// This file uses a newer coven format (Appendix C.2).
    #[error("an update is required to read this file")]
    UpdateRequired(coven_sync_base::RequiredUpdate),
    /// No storage capability is connected.
    #[error("no storage connected")]
    NoStorage,
    /// Storage confirms nothing at the path a stored file's record names:
    /// the provider lost it (§17.6). Nothing brings it back on its own.
    #[error("file {id}, uploaded by device {device:?}, is missing from storage")]
    Missing {
        /// The file's id.
        id: String,
        /// The device that uploaded it.
        device: DeviceId,
    },
    /// The file is its person's original on the computer that keeps the store,
    /// and that computer can't read it now (§20.3).
    #[error("the original of file {id} is unavailable on device {device:?}: {problem}")]
    OriginalUnavailable {
        /// The file's id.
        id: String,
        /// The device that staged it.
        device: DeviceId,
        /// What is wrong with the original.
        problem: OriginalProblem,
    },
    /// The file is only on one device, and nothing waits for it (§17.2). A read returns
    /// it only for a file on another device: this device keeps the bytes of every file
    /// whose record keeps it here (§17.7, §17.11).
    #[error("file {file} is only on device {device:?}")]
    DeviceOnly {
        /// The file.
        file: FileId,
        /// The device that has it.
        device: DeviceId,
    },
    /// A recorded original is absent.
    #[error("file {id} is missing at {}", path.display())]
    UserFileMissing {
        /// The file's id.
        id: String,
        /// Recorded original path.
        path: PathBuf,
    },
    /// An original changed after it was staged.
    #[error("file {id} changed at {}", path.display())]
    UserFileChanged {
        /// The file's id.
        id: String,
        /// Recorded original path.
        path: PathBuf,
    },
    /// Authentication, a chunk hash or the whole-file hash failed.
    #[error("file {id} failed its content check")]
    Integrity {
        /// The file's id.
        id: String,
        /// The authentication failure, when a chunk failed to open. A size,
        /// layout or hash disagreement has no cause beyond the comparison.
        #[source]
        cause: Option<std::sync::Arc<coven_crypto::CryptoError>>,
    },
    /// The requested range is outside the file.
    #[error("file {id} range {offset}..{end} exceeds {size}")]
    RangeOutOfBounds {
        /// The file's id.
        id: String,
        /// Requested start.
        offset: u64,
        /// Requested end, saturated on overflow.
        end: u64,
        /// Whole plaintext size.
        size: u64,
    },
    /// A database failure, retaining its cause.
    #[error(transparent)]
    Database(DbError),
    /// A disk failure, retaining its cause.
    #[error(transparent)]
    Disk(FileError),
    /// The store cannot be retained while opening its file.
    #[error(transparent)]
    Lock(StoreLockError),
    /// A provider failure, retaining its classification and native cause.
    #[error(transparent)]
    Storage(StorageError),
    /// Recording what a read or an upload settled failed in sync's own
    /// work, as a retry wait the clock can't hold, keeping its cause; a
    /// failed read whose failure couldn't be recorded keeps both (§17.9).
    #[error(transparent)]
    Sync(Box<coven_sync_base::SyncError>),
    /// The read's work panicked: a bug, which the caller reports (E15).
    #[error(transparent)]
    Bug(#[from] coven_foundation::task::Bug),
}
impl From<FileError> for FileReadError {
    fn from(error: FileError) -> Self {
        match error {
            FileError::Bug(bug) => Self::Bug(bug),
            error => Self::Disk(error),
        }
    }
}
impl From<StoreLockError> for FileReadError {
    fn from(error: StoreLockError) -> Self {
        match error {
            StoreLockError::Bug(bug) => Self::Bug(bug),
            error => Self::Lock(error),
        }
    }
}
impl From<StorageError> for FileReadError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Bug(bug) => Self::Bug(bug),
            error => Self::Storage(error),
        }
    }
}
impl coven_foundation::task::CarriesBug for FileReadError {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Bug(bug) => Some(bug),
            Self::Database(error) => error.bug(),
            Self::Disk(error) => error.bug(),
            Self::Lock(error) => error.bug(),
            Self::Storage(error) => error.bug(),
            Self::Sync(error) => error.bug(),
            _ => None,
        }
    }
}
impl From<coven_foundation::files::WriterError> for FileReadError {
    fn from(error: coven_foundation::files::WriterError) -> Self {
        match error {
            coven_foundation::files::WriterError::Lock(error) => error.into(),
            coven_foundation::files::WriterError::File(error) => error.into(),
        }
    }
}

/// A database or provider failure as itself; any other of sync's own
/// failures kept whole.
impl From<coven_sync_base::SyncError> for FileReadError {
    fn from(error: coven_sync_base::SyncError) -> Self {
        match error {
            coven_sync_base::SyncError::Database(error) => error.into(),
            coven_sync_base::SyncError::Storage(error) => error.into(),
            coven_sync_base::SyncError::Bug(bug) => Self::Bug(bug),
            error => Self::Sync(Box::new(error)),
        }
    }
}
impl From<DbError> for FileReadError {
    fn from(error: DbError) -> Self {
        match error {
            DbError::Disk(error) => Self::Disk(error),
            DbError::Lock(error) => Self::Lock(error),
            DbError::Bug(bug) => Self::Bug(bug),
            error => Self::Database(error),
        }
    }
}
impl FileReadError {
    /// A request for the stored bytes of `file`, at `location`, failed with
    /// `error`.
    pub(crate) fn of_stored(
        file: &coven_database::FileRef,
        location: &coven_database::FileLocation,
        error: StorageError,
    ) -> Self {
        match error.failure() {
            coven_storage::StorageFailure::Original(problem) => Self::OriginalUnavailable {
                id: file.id().to_string(),
                device: location.uploader(),
                problem,
            },
            _ => error.into(),
        }
    }

    /// A chunk of file `id` that did not seal or open. An authentication
    /// failure keeps its crypto error. A chunk length outside the header's
    /// layout is the layout's disagreement, which the comparison states.
    pub(crate) fn chunk(id: String, error: coven_format::file::FileError) -> Self {
        Self::Integrity {
            id,
            cause: match error {
                coven_format::file::FileError::Crypto(error) => Some(std::sync::Arc::new(error)),
                coven_format::file::FileError::Format(_) => None,
            },
        }
    }
}
impl From<LocalFileError> for FileReadError {
    fn from(error: LocalFileError) -> Self {
        match error {
            LocalFileError::UserFileMissing { id, path } => Self::UserFileMissing { id, path },
            LocalFileError::UserFileChanged { id, path } => Self::UserFileChanged { id, path },
            LocalFileError::Integrity { id } => Self::Integrity { id, cause: None },
            LocalFileError::RangeOutOfBounds { id, offset, end, size } => {
                Self::RangeOutOfBounds { id, offset, end, size }
            }
            LocalFileError::Database(error) => error.into(),
            LocalFileError::Disk(error) => Self::Disk(error),
            LocalFileError::Lock(error) => Self::Lock(error),
            LocalFileError::Bug(bug) => Self::Bug(bug),
        }
    }
}

/// A file transfer retains its typed cause and exact refusal. The pending
/// record keeps the category before the app-facing error merges content checks.
#[derive(Debug, thiserror::Error)]
pub(crate) enum TransferError {
    /// Content or immutable identity verification failed.
    #[error("file transfer was refused: {0:?}")]
    Refused(coven_sync_base::Refusal),
    /// Reading, storing or checking bytes failed.
    #[error(transparent)]
    File(#[from] FileReadError),
}

/// A download's run failed (§17.8), on one file or as a whole.
#[derive(Debug)]
pub(crate) struct FileFault {
    /// The file it failed on, when one file's work failed.
    pub(crate) file: Option<FileId>,
    pub(crate) error: DownloadError,
}

impl FileFault {
    pub(crate) fn of(file: Option<FileId>, error: impl Into<DownloadError>) -> Self {
        Self { file, error: error.into() }
    }
}

/// Why a download's run failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DownloadError {
    /// Reading, checking or keeping a file's bytes failed, or the write that
    /// finishes the download did.
    #[error(transparent)]
    Transfer(TransferError),
    /// A move can't write a copy where the app named it (§17.3).
    #[error(transparent)]
    Copy(CopyPathError),
}

impl<E: Into<TransferError>> From<E> for DownloadError {
    fn from(error: E) -> Self {
        Self::Transfer(error.into())
    }
}

impl From<CopyPathError> for DownloadError {
    fn from(error: CopyPathError) -> Self {
        Self::Copy(error)
    }
}

impl coven_foundation::task::CarriesBug for DownloadError {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Transfer(error) => error.bug(),
            Self::Copy(error) => error.bug(),
        }
    }
}

impl coven_foundation::task::CarriesBug for TransferError {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Refused(_) => None,
            Self::File(error) => error.bug(),
        }
    }
}

impl From<StorageError> for TransferError {
    fn from(error: StorageError) -> Self {
        Self::File(error.into())
    }
}
impl From<DbError> for TransferError {
    fn from(error: DbError) -> Self {
        Self::File(error.into())
    }
}
impl From<FileError> for TransferError {
    fn from(error: FileError) -> Self {
        Self::File(error.into())
    }
}
impl From<LocalFileError> for TransferError {
    fn from(error: LocalFileError) -> Self {
        Self::File(error.into())
    }
}

#[cfg(test)]
#[path = "file_error_tests.rs"]
mod tests;
