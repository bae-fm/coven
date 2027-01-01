//! Observe a user's original without acquiring any ability to modify it.

use super::{FileError, FileReader, LeasePlace};
use std::{
    fs::Metadata,
    io,
    path::{Path, PathBuf},
    time::SystemTime,
};
use tokio::io::AsyncReadExt;

/// Facts captured while reading one original; validation never rereads its bytes.
#[derive(Debug)]
pub struct ObservedFile {
    path: PathBuf,
    metadata: Metadata,
    modified_at: SystemTime,
}

/// A missing or changed original is distinct from an operating-system failure.
#[derive(Debug, thiserror::Error)]
pub enum ObservationError {
    /// The original no longer exists.
    #[error("file is missing: {}", .0.display())]
    Missing(PathBuf),
    /// The file changed during or after the read.
    #[error("file changed: {}", .0.display())]
    Changed(PathBuf),
    /// The filesystem refused an operation.
    #[error(transparent)]
    File(#[from] FileError),
}

/// What is wrong with a user's original that coven makes a stored object from
/// (§20.3). Each can end: the person can plug the drive in again, or put the
/// file back as it was.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum OriginalProblem {
    /// No file is at its path.
    Missing,
    /// Its size, its modification time or a chunk's bytes differ from what its
    /// staging recorded.
    Changed,
    /// The operating system refuses coven the file.
    PermissionDenied,
    /// The disk failed in another way.
    Unreadable,
}

impl std::fmt::Display for OriginalProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Missing => "no file is at its path",
            Self::Changed => "the file changed after coven staged it",
            Self::PermissionDenied => "coven has no permission to read the file",
            Self::Unreadable => "the disk can't read the file",
        })
    }
}

impl From<&ObservationError> for OriginalProblem {
    fn from(error: &ObservationError) -> Self {
        match error {
            ObservationError::Missing(_) => Self::Missing,
            ObservationError::Changed(_) => Self::Changed,
            ObservationError::File(error)
                if error.io_kind() == Some(io::ErrorKind::PermissionDenied) =>
            {
                Self::PermissionDenied
            }
            ObservationError::File(_) => Self::Unreadable,
        }
    }
}

impl ObservationError {
    pub(super) fn at(operation: &'static str, path: &Path, error: io::Error) -> Self {
        if error.kind() == io::ErrorKind::NotFound {
            Self::Missing(path.to_owned())
        } else {
            FileError::at(operation, path, error).into()
        }
    }
}

impl ObservedFile {
    /// The original's path.
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Its size at the time of the read.
    pub fn size(&self) -> u64 {
        self.metadata.len()
    }
    /// Its modification time at the time of the read.
    pub fn modified_at(&self) -> SystemTime {
        self.modified_at
    }

    /// Refuse a missing, replaced or modified original without reading its bytes.
    pub fn validate(&self) -> Result<(), ObservationError> {
        let metadata = std::fs::metadata(&self.path)
            .map_err(|e| ObservationError::at("read original", &self.path, e))?;
        self.check(&metadata)
    }

    fn check(&self, metadata: &Metadata) -> Result<(), ObservationError> {
        let modified = metadata
            .modified()
            .map_err(|e| FileError::at("read modification time", &self.path, e))?;
        let mut same =
            metadata.is_file() && metadata.len() == self.size() && modified == self.modified_at;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            same &= metadata.dev() == self.metadata.dev()
                && metadata.ino() == self.metadata.ino()
                && metadata.ctime() == self.metadata.ctime()
                && metadata.ctime_nsec() == self.metadata.ctime_nsec();
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            same &= metadata.creation_time() == self.metadata.creation_time();
        }
        if same {
            Ok(())
        } else {
            Err(ObservationError::Changed(self.path.clone()))
        }
    }
}

/// The facts recorded for a user's original, which coven never changes.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct UserFile {
    /// The user's original path.
    pub path: PathBuf,
    /// Its recorded size in bytes.
    pub size: u64,
    /// Its recorded modification time.
    pub modified_at: SystemTime,
}

/// A user's original: a file outside coven's directories, at the path the
/// app named for it, which coven reads and never changes (§17.3). It is made
/// where the app's call hands the path in, or where coven reads back the path
/// it recorded.
#[derive(Debug)]
pub struct UserOriginal {
    path: PathBuf,
}

impl UserOriginal {
    /// The original at `path`.
    pub fn at(path: PathBuf) -> Self {
        Self { path }
    }

    /// Its path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Read it once in bounded chunks, in `place`, checking its handle and
    /// path before returning. The consumer can hash the bytes and report
    /// progress. The place goes back when the read ends.
    pub async fn observe(
        &self,
        place: LeasePlace,
        consume: impl FnMut(&[u8]),
    ) -> Result<ObservedFile, ObservationError> {
        observe_file(place, &self.path, consume).await
    }

    /// Open it in `place` for positioned reads and check its size and
    /// modification time, once: later reads return what's on disk. The place
    /// goes back when the reader drops.
    pub fn open_reader(
        &self,
        place: LeasePlace,
        size: u64,
        modified: SystemTime,
    ) -> Result<FileReader, ObservationError> {
        FileReader::open_original(place, &self.path, size, modified)
    }
}

/// Observe an original's path, size and modification time without reading
/// its bytes: it must be a regular file, and its path must name the same file
/// after its handle's facts are taken.
pub(super) async fn observe_metadata(path: &Path) -> Result<ObservedFile, ObservationError> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| ObservationError::at("read original", path, e))?;
    let observed = observed(path, &file).await?;
    observed.validate()?;
    Ok(observed)
}

/// The facts of an opened original, refusing anything but a regular file.
/// Its path is any the operating system opens, valid Unicode or not:
/// coven records its bytes (`path_bytes`).
async fn observed(path: &Path, file: &tokio::fs::File) -> Result<ObservedFile, ObservationError> {
    let metadata =
        file.metadata().await.map_err(|e| ObservationError::at("read original", path, e))?;
    if !metadata.is_file() {
        return Err(FileError::at(
            "read original",
            path,
            io::Error::new(io::ErrorKind::InvalidInput, "a regular file is required"),
        )
        .into());
    }
    let modified_at =
        metadata.modified().map_err(|e| FileError::at("read modification time", path, e))?;
    Ok(ObservedFile { path: path.to_owned(), metadata, modified_at })
}

async fn observe_file(
    place: LeasePlace,
    path: &Path,
    mut consume: impl FnMut(&[u8]),
) -> Result<ObservedFile, ObservationError> {
    let mut file =
        place.open_async(path).await.map_err(|e| ObservationError::at("read original", path, e))?;
    let observed = observed(path, &file).await?;
    let mut buffer = vec![0; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .map_err(|e| ObservationError::at("read original", path, e))?;
        if read == 0 {
            break;
        }
        size += read as u64;
        consume(&buffer[..read]);
    }
    if size != observed.size() {
        return Err(ObservationError::Changed(path.to_owned()));
    }
    observed.check(
        &file.metadata().await.map_err(|e| ObservationError::at("read original", path, e))?,
    )?;
    observed.validate()?;
    Ok(observed)
}
