//! The files of one staging (§17.2): app bytes, which coven writes to a copy
//! of its own, and users' originals, each given its new id.

use crate::{PreparedUserFile, Provenance};
use coven_foundation::id_source::{FileId, IdSource};
use std::pin::Pin;
use tokio::io::AsyncRead;

/// Files to stage, before the write that puts them in rows; a failure
/// discards all of them. Each staged file gets a new id from the store's id
/// source, which the batch borrows while the app stages; the write's SQL
/// puts the id in the rows that reference the file.
pub struct WriteBatch<'a> {
    ids: &'a dyn IdSource,
    files: Vec<BatchFile>,
}

/// A new file over an existing file's bytes: its new id, and the file whose
/// bytes, namespace, place and key it takes (§17.2).
#[derive(Clone, Copy, Debug)]
pub struct ExistingFile {
    /// The new file.
    pub id: FileId,
    /// The file whose bytes the new one is over.
    pub from: FileId,
}

/// One staged file: its id, its namespace, its bytes, and where it is to be.
pub struct BatchFile {
    /// The file's id.
    pub id: FileId,
    /// The namespace the file is of.
    pub namespace: String,
    /// Where the file's bytes are.
    pub source: BatchSource,
    /// Where the file is to be.
    pub place: Place,
}

/// Where the bytes of a file to stage are.
pub enum BatchSource {
    /// App bytes, for a copy of coven's own.
    App(FileSource),
    /// A user's original, read whole once already, which stays where it is.
    User(PreparedUserFile),
}

impl BatchSource {
    /// The kind of namespace a file of these bytes is in.
    pub fn provenance(&self) -> Provenance {
        match self {
            Self::App(_) => Provenance::AppProvided,
            Self::User(_) => Provenance::UserProvided,
        }
    }
}

/// Where a staged file is to be: on this device only, or uploaded to the
/// cloud (§17.3). On the computer that keeps the store, a staged file is
/// stored at once, whichever of these the app names (§20.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// On this device only, with no upload.
    DeviceOnly,
    /// Uploaded; on this device only until its upload is stored.
    Cloud,
    /// Uploaded, as `Cloud`, and kept whole here too once stored: the write
    /// switching it to the cloud pins it on this device, which makes its
    /// cache copy from coven's copy of app bytes, and downloads a user's
    /// original's from storage, never reading the original (§17.8).
    CloudKeptHere,
}

impl<'a> WriteBatch<'a> {
    /// A batch that takes new ids from `ids`.
    pub fn new(ids: &'a dyn IdSource) -> Self {
        Self { ids, files: Vec::new() }
    }

    /// The files staged, for the staging that copies them in.
    pub fn into_files(self) -> Vec<BatchFile> {
        self.files
    }

    /// Stage app bytes as a new file in an app namespace, kept in coven's
    /// own copy: on this device only, or for the cloud. A stream is consumed
    /// once and never buffered whole. Returns the file's id for a row to
    /// reference.
    pub fn put_file(
        &mut self,
        namespace: &str,
        bytes: impl Into<FileSource>,
        place: Place,
    ) -> FileId {
        self.put(namespace, BatchSource::App(bytes.into()), place)
    }

    /// Stage a user's original, read whole once already by
    /// `prepare_user_file`, as a new file in a user namespace: on this device
    /// only, or for the cloud. Coven keeps no copy of it. Returns the file's
    /// id for a row to reference.
    pub fn put_user_file(
        &mut self,
        namespace: &str,
        original: PreparedUserFile,
        place: Place,
    ) -> FileId {
        self.put(namespace, BatchSource::User(original), place)
    }

    fn put(&mut self, namespace: &str, source: BatchSource, place: Place) -> FileId {
        let id = FileId(self.ids.new_id());
        self.files.push(BatchFile { id, namespace: namespace.to_owned(), source, place });
        id
    }
}

/// An owned buffer or a reader whose stream coven consumes exactly once.
pub enum FileSource {
    /// Bytes already held by the app.
    Bytes(Vec<u8>),
    /// A stream read in bounded chunks.
    Stream(Pin<Box<dyn AsyncRead + Send>>),
}

impl From<Vec<u8>> for FileSource {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}
