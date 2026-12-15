//! The files a write's steps stage (§17.2): app bytes `stage_files` already
//! wrote, users' originals, and new files over existing files' bytes. Each
//! gets its record once the write's rows name it.

use super::{FileWrite, StagedFile, StagedSource};
use coven_database_base::write_batch::ExistingFile;
use coven_database_base::{DbError, Place, PreparedUserFile, Provenance};
use coven_foundation::id_source::FileId;

impl FileWrite<'_> {
    /// Bring files `stage_files` staged in this store into this write, and
    /// return what its batch returned. Each name must still be reserved
    /// here: files staged by another open store, or by this one before it
    /// closed, aren't (`PreparedElsewhere`), and keep their names for their own
    /// store to release.
    pub fn put_staged<T>(&self, staged: crate::StagedFiles<T>) -> Result<T, DbError> {
        self.files.reservations.held_here(staged.names())?;
        let (files, names, value) = staged.take();
        self.files.brought.borrow_mut().extend(names);
        self.files.staged.borrow_mut().extend(files);
        Ok(value)
    }

    /// Stage a user's original, read whole once already, as a new file in a
    /// user namespace, and return its new id.
    pub fn put_user_file(
        &self,
        namespace: &str,
        original: PreparedUserFile,
        place: Place,
    ) -> Result<FileId, DbError> {
        self.files.schema.namespace_of(namespace, Provenance::UserProvided)?;
        let id = FileId(self.files.ids.new_id());
        self.files.staged.borrow_mut().push(StagedFile {
            id,
            namespace: namespace.to_owned(),
            size: original.original.size,
            source: StagedSource::Original(original.original),
            hashes: original.hashes,
            place,
        });
        Ok(id)
    }

    /// Stage a new file over an existing file's bytes, and return its new id.
    pub fn existing_file(&self, from: FileId) -> FileId {
        let id = FileId(self.files.ids.new_id());
        self.files.existing.borrow_mut().push(ExistingFile { id, from });
        id
    }
}
