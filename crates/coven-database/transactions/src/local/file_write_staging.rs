//! The files a write's steps stage (§17.2): those `stage_files` staged, and
//! new files over existing files' bytes. Each gets its record once the
//! write's rows name it.

use super::{FileWrite, StagedBytes};
use coven_database_base::write_batch::ExistingFile;
use coven_database_base::{keeping, DbError};
use coven_foundation::id_source::FileId;

impl FileWrite<'_> {
    /// Bring files `stage_files` staged in this store into this write, and
    /// return what its batch returned. Files staged by another open store, or
    /// by this one before it closed, are refused (`PreparedElsewhere`), and
    /// keep their names for their own store to release. Files staged before this computer came to keep the
    /// store have no object in its folder (`StagedBeforeSetup`, §20.3).
    pub fn put_staged<T>(&self, staged: crate::StagedFiles<T>) -> Result<T, DbError> {
        if !staged.staged_in(self.files.reservations) {
            return Err(DbError::PreparedElsewhere);
        }
        let (files, names, value) = staged.take();
        self.files.brought.borrow_mut().extend(names);
        if files.iter().any(|file| matches!(file.bytes, StagedBytes::Here { .. }))
            && keeping::keeping(self.database)?
        {
            return Err(DbError::StagedBeforeSetup);
        }
        self.files.staged.borrow_mut().extend(files);
        Ok(value)
    }

    /// Stage a new file over an existing file's bytes, and return its new id.
    pub fn existing_file(&self, from: FileId) -> FileId {
        let id = FileId(self.files.ids.new_id());
        self.files.existing.borrow_mut().push(ExistingFile { id, from });
        id
    }
}
