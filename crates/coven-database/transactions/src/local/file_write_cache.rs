//! The cache changes an app asks for as steps of its write (§4, §17.8):
//! each runs in the write's transaction, and the bytes it evicts go once
//! the write has committed and the writer is free (Appendix C.3).

use super::FileWrite;
use coven_database_base::file_table::Record;
use coven_database_base::DbError;
use coven_database_domains::{FilePlace, FileRef};
use coven_foundation::id_source::FileId;

impl FileWrite<'_> {
    /// Remove these files' copies from this device: every cache entry of
    /// their stored bytes, pinned whole copy and cached chunks alike, and
    /// the partial download a pin left, and end the pin requests coven keeps
    /// for them. No trim follows: removing bytes cannot put a namespace over
    /// its budget, and nothing else goes. A file on one device only, or one
    /// this device has no record of, has nothing to remove.
    pub fn unpin(&self, files: &[FileId]) -> Result<(), DbError> {
        let db = self.database;
        for &id in files {
            let Some(record) = Record::read(db, id)? else {
                continue;
            };
            let file = FileRef::of(record)?;
            if let FilePlace::Cloud { .. } = file.place() {
                let object = coven_database_domains::files::cache_records::object_path_of(&file)?;
                coven_database_domains::files::cache_records::remove_entries(
                    db,
                    file.namespace(),
                    &object,
                )?;
                coven_database_domains::files::cache_records::remove_partial(
                    db,
                    file.namespace(),
                    &object,
                )?;
                // The app no longer wants the file kept here, so coven
                // doesn't make the pin a switch asked for either (§17.8).
                coven_database_domains::files::file_pins::end(db, id)?;
            }
        }
        Ok(())
    }

    /// Pin a prepared pin's files: publish each whole copy pinned, its older
    /// entries going, and keep each copy already kept. Every name must be
    /// reserved in this store (`PreparedElsewhere`); a copy whose file no
    /// record here names the stored bytes of any more is `NoLongerStored`,
    /// and a kept copy evicted or unpinned since is `PinChanged`. The computer
    /// that keeps the store pins nothing (`StoredHere`, §20.3).
    pub fn pin(&self, prepared: coven_database_domains::PreparedPin) -> Result<(), DbError> {
        let db = self.database;
        self.files.reservations.held_here(prepared.names())?;
        let (copies, kept) = prepared.take();
        // The names go free once the write has decided, whatever the rest
        // of it does.
        self.files.brought.borrow_mut().extend(copies.iter().map(|(_, name)| {
            coven_database_domains::files::file_removals::OwnedFile::Cached(name.clone())
        }));
        for file in copies.iter().map(|(file, _)| file).chain(&kept) {
            coven_database_base::keeping::refuse(db, file.id())?;
        }
        for (file, name) in copies {
            if !coven_database_domains::files::cache_records::publish(db, &file, &name)? {
                return Err(DbError::NoLongerStored { file: file.id() });
            }
        }
        for file in kept {
            if !coven_database_domains::files::cache_records::kept(db, &file)? {
                return Err(DbError::PinChanged { file: file.id() });
            }
        }
        Ok(())
    }

    /// End the pin request `id`, returning whether it still waited (§17.8).
    pub fn end_pin_request(&self, id: i64) -> Result<bool, DbError> {
        coven_database_domains::files::file_pins::end_request(self.database, id)
    }

    /// Set a declared namespace's budget and evict its unpinned entries,
    /// least recently read first, down to it.
    pub fn set_cache_budget(&self, namespace: &str, bytes: u64) -> Result<(), DbError> {
        coven_database_domains::files::cache_records::set_budget(self.database, namespace, bytes)?;
        coven_database_domains::files::cache_records::trim_entries(self.database, namespace)?;
        Ok(())
    }

    /// Clear a declared namespace's cache: every unpinned file and chunk
    /// goes, and the pinned whole copies and the partial downloads pins left
    /// stay. An undeclared namespace fails with `UndeclaredNamespace`. The
    /// bytes go once the write has committed.
    pub fn clear_cache(&self, namespace: &str) -> Result<(), DbError> {
        coven_database_domains::files::cache_records::clear_entries(self.database, namespace)
    }

    /// Remove a stored file's cached copies, pinned or not, with no storage
    /// operation: every entry of its bytes. A file this device has no record
    /// of, or one on one device only, has none.
    pub fn evict(&self, file: FileId) -> Result<(), DbError> {
        let db = self.database;
        let Some(record) = Record::read(db, file)? else {
            return Ok(());
        };
        let file = FileRef::of(record)?;
        if let FilePlace::Cloud { .. } = file.place() {
            let object = coven_database_domains::files::cache_records::object_path_of(&file)?;
            coven_database_domains::files::cache_records::remove_entries(
                db,
                file.namespace(),
                &object,
            )?;
        }
        Ok(())
    }
}
