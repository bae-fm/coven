//! New files over existing files' bytes (§17.2): those a write's moves
//! give rows in their new audience, and those the app stages with
//! `existing_file`. Only the device holding a file's bytes makes one.

use super::FileWrite;
use coven_database_base::declaration::AudienceSource;
use coven_database_base::file_location::Place;
use coven_database_base::file_table::Record;
use coven_database_base::write_rows::{AppKey, AppValues, AppView};
use coven_database_base::{file_table, DbError};
use coven_foundation::id_source::FileId;
use coven_merge::Audience;
use std::collections::BTreeMap;

impl FileWrite<'_> {
    /// Make the record of each new file over an existing file's bytes a row
    /// names, in the audience of the rows naming it, with the existing
    /// file's namespace, size, place and key (§17.2). An existing file this
    /// device has no record of fails the write with `FileAbsent`, a stored
    /// one of a circle this device's member has left with `NotInCircle`, one
    /// of an audience being reloaded with `AudienceReloading`, and a new file
    /// no row names with `FileUnreferenced`.
    pub fn make_existing(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
    ) -> Result<(), DbError> {
        if self.files.existing.borrow().is_empty() {
            return Ok(());
        }
        let db = self.database;
        let mut audiences = self.audiences(
            captured,
            &self.files.existing.borrow().iter().map(|file| file.id).collect(),
        )?;
        for file in self.files.existing.borrow().iter() {
            let record =
                Record::read(db, file.from)?.ok_or(DbError::FileAbsent { file: file.from })?;
            // The record stays as it was when the member left, so the circle's
            // members may have deleted the stored bytes since (§15.8). A member
            // added back has that old record until the circle's rows load.
            if matches!(record.place, Place::Cloud(_)) {
                if coven_database_base::reload_gate::reloading(db, &record.audience)? {
                    return Err(DbError::AudienceReloading(record.audience));
                }
                coven_database_domains::store::store_state_tables::check_membership(
                    db,
                    self.files.device,
                    &record.audience,
                )?;
            }
            let Some(audience) = audiences.remove(&file.id) else {
                return Err(DbError::FileUnreferenced {
                    namespace: record.namespace,
                    file: file.id,
                });
            };
            self.make_copy(file.id, &record, audience)?;
        }
        Ok(())
    }

    /// Give each row the write moves to another audience a new file there
    /// for each file it names in its old one, over the same bytes, and name
    /// it in the row (§15.4, §17.2). A row removal rules took out keeps its
    /// values in coven's records; its new files are named in the move's
    /// insert instead.
    pub fn copy_moved(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
    ) -> Result<Copies, DbError> {
        let db = self.database;
        let mut copies = Copies::default();
        // A store table's rows never change audience, so only a table that
        // can move and names a file gets copies; without one, no move is
        // walked.
        if !self.files.schema.declarations.iter().any(|declaration| {
            !matches!(declaration.audience, AudienceSource::Store) && !declaration.files.is_empty()
        }) {
            return Ok(copies);
        }
        let before = AppView::before(db, self.files.schema, captured)?;
        let after = AppView::after(db, self.files.schema);
        let store =
            coven_database_domains::merge::merge_store::MergeStore::new(db, self.call, &before);
        let (moved, _) = crate::local::write_record::moved(
            db,
            self.files.schema,
            &before,
            &after,
            &store,
            captured.keys().cloned(),
        )?;
        for (old, new) in moved {
            let columns = self.files.schema.file_columns(&old.table);
            if columns.is_empty() {
                continue;
            }
            let table = self.files.schema.table(&old.table);
            let state = store.row(&old)?;
            let shown = state.loss.is_none();
            let values: AppValues = if shown {
                match coven_database_base::write_rows::read_values(db, table, &old.key)? {
                    Some(values) => values,
                    None => continue,
                }
            } else {
                state
                    .state
                    .cells()
                    .iter()
                    .map(|(name, cell)| (name.clone(), cell.value.value.clone()))
                    .collect()
            };
            for column in columns {
                let Some(file) = values.get(column).and_then(file_table::id) else {
                    continue;
                };
                let Some(record) = Record::read(db, file)? else {
                    continue;
                };
                if record.audience != old.audience || record.audience == new.audience {
                    continue;
                }
                let copy = match copies.made.get(&(file, new.audience.clone())) {
                    Some(copy) => *copy,
                    None => {
                        let copy = self.copy(&record, new.audience.clone())?;
                        copies.made.insert((file, new.audience.clone()), copy);
                        copy
                    }
                };
                if shown {
                    let changed = db.execute(
                        &format!(
                            "UPDATE main.{} SET {}=?1 WHERE {}",
                            sqlive::sql::identifier(&table.name),
                            sqlive::sql::identifier(column),
                            coven_database_base::write_rows::key_predicate(table)
                        ),
                        sqlive::rusqlite::params_from_iter(
                            std::iter::once(sqlive::rusqlite::types::Value::Text(
                                copy.0.to_string(),
                            ))
                            .chain(coven_database_base::write_rows::key_parameters(&old.key)?),
                        ),
                    )?;
                    coven_database_base::sqlite::changed_once(changed)?;
                } else {
                    copies.taken_out.insert((file, new.audience.clone()), copy);
                }
            }
        }
        Ok(copies)
    }

    /// A new file in `audience` over `record`'s bytes, given a new id.
    pub fn copy(&self, record: &Record, audience: Audience) -> Result<FileId, DbError> {
        let id = FileId(self.files.ids.new_id());
        self.make_copy(id, record, audience)?;
        Ok(id)
    }

    /// Make file `id` in `audience` over `record`'s bytes: the same size,
    /// namespace, place and content hash (§17.2). Only a device holding a
    /// file's bytes makes one over them: a file on another device only fails
    /// the write with `NotThisDevice`, and a file on this device only shares
    /// its bytes here and any upload, at once, or, for bytes this write
    /// stages, its own or those `record` was made over, once the write keeps
    /// them and queues their upload.
    pub fn make_copy(
        &self,
        id: FileId,
        record: &Record,
        audience: Audience,
    ) -> Result<(), DbError> {
        let db = self.database;
        coven_database_domains::store::store_state_tables::check_membership(
            db,
            self.files.device,
            &audience,
        )?;
        match record.place {
            Place::DeviceOnly(device) if device != self.files.device => {
                return Err(DbError::NotThisDevice { file: record.id });
            }
            _ => {}
        }
        file_table::insert(db, &Record { id, audience, ..record.clone() })?;
        let bytes = self.staged_bytes(record.id);
        if self.files.staged.borrow().iter().any(|file| file.id == bytes) {
            self.files.copies.borrow_mut().entry(bytes).or_default().push(id);
        } else if record.place == Place::DeviceOnly(self.files.device) {
            super::uploads::share(db, record.id, id)?;
        }
        Ok(())
    }

    /// The file this write stages whose bytes `file` is: itself, or the one
    /// it made `file` over.
    pub fn staged_bytes(&self, file: FileId) -> FileId {
        self.files
            .copies
            .borrow()
            .iter()
            .find(|(_, copies)| copies.contains(&file))
            .map_or(file, |(staged, _)| *staged)
    }
}

/// New files moves made, by the file each shares bytes with and the
/// audience it was made in.
pub(crate) type Copied = BTreeMap<(FileId, Audience), FileId>;

/// The new files a write's moves made, and those a taken-out row's insert
/// names instead of the files of its old audience.
#[derive(Default)]
pub struct Copies {
    made: Copied,
    pub(crate) taken_out: Copied,
}

#[cfg(test)]
#[path = "file_write_copies_tests.rs"]
mod tests;
