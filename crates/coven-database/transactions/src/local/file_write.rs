//! A write's files (§17.2): the files it stages, the records it makes,
//! changes and deletes for them, and the uploads it queues, all in the
//! write's own transaction.

use coven_database_base::file_location::{FileLocation, Place};
use coven_database_base::file_table::Record;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::{AppKey, AppValues, AppView};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{file_table, DbError};
use coven_database_domains::files::file_queue::StagedSource;
use coven_format::value::Value;
use coven_foundation::{
    files::StagedName,
    id_source::{DeviceId, FileId, IdSource},
};
use coven_merge::Audience;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
};

/// A staged file queued to trail in its write's move, kept with the
/// location its upload goes to.
pub struct Trailing<'f> {
    file: &'f StagedFile,
    /// Where its bytes are.
    source: &'f StagedSource,
    /// Whether this device keeps the file whole once it is stored.
    keep: bool,
    id: FileId,
    of: coven_database_base::MoveId,
    location: FileLocation,
}

/// Queue the `trailing` files, whose sources are already released: their
/// copies, uploads, chunk hashes, links and moves as a statement for each
/// table and chunk of rows (§17.3, §17.9). `trailing` is left empty.
pub fn queue_trailing(
    db: &StoreSql,
    trailing: &mut Vec<Trailing<'_>>,
    now: std::time::SystemTime,
) -> Result<(), DbError> {
    let copies: Vec<_> = trailing
        .iter()
        .filter_map(|queued| match queued.source {
            StagedSource::Copy(name) => Some((queued.id, name.as_str(), &queued.file.hashes)),
            StagedSource::Original(_) => None,
        })
        .collect();
    coven_database_domains::files::file_queue::keep_copies(db, &copies)?;
    let files: Vec<[(FileId, bool); 1]> =
        trailing.iter().map(|queued| [(queued.id, queued.keep)]).collect();
    let uploads: Vec<_> = trailing
        .iter()
        .zip(&files)
        .map(|(queued, files)| {
            (
                coven_database_domains::files::file_queue::Queued {
                    files,
                    size: queued.file.size,
                    source: queued.source,
                    hashes: &queued.file.hashes,
                    of: queued.of,
                    holds: None,
                },
                &queued.location,
            )
        })
        .collect();
    coven_database_domains::files::file_queue::enqueue_all(db, &uploads, now)?;
    trailing.clear();
    Ok(())
}

#[path = "file_write_references.rs"]
pub mod references;

#[path = "file_write_uploads.rs"]
pub mod uploads;

#[path = "file_write_moves.rs"]
pub mod moves;
pub use moves::MoveFile;

#[path = "file_write_bound.rs"]
pub mod bound;

#[path = "file_write_device_only.rs"]
pub mod device_only;
pub use device_only::permitted;
pub use device_only::DeviceOnlyCopy;

#[path = "file_write_copies.rs"]
pub mod copies;

#[path = "file_write_cache.rs"]
pub mod cache;

#[path = "file_write_staging.rs"]
pub mod staging;

#[path = "file_write_kept.rs"]
pub mod kept;
pub use kept::{files_here, hashes_here, BytesHere};

#[path = "journal.rs"]
pub mod journal;
pub(crate) use copies::Copied;
pub use journal::Journal;

/// One file a write's steps staged: its new id, namespace, size, the hashes
/// from its first read, which an upload checks, now or when the file moves to
/// the cloud, and where its bytes are.
pub struct StagedFile {
    /// The new file's id.
    pub id: FileId,
    /// The namespace the file is of.
    pub namespace: String,
    /// The file's plaintext length.
    pub size: u64,
    /// The content hash and chunk hashes of its bytes.
    pub hashes: coven_database_base::file_hashes::FileHashes,
    /// Where its bytes are.
    pub bytes: StagedBytes,
}

/// Where a staged file's bytes are as the write takes it.
pub enum StagedBytes {
    /// On this device alone, in `source`, to be where `place` says.
    Here {
        /// The bytes' file.
        source: StagedSource,
        /// Where the file is to be.
        place: coven_database_base::Place,
    },
    /// In an object of the folder of the store that this computer keeps, so
    /// the file is stored from this write on (§20.3).
    Stored {
        /// The object's location, with the file's key.
        location: FileLocation,
        /// The person's original, which a described object is made from.
        original: Option<coven_database_base::UserFile>,
    },
}

/// The reference error of a row naming no file of its audience (§17.2).
pub fn unknown(
    table: &coven_database_base::schema::TableSchema,
    values: &AppValues,
    column: &str,
) -> DbError {
    let column = coven_database_base::write_rows::column_name(table, column).to_owned();
    DbError::FileUnknown {
        table: table.name.clone(),
        file: match values.get(&column) {
            Some(Value::Text(text)) => text.clone(),
            Some(value) => format!("{:?}", coven_database_base::write_encoding::sql_value(value)),
            None => String::new(),
        },
        column,
    }
}

/// What one write does with files, kept for the whole call that runs it:
/// the files it stages, the records it makes, changes and deletes for them,
/// and what runs once it commits. Its transaction works on them through a
/// [`FileWrite`], which also holds the transaction's connection.
pub struct WriteFiles<'a> {
    /// The schema the write is made with.
    schema: &'a WriteSchema,
    /// This device.
    device: DeviceId,
    /// The source of new ids.
    ids: &'a dyn IdSource,
    /// The names of copies reserved in this store, such as staged app bytes
    /// and prepared cache files, not yet committed or released.
    reservations: &'a coven_database_domains::files::reserved_names::ReservedNames,
    /// The facts that hold the paths reserved for a device-only switch (§17.3).
    facts: &'a coven_database_domains::sql::memory_facts::ProcessFacts,
    /// The files `put_staged` brings into the write.
    staged: RefCell<Vec<StagedFile>>,
    /// The new files the write's steps make over existing files' bytes.
    existing: RefCell<Vec<coven_database_base::write_batch::ExistingFile>>,
    /// The reserved names `put_staged` and `pin` brought into this write, released
    /// once its transaction has decided.
    brought: RefCell<Vec<coven_database_domains::files::file_removals::OwnedFile>>,
    /// The copies a prepared device-only switch brought into this write,
    /// released once its transaction has decided (§17.3).
    held_copies: RefCell<Vec<coven_database_domains::files::folder_copies::CopyPaths>>,
    /// The new files this write made over a file it stages, by that file:
    /// they keep its bytes and share its upload once it is queued (§17.2).
    copies: RefCell<BTreeMap<FileId, Vec<FileId>>>,
    /// The staged files rows reference, by id, as their records are made.
    made: RefCell<BTreeSet<FileId>>,
    /// The staged files a bound reference names, whose uploads hold this
    /// write (§17.4).
    held: RefCell<BTreeSet<FileId>>,
    /// The new files the write's moves made for rows removal rules took out.
    taken_out: RefCell<Copied>,
    /// The records this write deletes, once it has decided them; `None` in a
    /// transaction applying other devices' writes.
    deleted: RefCell<Option<BTreeSet<FileId>>>,
    /// The upload this write completes.
    completion: RefCell<Option<uploads::Completion>>,
    /// The rows the reference check read last in the app phase, which the
    /// write's `after` view serves while no row changes in between.
    rows_read: RefCell<coven_database_base::write_rows::RowsRead>,
    /// The moves this write recorded, whose uploads it queues.
    moving: RefCell<Vec<moves::Moving>>,
    /// The files this write makes device-only here, each with the copy that
    /// becomes its original (§17.3).
    local: RefCell<Vec<DeviceOnlyCopy>>,
    /// The staged copies the write leaves without a record.
    obsolete: RefCell<BTreeSet<StagedName>>,
    /// The lost values this write dismisses, which its record carries after
    /// the app's changes (§8.4).
    dismissing: RefCell<Vec<coven_database_base::LostValue>>,
    /// The first of this write's statements or coven's steps that failed,
    /// which fails the write however its closure goes on (§4).
    failed: Cell<Option<FailedPart>>,
    /// What runs once this write has committed, in the order its steps
    /// asked; nothing runs for a write that rolls back.
    committed: RefCell<Vec<Box<dyn FnOnce()>>>,
    /// The app's before-commit functions, which the transaction runs last
    /// (§9.4).
    app_before_commit: &'a coven_database_domains::sql::before_commit::BeforeCommits,
    /// The fills that the transaction under way ran, for its last steps.
    filled: RefCell<Vec<coven_database_base::Fill>>,
}

/// Which part of a write failed: one of the app's statements or one of
/// coven's steps (§4).
#[derive(Clone, Copy)]
pub enum FailedPart {
    /// An app statement that failed.
    Statement,
    /// A step of the write that failed.
    Step,
}

/// A write's files on the connection its transaction runs on.
pub struct FileWrite<'a> {
    database: &'a StoreSql,
    call: &'a StoreCall<'a>,
    files: &'a WriteFiles<'a>,
}

impl<'a> WriteFiles<'a> {
    /// The files of a write under way, for `device`.
    pub fn new(
        schema: &'a WriteSchema,
        device: DeviceId,
        ids: &'a dyn IdSource,
        reservations: &'a coven_database_domains::files::reserved_names::ReservedNames,
        facts: &'a coven_database_domains::sql::memory_facts::ProcessFacts,
        app_before_commit: &'a coven_database_domains::sql::before_commit::BeforeCommits,
    ) -> Self {
        Self {
            schema,
            device,
            ids,
            reservations,
            facts,
            staged: RefCell::new(Vec::new()),
            existing: RefCell::new(Vec::new()),
            brought: RefCell::new(Vec::new()),
            held_copies: RefCell::new(Vec::new()),
            copies: RefCell::new(BTreeMap::new()),
            made: RefCell::new(BTreeSet::new()),
            held: RefCell::new(BTreeSet::new()),
            taken_out: RefCell::new(BTreeMap::new()),
            deleted: RefCell::new(None),
            completion: RefCell::new(None),
            rows_read: RefCell::new(coven_database_base::write_rows::RowsRead::default()),
            moving: RefCell::new(Vec::new()),
            local: RefCell::new(Vec::new()),
            obsolete: RefCell::new(BTreeSet::new()),
            dismissing: RefCell::new(Vec::new()),
            failed: Cell::new(None),
            committed: RefCell::new(Vec::new()),
            app_before_commit,
            filled: RefCell::new(Vec::new()),
        }
    }

    /// What runs now that this write has committed.
    pub fn take_committed(&self) -> Vec<Box<dyn FnOnce()>> {
        std::mem::take(&mut self.committed.borrow_mut())
    }

    /// The reserved names this write brought in, which go free once its
    /// transaction has decided.
    pub fn take_brought(&self) -> Vec<coven_database_domains::files::file_removals::OwnedFile> {
        std::mem::take(&mut self.brought.borrow_mut())
    }

    /// The copies a prepared switch brought into this write, which no
    /// removal skips once its transaction has decided.
    pub fn take_held_copies(&self) -> Vec<coven_database_domains::files::folder_copies::CopyPaths> {
        std::mem::take(&mut self.held_copies.borrow_mut())
    }
}

impl<'a> FileWrite<'a> {
    /// `files` on the connection of the transaction that writes them.
    pub fn new(database: &'a StoreSql, call: &'a StoreCall<'a>, files: &'a WriteFiles<'a>) -> Self {
        Self { database, call, files }
    }
    /// Dismiss these lost values in this write (§8.4).
    pub fn dismiss(&self, values: &[coven_database_base::LostValue]) {
        self.files.dismissing.borrow_mut().extend_from_slice(values);
    }

    /// The rows the reference check read, for the view of the write's rows
    /// after it.
    pub fn take_rows_read(&self) -> coven_database_base::write_rows::RowsRead {
        std::mem::take(&mut self.files.rows_read.borrow_mut())
    }

    /// The lost values this write dismisses.
    pub fn take_dismissals(&self) -> Vec<coven_database_base::LostValue> {
        std::mem::take(&mut self.files.dismissing.borrow_mut())
    }

    /// Run one of coven's steps (§4). A failed step may have made part of
    /// its change, so it fails the write even if the app goes on.
    pub fn step<T, E>(&self, run: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        let result = run();
        if result.is_err() {
            self.fail(FailedPart::Step);
        }
        result
    }

    /// Run one of the app's statements (§4). One SQLite fails may have kept
    /// part of its change, as under `ON CONFLICT FAIL`, or undone rows coven
    /// saw it change, so it fails the write even if the app goes on. An
    /// answer with no row, or the app's own mapping of a row, is no failure
    /// of the statement.
    fn statement<T>(
        &self,
        run: impl FnOnce() -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<T> {
        let result = run();
        if matches!(result, Err(sqlive::rusqlite::Error::SqliteFailure(..))) {
            self.fail(FailedPart::Statement);
        }
        result
    }

    fn fail(&self, part: FailedPart) {
        if self.files.failed.get().is_none() {
            self.files.failed.set(Some(part));
        }
    }

    /// Refuse to commit a write one of whose statements or steps failed (§4).
    pub fn check_parts(&self) -> Result<(), DbError> {
        match self.files.failed.get() {
            None => Ok(()),
            Some(FailedPart::Step) => Err(DbError::StepFailed),
            Some(FailedPart::Statement) => Err(DbError::StatementFailed),
        }
    }

    /// Run `effect` once this write has committed.
    pub fn after_commit(&self, effect: Box<dyn FnOnce()>) {
        self.files.committed.borrow_mut().push(effect);
    }

    /// Run an app statement in this write.
    pub fn execute<P: sqlive::rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> sqlive::rusqlite::Result<usize> {
        self.statement(|| self.database.app_execute(sql, params))
    }

    /// Run app statements in this write.
    pub fn execute_batch(&self, sql: &str) -> sqlive::rusqlite::Result<()> {
        self.statement(|| self.database.app_batch(sql))
    }

    /// Map the first row of an app query.
    pub fn query_row<T, P: sqlive::rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
        map: impl FnOnce(&sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<T> {
        self.statement(|| self.database.app_query_row(sqlive::Recorded::No, sql, params, map))
    }

    /// Map each row of an app query.
    pub fn query<T, P: sqlive::rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
        map: impl FnMut(&sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<Vec<T>> {
        self.statement(|| self.database.app_query(sqlive::Recorded::No, sql, params, map))
    }

    /// Map each row of a compiled app read.
    pub fn query_compiled<T, P: sqlive::rusqlite::Params>(
        &self,
        statement: sqlive::CompiledStatement,
        params: P,
        map: impl FnMut(&sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<T>,
    ) -> sqlive::rusqlite::Result<Vec<T>> {
        self.statement(|| {
            self.database.app_query_compiled(sqlive::Recorded::No, statement, params, map)
        })
    }

    /// The new files the write's moves made for rows removal rules took out,
    /// which their inserts name (§17.2).
    pub fn taken_out_copies(&self) -> Copied {
        self.files.taken_out.borrow().clone()
    }

    /// Coven's part of a local write, after its SQL and while its row
    /// operations are still recorded (§17.2): make each staged file's record,
    /// and each new file's over an existing file's bytes, in the audience of
    /// the rows naming it, give rows moved to another audience new files
    /// there, refuse a reference naming no file of its row's audience, a
    /// change to a write-once one and a bound one naming a file it can't
    /// wait for (§17.4), and switch each move whose uploads this write
    /// completed (§17.3).
    pub fn finish_app(&self, events: impl Fn() -> Vec<sqlive::Operation>) -> Result<(), DbError> {
        self.finish_uploads()?;
        let captured = coven_database_base::write_capture::capture(self.files.schema, &events())?;
        self.check_write_once(&captured)?;
        self.make_staged(&captured)?;
        self.make_existing(&captured)?;
        self.check_bound(&captured)?;
        let captured = coven_database_base::write_capture::capture(self.files.schema, &events())?;
        let copies = self.copy_moved(&captured)?;
        self.files.taken_out.borrow_mut().clone_from(&copies.taken_out);
        let captured = coven_database_base::write_capture::capture(self.files.schema, &events())?;
        self.check_references(&captured)
    }

    /// The local write's record, deleting each file record whose last
    /// reference it removes (§17.2). `build` makes a record of changes and
    /// steps; merging the record without the deletes, which persists
    /// nothing, says which references remain. Each delete is a step after
    /// the write's others.
    pub fn delete_unreferenced(
        &self,
        store: &coven_database_domains::merge::merge_store::MergeStore<'_>,
        mut changes: BTreeMap<coven_merge::RowId, coven_format::write::RowChange>,
        mut steps: BTreeMap<coven_merge::RowId, Vec<coven_format::write::Step>>,
        build: impl Fn(
            BTreeMap<coven_merge::RowId, coven_format::write::RowChange>,
            BTreeMap<coven_merge::RowId, Vec<coven_format::write::Step>>,
        ) -> Result<Option<coven_format::write::WriteRecord>, DbError>,
    ) -> Result<Option<coven_format::write::WriteRecord>, DbError> {
        let db = self.database;
        let Some(record) = build(changes.clone(), steps.clone())? else {
            *self.files.deleted.borrow_mut() = Some(BTreeSet::new());
            return Ok(None);
        };
        let unreferenced = references::unreferenced(db, self.files.schema, store, &record)?;
        // The copy a switch keeps as a file's original would name no file.
        if let Some(copy) =
            self.files.local.borrow().iter().find(|copy| unreferenced.contains(&copy.file))
        {
            return Err(DbError::DeviceOnlyUnreferenced { file: copy.file });
        }
        if unreferenced.is_empty() {
            *self.files.deleted.borrow_mut() = Some(unreferenced);
            return Ok(Some(record));
        }
        let sequence = coven_format::write::Step::after(steps.values().flatten());
        for (change, step) in references::deletions(db, self.call, store, &unreferenced, sequence)?
        {
            if changes.contains_key(&change.row) || steps.contains_key(&change.row) {
                return Err(DbError::Invariant {
                    what: "a write deleting a file's record makes no other change to it",
                });
            }
            steps.insert(change.row.clone(), vec![step]);
            changes.insert(change.row.clone(), change);
        }
        *self.files.deleted.borrow_mut() = Some(unreferenced);
        build(changes, steps)
    }

    /// A write-once reference, once it names a file, never changes (§17.2).
    pub fn check_write_once(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
    ) -> Result<(), DbError> {
        for (key, row) in captured {
            for file in &self.files.schema.declaration(&key.0).files {
                if !file.write_once {
                    continue;
                }
                let Some(old) = row.old.get(&file.column).filter(|v| **v != Value::Null) else {
                    continue;
                };
                let table = self.files.schema.table(&key.0);
                let new =
                    coven_database_base::write_rows::read_values(self.database, table, &key.1)?;
                if new.as_ref().and_then(|values| values.get(&file.column)) != Some(old) {
                    return Err(DbError::FileWriteOnce {
                        table: key.0.clone(),
                        key: coven_database_base::write_rows::app_row_key(key)?,
                    });
                }
            }
        }
        Ok(())
    }

    /// Make the record of each staged file a row names, in the audience of the
    /// rows naming it: device-only on this device until its upload completes,
    /// or stored, when the store's folder here has its object. A staged file
    /// no row names fails the write.
    pub fn make_staged(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
    ) -> Result<(), DbError> {
        if self.files.staged.borrow().is_empty() {
            return Ok(());
        }
        let db = self.database;
        let mut audiences = self.audiences(
            captured,
            &self.files.staged.borrow().iter().map(|file| file.id).collect(),
        )?;
        for file in self.files.staged.borrow().iter() {
            let Some(audience) = audiences.remove(&file.id) else {
                return Err(DbError::FileUnreferenced {
                    namespace: file.namespace.clone(),
                    file: file.id,
                });
            };
            coven_database_domains::store::store_state_tables::check_membership(
                db,
                self.files.device,
                &audience,
            )?;
            let (place, hash) = match &file.bytes {
                StagedBytes::Here { .. } => (Place::DeviceOnly(self.files.device), None),
                StagedBytes::Stored { location, .. } => {
                    (Place::Cloud(location.clone()), Some(file.hashes.content))
                }
            };
            file_table::insert(
                db,
                &Record {
                    id: file.id,
                    audience,
                    size: file.size,
                    hash,
                    place,
                    namespace: file.namespace.clone(),
                },
            )?;
            self.files.made.borrow_mut().insert(file.id);
        }
        Ok(())
    }

    /// The audience of the rows naming each of `files`. Rows in two
    /// audiences naming one fail the write: a file lives in one audience.
    pub fn audiences(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
        files: &BTreeSet<FileId>,
    ) -> Result<BTreeMap<FileId, Audience>, DbError> {
        let db = self.database;
        let view = AppView::after(db, self.files.schema);
        let mut audiences = BTreeMap::<FileId, Audience>::new();
        for key in captured.keys() {
            let columns = self.files.schema.file_columns(&key.0);
            if columns.is_empty() {
                continue;
            }
            let table = self.files.schema.table(&key.0);
            let Some(values) = coven_database_base::write_rows::read_values(db, table, &key.1)?
            else {
                continue;
            };
            for column in columns {
                let Some(file) = values.get(column).and_then(file_table::id) else {
                    continue;
                };
                if !files.contains(&file) {
                    continue;
                }
                let audience = view.audience_of(table, &values)?;
                match audiences.get(&file) {
                    Some(first) if *first != audience => {
                        return Err(unknown(table, &values, column));
                    }
                    Some(_) => {}
                    None => {
                        audiences.insert(file, audience);
                    }
                }
            }
        }
        Ok(audiences)
    }

    /// Each file reference the write's rows hold names a file of the row's
    /// own audience (§17.2). This is the app phase's last step: no row
    /// changes between its reads and the coven phase's, so the write's view
    /// of its rows serves what it reads while the connection's count of
    /// changed rows stays the same.
    pub fn check_references(
        &self,
        captured: &BTreeMap<AppKey, coven_database_base::write_capture::CapturedRow>,
    ) -> Result<(), DbError> {
        let db = self.database;
        let view = AppView::after(db, self.files.schema);
        let files = self.files.schema.table(coven_database_base::internal_schema::FILES);
        // Coven's own moves rewrote their shown rows' references, so each
        // such row is among the write's rows.
        for key in captured.keys() {
            let columns = self.files.schema.file_columns(&key.0);
            if columns.is_empty() {
                continue;
            }
            let table = self.files.schema.table(&key.0);
            let Some(values) = self.read_noted(table, key)? else {
                continue;
            };
            let audience = view.audience_of(table, &values)?;
            for column in columns {
                match values.get(column) {
                    None | Some(Value::Null) => {}
                    Some(value) => {
                        let record = match file_table::id(value) {
                            Some(file) => {
                                let key = (files.name.clone(), file_table::key(file)?);
                                self.read_noted(files, &key)?
                                    .map(|values| Record::decode(&values))
                                    .transpose()?
                            }
                            None => None,
                        };
                        if record.is_none_or(|record| record.audience != audience) {
                            return Err(unknown(table, &values, column));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Read a row, noting it for the write's view of its rows.
    pub fn read_noted(
        &self,
        table: &coven_database_base::schema::TableSchema,
        key: &AppKey,
    ) -> Result<Option<coven_database_base::write_rows::AppValues>, DbError> {
        let values = coven_database_base::write_rows::read_values(self.database, table, &key.1)?;
        self.files.rows_read.borrow_mut().note(self.database.changed_rows(), key, &values);
        Ok(values)
    }

    /// Bring the protection of the rows a transaction touched up to date
    /// (§17.2, §17.10). A local write already deleted the records whose last
    /// reference it removed, and every file left without one is among them.
    /// `dismissed` has the files that the frozen lost values it dismissed had
    /// referenced.
    /// Other devices' writes can leave a file with none, when two of them
    /// each removed one of its references, or bring a record that no row
    /// names; each such file is listed, and a write of this device deletes
    /// its record, once its audience takes one.
    pub fn retain_rows(
        &self,
        keys: BTreeSet<AppKey>,
        merged: &coven_database_domains::merge::file_protection::Merged,
        dismissed: BTreeSet<FileId>,
    ) -> Result<(), DbError> {
        let db = self.database;
        let deleted = self.files.deleted.borrow();
        let Some(deleted) = deleted.as_ref() else {
            for key in &keys {
                coven_database_domains::merge::file_protection::refresh_received(
                    db,
                    self.call,
                    self.files.schema,
                    key,
                )?;
            }
            return coven_database_domains::merge::file_protection::settle_unreferenced(db);
        };
        // A file one row stops naming can be named by another row of the
        // same write, whichever key comes first: only the whole write's
        // references say whether it removed a file's last one.
        let mut released = dismissed;
        for key in &keys {
            released.extend(coven_database_domains::merge::file_protection::refresh(
                db,
                self.call,
                self.files.schema,
                key,
                merged,
            )?);
        }
        for file in released {
            if !coven_database_domains::merge::file_protection::referenced(db, file)?
                && Record::read(db, file)?.is_some()
            {
                return Err(DbError::Invariant {
                    what: "a write removing a file's last reference deletes its record",
                });
            }
        }
        for file in deleted {
            if coven_database_domains::merge::file_protection::referenced(db, *file)? {
                return Err(DbError::Invariant {
                    what: "a write deletes only a record nothing references",
                });
            }
        }
        coven_database_domains::merge::file_protection::settle_unreferenced(db)
    }

    /// `retain_rows` for one row of a transaction that only applies other
    /// devices' changes, which deletes no record of its own. It lists each
    /// file the row leaves with no reference, and a record that arrived with
    /// none; settle the list once every row is done.
    pub fn retain_received(&self, key: &AppKey) -> Result<(), DbError> {
        if self.files.deleted.borrow().is_some() {
            return Err(DbError::Invariant {
                what: "a transaction applying received changes deletes no record of its own",
            });
        }
        coven_database_domains::merge::file_protection::refresh_received(
            self.database,
            self.call,
            self.files.schema,
            key,
        )
    }

    /// Settle the files the rows `retain_received` visited left unreferenced.
    pub fn settle_received(&self) -> Result<(), DbError> {
        coven_database_domains::merge::file_protection::settle_unreferenced(self.database)
    }

    /// Keep the bytes of each staged file a row names on this device, for
    /// it and each new file this write made over it, or the object that has
    /// them in the folder of the store that this computer keeps, and queue the
    /// uploads of those staged for the cloud, as one move, and of each move
    /// this write recorded (§17.3, §17.9). A file a bound
    /// reference names is a move of its own, whose upload holds `write`,
    /// this write's number, or the first write another queued bound upload
    /// holds: that upload's completion follows that write, so the two can go
    /// out together only once both files are stored (§17.4).
    pub fn queue_uploads(
        &self,
        now: std::time::SystemTime,
        write: Option<u64>,
    ) -> Result<(), DbError> {
        let db = self.database;
        let mut group = None;
        let mut batch = Vec::new();
        let staged = self.files.staged.borrow();
        for file in staged.iter() {
            if !self.files.made.borrow().contains(&file.id) {
                continue;
            }
            // The files over these bytes whose records the write leaves: a
            // file made and deleted in this one write keeps nothing.
            let mut holders = Vec::new();
            let copies = self.files.copies.borrow().get(&file.id).cloned().unwrap_or_default();
            for id in std::iter::once(file.id).chain(copies) {
                if Record::read(db, id)?.is_some() {
                    holders.push(id);
                }
            }
            let (source, place) = match &file.bytes {
                StagedBytes::Here { source, place } => (source, *place),
                StagedBytes::Stored { location, original } => {
                    kept::keep_stored(db, &holders, location, original.as_ref(), &file.hashes)?;
                    continue;
                }
            };
            let Some((&first, others)) = holders.split_first() else {
                continue;
            };
            let keep = place == coven_database_base::Place::CloudKeptHere;
            let held = self.files.held.borrow().contains(&file.id);
            // A file over its own bytes alone, trailing in the write's one
            // move, queues with the others in statements for the whole run.
            if others.is_empty() && !held && place != coven_database_base::Place::DeviceOnly {
                uploads::release_source(db, first, source, file)?;
                let of = match group {
                    Some(of) => of,
                    None => *group.insert(coven_database_base::file_moves::create(db)?),
                };
                batch.push(Trailing {
                    file,
                    source,
                    keep,
                    id: first,
                    of,
                    location: FileLocation::new(self.files.device, self.files.ids)?,
                });
                continue;
            }
            // What follows reads the uploads queued so far.
            queue_trailing(db, &mut batch, now)?;
            uploads::keep_source(db, first, source, file)?;
            if place == coven_database_base::Place::DeviceOnly {
                for other in others {
                    uploads::share(db, first, *other)?;
                }
                continue;
            }
            let hashes = &file.hashes;
            // The trailing files one write stages for the cloud are one
            // move; a bound file switches on its own, with its held write.
            let holds = if held {
                let write = write.ok_or(DbError::Invariant {
                    what: "a write setting a bound reference is recorded",
                })?;
                Some(
                    coven_database_domains::files::file_queue::first_held(db)?
                        .map_or(write, |first| first.min(write)),
                )
            } else {
                None
            };
            let of = match (holds, group) {
                (Some(_), _) => coven_database_base::file_moves::create(db)?,
                (None, Some(of)) => of,
                (None, None) => *group.insert(coven_database_base::file_moves::create(db)?),
            };
            let location = FileLocation::new(self.files.device, self.files.ids)?;
            coven_database_domains::files::file_queue::enqueue(
                db,
                coven_database_domains::files::file_queue::Queued {
                    files: &[(first, keep)],
                    size: file.size,
                    source,
                    hashes,
                    of,
                    holds,
                },
                &location,
                now,
            )?;
            for other in others {
                uploads::share(db, first, *other)?;
            }
        }
        queue_trailing(db, &mut batch, now)?;
        self.queue_moves(now)?;
        self.keep_device_only()?;
        self.finish_completion()
    }

    /// The state of the call this transaction runs in.
    pub fn call(&self) -> &StoreCall<'_> {
        self.call
    }

    /// Keep the fills that the transaction under way ran, whose keys its last
    /// steps check (§16.5).
    pub fn ran_fills(&self, fills: Vec<coven_database_base::Fill>) {
        *self.files.filled.borrow_mut() = fills;
    }

    /// The transaction's last steps, once every other change of it is made:
    /// the app's before-commit functions (§9.4), and then the check of the
    /// keys that a load's fills left deferred, which such a function may have
    /// mended (§16.5).
    pub fn last_steps(&self) -> Result<(), DbError> {
        coven_database_domains::sql::before_commit::run(
            self.database,
            self.files.app_before_commit,
        )?;
        coven_database_domains::sql::fills::check_keys(self.database, &self.files.filled.borrow())
    }

    /// Settle the write's files before it commits.
    pub fn before_commit(&self) -> Result<(), DbError> {
        let db = self.database;
        coven_database_domains::merge::reset_bytes::settle(db, self.call)?;
        for file in self.files.staged.borrow().iter() {
            if let StagedBytes::Here { source: StagedSource::Copy(name), .. } = &file.bytes {
                self.files.obsolete.borrow_mut().insert(name.clone());
            }
        }
        // A staged copy's cleanup record went as its file came to name it;
        // a copy nothing names goes.
        for name in self.files.obsolete.borrow().iter() {
            coven_database_domains::files::file_queue::release_copy(db, name.as_str())?;
        }
        Ok(())
    }
}
