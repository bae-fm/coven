//! What a device keeps a file for: the stored paths its records name, which
//! storage keeps until nothing can name them (§17.10), and each reference to a
//! record, which keeps the record (§17.2). A row references the files that its
//! merged cells and live lost values name through its file columns
//! (`_coven_file_references`). A frozen lost value names the files whose ids
//! are among its values, whatever its columns are called
//! (`_coven_lost_files`), and references those whose records are in its
//! audience (`_coven_lost_references`).

use coven_database_base::file_location::Place;
use coven_database_base::file_table;
use coven_database_base::file_table::COORDINATES;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::AppKey;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{
    file_reference::FileReference,
    loss::{Loss, LossValues},
    value::Value,
};
use coven_foundation::id_source::{DeviceId, FileId, ObjectId};
use coven_merge::{Audience, WriteId};
use sqlive::rusqlite::params;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

/// The merged state a write gave the rows it changed.
pub type Merged = BTreeMap<coven_merge::RowId, coven_merge::RowUpdate<Value>>;

/// Whether `file` has a reference: a row's, or a frozen lost value's.
pub fn referenced(db: &StoreSql, file: FileId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_file_references WHERE file=?1)
         OR EXISTS(SELECT 1 FROM _coven_lost_references WHERE file=?1)",
        [file],
        |r| r.get::<_, bool>(0),
    )?)
}

/// The column of `table` that holds stored file coordinates, if it has one.
pub fn location(table: &str) -> Option<&'static str> {
    file_table::is_files(table).then_some(COORDINATES)
}

/// The stored path a coordinates value names, if it names one.
pub fn value(
    value: &Value,
    references: &mut BTreeSet<(DeviceId, ObjectId)>,
) -> Result<(), DbError> {
    if let Place::Cloud(location) = Place::decode(value)? {
        references.insert((location.uploader(), location.object()));
    }
    Ok(())
}

/// The stored paths a loss keeps. A record's own lost coordinates keep
/// nothing: nothing restores coven's records, so bytes a lost switch to
/// the cloud names go once nothing else names them.
pub fn loss(loss: &Loss, references: &mut BTreeSet<(DeviceId, ObjectId)>) {
    if !loss.frozen {
        return;
    }
    // Frozen values keep their original column names after declarations
    // disappear. Any canonical stored location remains protective; a
    // non-file string coinciding with that encoding can only retain extra
    // bytes, never authorize deletion. Other strings are not locations.
    match &loss.values {
        LossValues::Cell { cell, .. } => potential_reference(&cell.value.value, references),
        LossValues::Row(cells) => {
            for cell in cells.values() {
                potential_reference(&cell.value.value, references);
            }
        }
    }
}

/// The files a live lost value of an app row references through its file
/// columns: that of a lost cell. A live lost value of a whole row is one that
/// removal rules took out, whose merged cells name its files.
fn loss_files(schema: &WriteSchema, loss: &Loss, files: &mut BTreeSet<(FileId, String)>) {
    let LossValues::Cell { column, cell } = &loss.values else {
        return;
    };
    let columns = schema.file_columns(&loss.row.table);
    if let Some(name) = columns.iter().find(|c| c.eq_ignore_ascii_case(column)) {
        if let Some(file) = file_table::id(&cell.value.value) {
            files.insert((file, (*name).to_owned()));
        }
    }
}

/// The files a frozen lost value of an app row names: each value of it that is
/// a file id and that `kept` keeps, by its column and setter. No schema is
/// asked: a migration can have renamed or dropped its table and columns, and a
/// file's id stays the same (§17.2). The lost value of a file's own record
/// names none.
pub fn frozen_files(
    loss: &Loss,
    kept: impl Fn(&str, WriteId) -> bool,
    files: &mut BTreeSet<FileId>,
) {
    if !loss.frozen || file_table::is_files(&loss.row.table) {
        return;
    }
    let mut add = |column: &str, cell: &coven_merge::Cell<Value>| {
        if let Some(file) = file_table::id(&cell.value.value).filter(|_| kept(column, cell.write)) {
            files.insert(file);
        }
    };
    match &loss.values {
        LossValues::Cell { column, cell } => add(column, cell),
        LossValues::Row(cells) => {
            for (column, cell) in cells {
                add(column, cell);
            }
        }
    }
}

/// Make the names stored for the lost value `id` those of `loss`, and list
/// each file that leaves with no reference.
pub fn name_lost(db: &StoreSql, id: i64, loss: &Loss) -> Result<(), DbError> {
    let mut files = BTreeSet::new();
    frozen_files(loss, |_, _| true, &mut files);
    let previous: BTreeSet<FileId> = db
        .query("SELECT file FROM _coven_lost_files WHERE lost=?1", [id], |r| r.get(0))?
        .into_iter()
        .collect();
    for file in files.difference(&previous) {
        db.execute("INSERT INTO _coven_lost_files(file,lost) VALUES(?1,?2)", params![file, id])?;
    }
    let released: BTreeSet<FileId> = previous.difference(&files).copied().collect();
    for file in &released {
        db.execute("DELETE FROM _coven_lost_files WHERE file=?1 AND lost=?2", params![file, id])?;
    }
    list_released(db, released)
}

/// The files the lost value `id` references: those it names whose records are
/// in its audience. A live lost value names none here.
pub fn lost_references(db: &StoreSql, id: i64) -> Result<BTreeSet<FileId>, DbError> {
    Ok(db
        .query("SELECT file FROM _coven_lost_references WHERE lost=?1", [id], |r| r.get(0))?
        .into_iter()
        .collect())
}

/// Delete the names of the lost value `id`, which is about to go, and give
/// them back.
pub fn unname_lost(db: &StoreSql, id: i64) -> Result<BTreeSet<FileId>, DbError> {
    Ok(db
        .query("DELETE FROM _coven_lost_files WHERE lost=?1 RETURNING file", [id], |r| r.get(0))?
        .into_iter()
        .collect())
}

/// List each of `released`, files that a reference went from, that has none
/// left. A row or a lost value can name one later in the transaction, whose
/// `settle_unreferenced` then takes it off the list.
pub fn list_released(db: &StoreSql, released: BTreeSet<FileId>) -> Result<(), DbError> {
    let mut unreferenced = BTreeSet::new();
    for file in released {
        if !referenced(db, file)? {
            unreferenced.insert(file);
        }
    }
    list_unreferenced(db, unreferenced)
}

/// The files a merged state's cells reference through `columns`, a row's file
/// columns.
pub fn cell_files(
    columns: &[&str],
    state: &coven_merge::RowState<Value>,
    files: &mut BTreeSet<(FileId, String)>,
) {
    for column in columns {
        if let Some(file) =
            state.cells().get(*column).and_then(|cell| file_table::id(&cell.value.value))
        {
            files.insert((file, (*column).to_owned()));
        }
    }
}

/// The files one audience's merged state of an app row references through
/// `columns`, its file columns: its cells, and, when `state` holds them, its
/// live lost values.
pub fn state_files(
    columns: &[&str],
    state: &coven_merge::RowState<Value>,
    kept: impl Fn(&str, coven_merge::WriteId) -> bool,
    files: &mut BTreeSet<(FileId, String)>,
) {
    cell_files(columns, state, files);
    for (key, lost) in state.lost() {
        let Some(column) = columns.iter().find(|c| **c == key.column) else {
            continue;
        };
        if let Some(file) = file_table::id(&lost.value.value).filter(|_| kept(column, key.write)) {
            files.insert((file, (*column).to_owned()));
        }
    }
}

/// Store a new loss that arrived without a displayed row change (schema
/// exclusion or reload), and keep its paths and file references at once.
pub fn keep_loss(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    loss: &Loss,
) -> Result<(), DbError> {
    crate::merge::loss_record::put(database, call, loss, None)?;
    retain_loss(database, schema, loss)
}

/// Keep the paths the loss `record` names, and a live one's file references. A
/// frozen one's files are stored with it (`name_lost`).
fn retain_loss(db: &StoreSql, schema: &WriteSchema, record: &Loss) -> Result<(), DbError> {
    let mut paths = BTreeSet::new();
    loss(record, &mut paths);
    for (device, object) in &paths {
        db.execute("INSERT INTO _coven_row_file_refs(device,object,table_name,key) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",params![device,object,record.row.table,record.row.key])?;
    }
    if record.frozen {
        return Ok(());
    }
    let mut files = BTreeSet::new();
    loss_files(schema, record, &mut files);
    for (file, column) in files {
        db.execute(
            "INSERT INTO _coven_file_references(file,table_name,key,column_name)
             VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
            params![file, record.row.table, record.row.key, column],
        )?;
    }
    Ok(())
}

/// Bring one row's protection up to date with its merged state: a record's
/// stored paths and stored file, or an app row's file references. All its
/// audiences and live lost values contribute; display removal alone releases
/// nothing. Returns the files the row referenced before and that have no
/// reference now. A row `merged` holds, the state a write just gave it, is
/// not read back from the store.
pub fn refresh(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    key: &AppKey,
    merged: &Merged,
) -> Result<BTreeSet<FileId>, DbError> {
    if file_table::is_files(&key.0) {
        refresh_record(db, call, schema, key)?;
        return Ok(BTreeSet::new());
    }
    if schema.file_columns(&key.0).is_empty()
        && !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_file_references WHERE table_name=?1 AND key=?2)",
            params![key.0, key.1],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(BTreeSet::new());
    }
    let files = row_files(db, call, schema, key, merged)?;
    let previous: BTreeSet<(FileId, String)> = db
        .query(
            "SELECT file,column_name FROM _coven_file_references WHERE table_name=?1 AND key=?2",
            params![key.0, key.1],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
        .into_iter()
        .collect();
    let mut released = BTreeSet::new();
    for (file, column) in previous.difference(&files) {
        db.execute(
            "DELETE FROM _coven_file_references
             WHERE file=?1 AND table_name=?2 AND key=?3 AND column_name=?4",
            params![file, key.0, key.1, column],
        )?;
        if !referenced(db, *file)? {
            released.insert(*file);
        }
    }
    for (file, column) in files.difference(&previous) {
        db.execute(
            "INSERT INTO _coven_file_references(file,table_name,key,column_name)
             VALUES(?1,?2,?3,?4)",
            params![file, key.0, key.1, column],
        )?;
        released.remove(file);
    }
    Ok(released)
}

/// `refresh` in a transaction applying other devices' changes, which lists
/// each file those changes leave with a record here and no reference (§17.2):
/// one whose last reference went, as when two devices each removed one of its
/// references, neither seeing the other, and one whose record arrived with
/// none, which no reference's going would ever list. A row naming the file can
/// come later in the transaction, whose `settle_unreferenced` then takes it
/// off the list.
pub fn refresh_received(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    key: &AppKey,
) -> Result<(), DbError> {
    let mut unreferenced = refresh(db, call, schema, key, &Merged::new())?;
    if file_table::is_files(&key.0) {
        let file = file_table::file_of_key(&key.1)?;
        if !referenced(db, file)? {
            unreferenced.insert(file);
        }
    }
    list_unreferenced(db, unreferenced)
}

/// A file referenced again, or whose record is gone, no longer waits for
/// its record's delete.
pub fn settle_unreferenced(db: &StoreSql) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_unreferenced_files WHERE EXISTS(
             SELECT 1 FROM _coven_file_references AS r WHERE r.file=_coven_unreferenced_files.file)
         OR EXISTS(SELECT 1 FROM _coven_lost_references AS n WHERE n.file=_coven_unreferenced_files.file)
         OR NOT EXISTS(SELECT 1 FROM main.coven_files AS f WHERE f.id=_coven_unreferenced_files.file)",
        [],
    )?;
    Ok(())
}

/// The files whose records this device may delete now (§17.2): those with no
/// reference whose record's audience takes a write of this device. None while
/// a self-replacement pauses its writes or it awaits its registration. A file
/// of an audience that reloads, or of a circle its member isn't in, waits.
pub fn settleable(db: &StoreSql, device: DeviceId) -> Result<Vec<FileId>, DbError> {
    if crate::sending::operation::writes_paused(db)?
        || crate::store::store_state_tables::awaiting_registration(db, device)?
    {
        return Ok(Vec::new());
    }
    let unreferenced = db.query(
        "SELECT u.file,f.audience FROM _coven_unreferenced_files AS u
         JOIN main.coven_files AS f ON f.id=u.file
         WHERE NOT EXISTS(SELECT 1 FROM _coven_file_references AS r WHERE r.file=u.file)
         AND NOT EXISTS(SELECT 1 FROM _coven_lost_references AS n WHERE n.file=u.file)",
        [],
        |r| Ok((r.get::<_, FileId>(0)?, coven_database_base::write_encoding::audience(r, 1)?)),
    )?;
    // Each audience is asked once: a migration can leave every file of a
    // circle the member left in the list.
    let mut audiences = BTreeMap::<Audience, bool>::new();
    let mut files = Vec::new();
    for (file, audience) in unreferenced {
        let writable = match audiences.entry(audience) {
            Entry::Occupied(known) => *known.get(),
            Entry::Vacant(unknown) => {
                let writable = takes_delete(db, device, unknown.key())?;
                *unknown.insert(writable)
            }
        };
        if writable {
            files.push(file);
        }
    }
    Ok(files)
}

/// Whether `audience` takes a delete of this device's records: it isn't
/// reloading, and the device's member is in it. A deleted circle has no
/// record left to ask about.
fn takes_delete(db: &StoreSql, device: DeviceId, audience: &Audience) -> Result<bool, DbError> {
    if coven_database_base::reload_gate::reloading(db, audience)? {
        return Ok(false);
    }
    match audience {
        Audience::Store => Ok(true),
        Audience::Circle(circle) => {
            crate::store::store_state_tables::in_circle(db, device, *circle)
        }
    }
}

/// A migration renamed `table`'s file column `old` to `new`: its references
/// take the new name.
pub fn rename_reference_column(
    db: &StoreSql,
    table: &str,
    old: &str,
    new: &str,
) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_file_references SET column_name=?3 WHERE table_name=?1 AND column_name=?2",
        params![table, old, new],
    )?;
    Ok(())
}

/// A migration renamed the table `old` to `new`: its rows' references take
/// the new name.
pub fn rename_reference_table(db: &StoreSql, old: &str, new: &str) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_file_references SET table_name=?2 WHERE table_name=?1",
        params![old, new],
    )?;
    Ok(())
}

/// Each of `files`, files with no reference, whose record this device has,
/// waits for a write of this device to delete that record, once the record's
/// audience takes one (§17.2).
pub fn list_unreferenced(db: &StoreSql, files: BTreeSet<FileId>) -> Result<(), DbError> {
    for file in files {
        if file_table::Record::read(db, file)?.is_some() {
            db.execute(
                "INSERT INTO _coven_unreferenced_files(file) VALUES(?1) ON CONFLICT DO NOTHING",
                [file],
            )?;
        }
    }
    Ok(())
}

/// The files an app row references through its file columns: each
/// audience's merged cells, and every live lost value of the row. A row
/// `merged` holds takes its cells from there, as the store would give them
/// after the write; the others are read.
pub fn row_files(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    key: &AppKey,
    merged: &Merged,
) -> Result<BTreeSet<(FileId, String)>, DbError> {
    let mut files = BTreeSet::new();
    let columns = schema.file_columns(&key.0);
    if !columns.is_empty() {
        let mut unmerged = Vec::new();
        db.for_each(
            "SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE table_name=?1 AND key=?2",
            params![key.0, key.1],
            |r| {
                let row = coven_database_base::row_queries::read_identity(r)?;
                match merged.get(&row) {
                    Some(update) => cell_files(&columns, &update.state, &mut files),
                    None => unmerged.push(row),
                }
                Ok::<_, DbError>(())
            },
        )?;
        if !unmerged.is_empty() {
            let visible =
                coven_database_base::write_rows::AppView::after(db, schema).without_row_cache();
            let store =
                crate::merge::merge_store::MergeStore::new(db, call, &visible).without_row_cache();
            for row in &unmerged {
                // Its live lost values are among the loss records below.
                let state = store.row_without_losses(row)?.state;
                cell_files(&columns, &state, &mut files);
            }
        }
    }
    db.for_each(
        &format!(
            "{} WHERE l.table_name=?1 AND l.key=?2 AND l.frozen=0",
            crate::merge::loss_record::SELECT
        ),
        params![key.0, key.1],
        |r| {
            loss_files(schema, &crate::merge::loss_record::read(r)?, &mut files);
            Ok::<_, DbError>(())
        },
    )?;
    Ok(files)
}

/// A record's stored paths, from each audience's merged cells and its
/// frozen losses, and its stored file as the cache and pins find it. A
/// record gone for good, deleted or in a deleted circle, which never comes
/// back (§15.9), has its original forgotten (§17.2).
pub fn refresh_record(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    key: &AppKey,
) -> Result<(), DbError> {
    let mut references = BTreeSet::new();
    let visible = coven_database_base::write_rows::AppView::after(db, schema);
    let displayed = visible.row(key)?;
    let store = crate::merge::merge_store::MergeStore::new(db, call, &visible);
    let deleted = crate::store::store_state_tables::deleted_circles(db)?;
    let mut kept = false;
    let mut audience = None;
    db.for_each(
        "SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE table_name=?1 AND key=?2",
        params![key.0, key.1],
        |r| {
            let row = coven_database_base::row_queries::read_identity(r)?;
            audience.get_or_insert_with(|| row.audience.clone());
            let state = store.row_without_losses(&row)?.state;
            kept |= state.present()
                && !matches!(&row.audience, coven_merge::Audience::Circle(circle) if deleted.contains_key(circle));
            if let Some(cell) = state.cells().get(COORDINATES) {
                value(&cell.value.value, &mut references)?;
            }
            Ok::<_, DbError>(())
        },
    )?;
    db.for_each(
        &format!("{} WHERE l.table_name=?1 AND l.key=?2", crate::merge::loss_record::SELECT),
        params![key.0, key.1],
        |r| {
            loss(&crate::merge::loss_record::read(r)?, &mut references);
            Ok::<_, DbError>(())
        },
    )?;
    // Change only the references that differ: deleting a kept one would make
    // its file a retention candidate (§17.10) although nothing released it.
    let previous: BTreeSet<_> = db
        .query(
            "SELECT device,object FROM _coven_row_file_refs WHERE table_name=?1 AND key=?2",
            params![key.0, key.1],
            |r| Ok((r.get::<_, DeviceId>(0)?, r.get::<_, ObjectId>(1)?)),
        )?
        .into_iter()
        .collect();
    for (device, object) in previous.difference(&references) {
        db.execute(
            "DELETE FROM _coven_row_file_refs WHERE device=?1 AND object=?2 AND table_name=?3 AND key=?4",
            params![device, object, key.0, key.1],
        )?;
    }
    for (device, object) in references.difference(&previous) {
        db.execute(
            "INSERT INTO _coven_row_file_refs(device,object,table_name,key) VALUES(?1,?2,?3,?4)",
            params![device, object, key.0, key.1],
        )?;
    }
    let id = file_table::file_of_key(&key.1)?;
    let shown = displayed
        .map(|row| coven_database_base::file_table::Record::decode(&row.values))
        .transpose()?;
    let cached = cached(db, id)?;
    match &shown {
        Some(coven_database_base::file_table::Record {
            place: Place::Cloud(location),
            hash: Some(hash),
            namespace,
            ..
        }) => db.execute(
            "INSERT INTO _coven_stored_files(file,namespace,device,object,object_path,hash) VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(file) DO UPDATE SET namespace=excluded.namespace,device=excluded.device,object=excluded.object,object_path=excluded.object_path,hash=excluded.hash
             WHERE namespace!=excluded.namespace OR device!=excluded.device OR object!=excluded.object OR hash!=excluded.hash",
            params![
                id,
                namespace,
                location.uploader(),
                location.object(),
                crate::files::cache_records::object_path(location.uploader(), location.object()),
                hash.as_bytes().as_slice()
            ],
        )?,
        _ => db.execute("DELETE FROM _coven_stored_files WHERE file=?1", [id])?,
    };
    settle_record(db, call, id, cached, shown.as_ref(), kept, audience.as_ref())
}

/// The namespace and object path of the stored bytes a file's record named as
/// this device last recorded it, before its stored file is brought up to
/// date.
pub fn cached(db: &StoreSql, file: FileId) -> Result<Option<(String, String)>, DbError> {
    Ok(db
        .query(
            "SELECT namespace,object_path FROM _coven_stored_files WHERE file=?1",
            [file],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
        .pop())
}

/// What this device keeps for a file once its stored file is up to date
/// with `shown`, the record the app's table shows, and `kept`, whether any
/// audience still has the record, in `audience`, none once no merge record
/// of it is left: the cached bytes of stored bytes it named, `cached`, a
/// request to keep it whole, its original, its upload and coven's copy. A
/// file with none of these has nothing to settle.
pub fn settle_record(
    db: &StoreSql,
    call: &StoreCall<'_>,
    id: FileId,
    cached: Option<(String, String)>,
    shown: Option<&coven_database_base::file_table::Record>,
    kept: bool,
    audience: Option<&coven_merge::Audience>,
) -> Result<(), DbError> {
    let leaving = !matches!(
        shown,
        Some(coven_database_base::file_table::Record { place: Place::Cloud(_), hash: Some(_), .. })
    );
    // The cache keeps a stored file's bytes only while a record here names
    // them: the last one going takes their cached copies, pinned or not,
    // whose bytes go once the writer is free (§17.8, Appendix C.3).
    if let Some((namespace, object)) = cached {
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_stored_files WHERE namespace=?1 AND object_path=?2)",
            params![namespace, object],
            |r| r.get::<_, bool>(0),
        )? {
            crate::files::cache_records::remove_entries(db, &namespace, &object)?;
            crate::files::cache_records::remove_partial(db, &namespace, &object)?;
        }
        // A file off its stored bytes can't be kept whole here: a request
        // to keep it ends (§17.8).
        if leaving {
            crate::files::file_pins::end(db, id)?;
        }
    }
    // Its original, coven's copy and their hashes go once no reset can
    // bring back a record that needs them (§17.11).
    crate::merge::reset_bytes::changed(db, call, id, shown, kept, audience)?;
    if !kept {
        // The record's file is gone from this device: no upload switches
        // it, an upload no other file shares is left for the upload worker
        // to retire (§17.9), and no move lists it (§17.3).
        crate::files::file_queue::forget(db, id)?;
        coven_database_base::file_moves::forget(db, id)?;
        crate::files::file_pins::end(db, id)?;
    }
    Ok(())
}

/// A file on another device only has no original here: this device forgets
/// the one it recorded, which it never touches, unless coven wrote it to make
/// the file device-only here and that switch lost to the other device's
/// (§17.3). Such a copy is the losing download: it is recorded for removal,
/// and goes once the writer is free if it is as coven left it (Appendix C.3).
pub fn elsewhere(db: &StoreSql, file: FileId) -> Result<(), DbError> {
    let paths = db.query("SELECT path FROM _coven_user_files WHERE file=?1", [file], |r| {
        r.get::<_, Vec<u8>>(0)
    })?;
    if paths.is_empty() {
        return Ok(());
    }
    for path in paths {
        crate::files::folder_copies::lose(db, &path, file)?;
    }
    coven_database_base::user_file::forget(db, file)?;
    Ok(())
}

/// Schema changes can rename or drop every file column. Rebuild every
/// affected row's file references inside that migration, over `schema`, the
/// schema the migrations left, with the file columns of `tables`.
pub fn migrate(
    db: &StoreSql,
    call: &StoreCall<'_>,
    tables: &[coven_database_base::SyncedTable],
    schema: &Schema,
) -> Result<BTreeSet<FileId>, DbError> {
    let schema = WriteSchema::of(db, call, tables.to_vec(), schema.clone())?;
    let mut released = BTreeSet::new();
    let keys = db.query("SELECT DISTINCT table_name,key FROM _coven_file_references", [], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
    })?;
    let mut refreshed = BTreeSet::new();
    for key in keys {
        released.extend(refresh(db, call, &schema, &key, &Merged::new())?);
        refreshed.insert(key);
    }
    for declaration in tables.iter().filter(|table| !table.files.is_empty()) {
        let keys = db.query(
            "SELECT key FROM _coven_rows WHERE table_name=?1 UNION SELECT key FROM _coven_lost WHERE table_name=?1",
            [&declaration.name],
            |r| r.get::<_, Vec<u8>>(0),
        )?;
        for key in keys {
            let key = (declaration.name.clone(), key);
            if refreshed.insert(key.clone()) {
                released.extend(refresh(db, call, &schema, &key, &Merged::new())?);
            }
        }
    }
    Ok(released)
}

/// Add the stored file that `value` may name to `references`.
// A historical value need not belong to a current file declaration. Recognize
// the complete canonical encoding; all other text is ordinary application data.
pub fn potential_reference(value: &Value, references: &mut BTreeSet<(DeviceId, ObjectId)>) {
    if let Value::Text(text) = value {
        if let Ok(reference) = FileReference::decode(text) {
            references.insert((reference.device, reference.object));
        }
    }
}

/// The stored paths a local write's record updates move off: the coordinates
/// each updated record held before the write, read from `store`, the
/// pre-write merge state. An update carries no value it replaced (D5.5), so
/// these come from the device's own state, before the write applies.
pub fn replaced(
    store: &crate::merge::merge_store::MergeStore<'_>,
    record: &coven_format::write::WriteRecord,
) -> Result<BTreeSet<(DeviceId, ObjectId)>, DbError> {
    let mut references = BTreeSet::new();
    for row in record.parts.iter().flat_map(|part| &part.rows) {
        if !file_table::is_files(&row.row.table)
            || !matches!(row.change.operation, coven_merge::Operation::Update(_))
        {
            continue;
        }
        if let Some(cell) = store.row(&row.row)?.state.cells().get(COORDINATES) {
            value(&cell.value.value, &mut references)?;
        }
    }
    Ok(references)
}

/// Queue creation retains, in the same transaction, the paths the write names
/// and the paths it moves its records off (`replaced`), so the bytes stay
/// while the write waits (§17.10). Original paths survive schema changes
/// until publication removes the queue row.
pub fn queued(
    db: &StoreSql,
    record: &coven_format::write::WriteRecord,
    replaced: BTreeSet<(DeviceId, ObjectId)>,
) -> Result<(), DbError> {
    let mut references = replaced;
    for row in record.parts.iter().flat_map(|part| &part.rows) {
        if let coven_merge::Operation::Insert(columns) | coven_merge::Operation::Update(columns) =
            &row.change.operation
        {
            for column in columns.values() {
                potential_reference(&column.value, &mut references);
            }
        }
        for value in row.old.values() {
            potential_reference(value, &mut references);
        }
    }
    for (device, object) in references {
        db.execute("INSERT INTO _coven_queued_file_refs(device,object,writer,number) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",params![device,object,record.header.position.device,record.header.position.number.to_be_bytes()])?;
    }
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_row_file_refs SELECT device,substr(key,1,16),tab,key FROM fixture;
         INSERT INTO _coven_stored_files SELECT 'file_' || i,audience,device,substr(key,17,16),'file_' || i,key FROM fixture;
         INSERT INTO _coven_file_references SELECT 'file_' || i,tab,key,'column_' || i FROM fixture;
         INSERT INTO _coven_lost_files SELECT 'file_' || id,id FROM _coven_lost;
         INSERT INTO _coven_unreferenced_files SELECT 'file_' || i FROM fixture;
         INSERT INTO _coven_queued_file_refs SELECT device,substr(key,1,16),device,n FROM fixture;
         INSERT INTO _coven_undoable_files SELECT 'file_' || i,audience,
           CASE WHEN i%2=1 THEN n END,CASE WHEN i%2=0 THEN n END,i%4=0 FROM fixture;
         INSERT INTO _coven_reset_bounds SELECT 'audience_' || i,n FROM fixture;",
    )
    .unwrap();
}

/// Set the object of some of the fixture's stored files to other bytes and
/// delete others, so the audit can check that coven's triggers update the
/// tables they write from the stored files
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn change_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "UPDATE _coven_stored_files SET object=zeroblob(16) WHERE CAST(substr(file,6) AS INTEGER)%5=0;
         DELETE FROM _coven_stored_files WHERE CAST(substr(file,6) AS INTEGER)%7=0;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("file_protection.rs", "SELECT DISTINCT table_name,key FROM _coven_file_references", "_coven_file_references") =>
    Some("once per migration: rebuild every referencing row's file references"),
("file_protection.rs", "DELETE FROM _coven_unreferenced_files WHERE EXISTS( SELECT 1 FROM _coven_file_references AS r WHERE r.file=_coven_unreferenced_files.file) OR EXISTS(SELECT 1 FROM _coven_lost_references AS n WHERE n.file=_coven_unreferenced_files.file) OR NOT EXISTS(SELECT 1 FROM main.coven_files AS f WHERE f.id=_coven_unreferenced_files.file)", "_coven_unreferenced_files") =>
    Some("files waiting for their records' delete: those concurrent removals, a migration or a record that arrives with no reference leave, normally none, those of a circle the member left, which stay, and, in a transaction that brings file records, up to one for each until a row names it, so each local write, slot, load and migration goes through them"),
("file_protection.rs", "SELECT u.file,f.audience FROM _coven_unreferenced_files AS u JOIN main.coven_files AS f ON f.id=u.file WHERE NOT EXISTS(SELECT 1 FROM _coven_file_references AS r WHERE r.file=u.file) AND NOT EXISTS(SELECT 1 FROM _coven_lost_references AS n WHERE n.file=u.file)", "u") =>
    Some("settling reads every file that waits for its record's delete: those concurrent removals, a migration or a record that arrives with no reference leave, normally none, and those of a circle the member left"),
("reset_bytes.rs", "DELETE FROM _coven_undoable_files WHERE past=1 RETURNING file", "_coven_undoable_files") =>
    Some("its partial index holds only the changes the reset bound reached, each of which the statement deletes"),
        _ => None,
    }
}
