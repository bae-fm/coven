//! What an accepted change held of its row, once the row doesn't show it
//! (§9.5, §16.7).
//!
//! A change holds something of its row while it sets a cell or supplies the
//! row's generation, which the merge rows say. An accepted change that holds
//! nothing has an entry instead: its write, its row and where it ended. A
//! source counts for a write when it holds something, or has an entry whose
//! end the write had not read. Each foreign key of a column that a change set
//! has a record of the same shape, since a row can lose one and keep the rest,
//! and that entry has the reference as the change wrote it.
//!
//! An entry has the names its write used, as a source that a write names does,
//! so no migration renames one.

use crate::merge::merge_store::MergeStore;
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, encoded};
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_metadata::StoredWrite;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{source_names, DbError};
use coven_format::snapshot_rows::{PastChange, PastReference, Stop, WrittenReference};
use coven_format::write::{RowChange, WriteHeader};
use coven_format::write_sources::{CellSource, ChangeId};
use coven_format::{merge_fields, value::Value};
use coven_merge::{
    Audience, ColumnValue, ForeignKey, Operation, RowId, RowState, RowUpdate, Slot, WriteId,
};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// Where the changes that a row's new state holds nothing of ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The landed rows lost them.
    Landed(Stop),
    /// This device's unsent write of this number hides them: the landed rows
    /// have them still.
    Queued(u64),
}

impl End {
    /// Whether `write` has its place before this end. A migration's write
    /// holds values in its device's rows before its place in the order, so it
    /// can lose them there and get them back; it ends in no such state.
    fn follows(self, id: WriteId, write: &StoredWrite) -> bool {
        write.slot.is_some()
            || match self {
                Self::Landed(_) => false,
                Self::Queued(number) => id.number < number,
            }
    }

    /// As the entries' tables keep it.
    fn stored(self) -> Option<Vec<u8>> {
        match self {
            Self::Landed(stop) => Some(crate::history::forget_records::stop_bytes(stop)),
            Self::Queued(_) => None,
        }
    }
}

/// Whether the write of `header` had not read the shared state of `audience`
/// through the end `ended` of an entry there. No write had read an end with no
/// slot.
fn unread(
    db: &StoreSql,
    header: &WriteHeader,
    audience: &Audience,
    ended: Option<Vec<u8>>,
) -> Result<bool, DbError> {
    let Some(slot) = ended.filter(|slot| !slot.is_empty()) else {
        return Ok(true);
    };
    let slot = counter(slot)?;
    // No write had read an audience's shared state past what its header says.
    if slot > header.read_through {
        return Ok(true);
    }
    let shared = crate::history::shared_reads::SharedReads::read(db)?;
    Ok(slot > shared.through(audience, header.position, header.read_through))
}

/// A write as its entries name it.
struct Named<'a> {
    write: WriteId,
    ordinal: i64,
    version: u32,
    table: &'a str,
    key: &'a [u8],
    audience: &'a Audience,
}

impl<'a> Named<'a> {
    /// The change of `row` by the write `stored`, which named its table `table`.
    fn of(write: WriteId, stored: &StoredWrite, table: &'a str, row: &'a RowId) -> Self {
        Self {
            write,
            ordinal: stored.ordinal,
            version: stored.schema_version,
            table,
            key: &row.key,
            audience: &row.audience,
        }
    }
}

/// Add the entry of a change that holds nothing. A landed end takes the
/// place of one this device's queue gave, and no snapshot needs the leaves
/// of its cells any more.
fn end_change(db: &StoreSql, named: &Named<'_>, end: End) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_past_changes(write_id,table_name,key,audience,ended) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(write_id,table_name,key,audience) DO UPDATE SET ended=excluded.ended WHERE ended IS NULL AND excluded.ended IS NOT NULL",
        params![named.ordinal, named.table, named.key, named.audience, end.stored()],
    )?;
    if let End::Landed(_) = end {
        let row = RowId {
            table: named.table.to_owned(),
            key: named.key.to_vec(),
            audience: named.audience.clone(),
        };
        crate::history::authorship::settle(db, named.write, &row, false, true)?;
    }
    Ok(())
}

/// Add the entry of a reference that the row doesn't show as it was written.
fn end_reference(
    db: &StoreSql,
    named: &Named<'_>,
    column: &str,
    foreign_key: &ForeignKey,
    incarnation: u64,
    written: &WrittenReference,
    end: End,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_past_references(write_id,table_name,key,audience,column_name,foreign_key,incarnation,reference,ended) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
         ON CONFLICT(write_id,table_name,key,audience,column_name,foreign_key) DO UPDATE SET ended=excluded.ended WHERE ended IS NULL AND excluded.ended IS NOT NULL",
        params![
            named.ordinal,
            named.table,
            named.key,
            named.audience,
            column,
            encoded(merge_fields::encode_foreign_key(foreign_key))?,
            incarnation.to_be_bytes().as_slice(),
            encoded(merge_fields::encode_reference(written))?,
            end.stored()
        ],
    )?;
    Ok(())
}

/// The reference `written` through a foreign key that versions `from` and `to`
/// both have, with its parent's table as version `to` names it.
fn reference_at(
    db: &StoreSql,
    from: u32,
    to: u32,
    mut written: WrittenReference,
) -> Result<WrittenReference, DbError> {
    if from != to {
        if let Some(parent) = &mut written.parent {
            parent.row.table = source_names::table(db, from, &parent.row.table, to)?
                .ok_or(DbError::DamagedDatabase)?;
        }
    }
    Ok(written)
}

/// What a cell has for `foreign_key`.
fn reference(cell: &ColumnValue<Value>, foreign_key: &ForeignKey) -> WrittenReference {
    WrittenReference { value: cell.value.clone(), parent: cell.parents.get(foreign_key).cloned() }
}

/// The write of `header`, whose applied-write row is `ordinal`, moved rows
/// from what `store` has of them to `updates`. Each change that held something
/// of a row and holds nothing now gets its entry, and so does each reference
/// the row shows no more. `accepted` are the write's own accepted changes as
/// their author wrote them: one that holds nothing on arrival gets its entry
/// at once, and so does each of its references that the row can't show.
pub fn merged<'c>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    store: &MergeStore<'_>,
    header: &WriteHeader,
    ordinal: i64,
    accepted: impl IntoIterator<Item = &'c RowChange>,
    updates: &BTreeMap<RowId, RowUpdate<Value>>,
    end: End,
) -> Result<(), DbError> {
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    for (row, update) in updates {
        replaced(db, schema, store, header, version, &store.row(row)?.state, &update.state, end)?;
    }
    for change in accepted {
        arrived(db, schema, version, header, ordinal, change, updates, end)?;
    }
    Ok(())
}

/// The entries of the other writes that a row lost between `before` and
/// `after`, both in the names of the current `version`.
fn replaced(
    db: &StoreSql,
    schema: &WriteSchema,
    store: &MergeStore<'_>,
    header: &WriteHeader,
    version: u32,
    before: &RowState<Value>,
    after: &RowState<Value>,
    end: End,
) -> Result<(), DbError> {
    let row = before.row();
    let holding = crate::history::forget_records::current(after);
    for write in crate::history::forget_records::current(before) {
        if write == header.position || holding.contains(&write) {
            continue;
        }
        let stored = store.write(write);
        if !end.follows(write, &stored) {
            continue;
        }
        let table = source_names::table(db, version, &row.table, stored.schema_version)?
            .ok_or(DbError::DamagedDatabase)?;
        end_change(db, &Named::of(write, &stored, &table, row), end)?;
    }
    let table = schema
        .schema
        .tables
        .get(&row.table.to_ascii_lowercase())
        .ok_or(DbError::DamagedDatabase)?;
    for (column, cell) in before.cells() {
        if cell.write == header.position || after.cells().get(column) == Some(cell) {
            continue;
        }
        let mut keys = table.foreign_keys_of(column).peekable();
        if keys.peek().is_none() {
            continue;
        }
        let stored = store.write(cell.write);
        if !end.follows(cell.write, &stored) {
            continue;
        }
        let authored = source_names::table(db, version, &row.table, stored.schema_version)?
            .ok_or(DbError::DamagedDatabase)?;
        let named = Named::of(cell.write, &stored, &authored, row);
        for key in keys {
            let key = schema.schema.foreign_key(table, key);
            lost_reference(
                db,
                &named,
                version,
                &row.table,
                column,
                &key,
                before.generation(),
                reference(&cell.value, &key),
                end,
            )?;
        }
    }
    Ok(())
}

/// Add the entry of the reference that a cell had as version `from` names
/// it, under the names of this entry's write. A foreign key whose tables
/// and columns that write's version lacks is one it wrote nothing through.
fn lost_reference(
    db: &StoreSql,
    named: &Named<'_>,
    from: u32,
    table: &str,
    column: &str,
    key: &ForeignKey,
    incarnation: u64,
    shown: WrittenReference,
    end: End,
) -> Result<(), DbError> {
    let to = named.version;
    let Some(key) = source_names::foreign_key(db, from, to, table, named.table, key)? else {
        return Ok(());
    };
    let column = source_names::column(db, from, table, column, to, named.table)?
        .ok_or(DbError::DamagedDatabase)?;
    let written = reference_at(db, from, to, shown)?;
    end_reference(db, named, &column, &key, incarnation, &written, end)
}

/// The entries of the accepted `change` of the write of `header`: what it
/// wrote and the rows in `updates` don't show.
fn arrived(
    db: &StoreSql,
    schema: &WriteSchema,
    version: u32,
    header: &WriteHeader,
    ordinal: i64,
    change: &RowChange,
    updates: &BTreeMap<RowId, RowUpdate<Value>>,
    end: End,
) -> Result<(), DbError> {
    let row = &change.row;
    let from = header.schema_version;
    let named = Named {
        write: header.position,
        ordinal,
        version: from,
        table: &row.table,
        key: &row.key,
        audience: &row.audience,
    };
    let table = source_names::table(db, from, &row.table, version)?;
    let after = table
        .as_ref()
        .and_then(|table| updates.get(&RowId { table: table.clone(), ..row.clone() }))
        .map(|update| &update.state);
    if !after.is_some_and(|after| {
        crate::history::forget_records::current(after).contains(&header.position)
    }) {
        end_change(db, &named, end)?;
    }
    let (Operation::Insert(columns) | Operation::Update(columns)) = &change.change.operation else {
        return Ok(());
    };
    let authored = schema.retained_before(from).unwrap_or(&schema.schema);
    let authored_table =
        authored.tables.get(&row.table.to_ascii_lowercase()).ok_or(DbError::DamagedDatabase)?;
    let incarnation = change.change.incarnation().map_err(coven_format::Error::Merge)?;
    for (column, value) in columns {
        for key in authored_table.foreign_keys_of(column) {
            let key = authored.foreign_key(authored_table, key);
            let written = reference(value, &key);
            let shown = match (&table, after) {
                (Some(table), Some(after)) => shows(
                    db,
                    schema,
                    (from, version),
                    header.position,
                    (&row.table, table),
                    column,
                    &key,
                    after,
                )?,
                _ => None,
            };
            let kept = match shown {
                Some(shown) => shown == reference_at(db, from, version, written.clone())?,
                None => false,
            };
            if !kept {
                end_reference(db, &named, column, &key, incarnation, &written, end)?;
            }
        }
    }
    Ok(())
}

/// What the row `after` has of the reference that `write`, made at the first
/// version, wrote in `column` through `key`, when it sets that cell and the
/// current schema has the key.
fn shows(
    db: &StoreSql,
    schema: &WriteSchema,
    (from, version): (u32, u32),
    write: WriteId,
    (authored, table): (&str, &str),
    column: &str,
    key: &ForeignKey,
    after: &RowState<Value>,
) -> Result<Option<WrittenReference>, DbError> {
    let Some(column) = source_names::column(db, from, authored, column, version, table)? else {
        return Ok(None);
    };
    let Some(cell) = after.cells().get(&column).filter(|cell| cell.write == write) else {
        return Ok(None);
    };
    let Some(key) = source_names::foreign_key(db, from, version, authored, table, key)? else {
        return Ok(None);
    };
    Ok(declares(schema, table, &key).then(|| reference(&cell.value, &key)))
}

/// Whether the current schema's `table` has the foreign key `key`.
fn declares(schema: &WriteSchema, table: &str, key: &ForeignKey) -> bool {
    schema.schema.tables.get(&table.to_ascii_lowercase()).is_some_and(|table| {
        table.foreign_keys.iter().any(|declared| schema.schema.foreign_key(table, declared) == *key)
    })
}

/// A migration from version `from`, whose schema was `before`, carried the
/// landed state of a row kept apart from the queue from `old` to `new`, or
/// dropped its table. Each landed change that held something of the row and
/// holds nothing now gets its entry, and so does each reference the row shows
/// no more. No slot gave the migration, so none dates them (§18.5).
pub fn migrated(
    db: &StoreSql,
    schema: &WriteSchema,
    from: u32,
    before: &Schema,
    old: &RowState<Value>,
    new: Option<&RowState<Value>>,
) -> Result<(), DbError> {
    let version = *schema.versions.end();
    let end = End::Landed(Stop::Pending);
    let row = old.row();
    let holding = new.map(crate::history::forget_records::current).unwrap_or_default();
    let named = |write| -> Result<Option<(StoredWrite, String)>, DbError> {
        let stored = coven_database_base::write_metadata::stored_write(db, write)?
            .ok_or(DbError::DamagedDatabase)?;
        if !end.follows(write, &stored) {
            return Ok(None);
        }
        let table = source_names::table(db, from, &row.table, stored.schema_version)?
            .ok_or(DbError::DamagedDatabase)?;
        Ok(Some((stored, table)))
    };
    for write in crate::history::forget_records::current(old) {
        if holding.contains(&write) {
            continue;
        }
        if let Some((stored, table)) = named(write)? {
            end_change(db, &Named::of(write, &stored, &table, row), end)?;
        }
    }
    let table =
        before.tables.get(&row.table.to_ascii_lowercase()).ok_or(DbError::DamagedDatabase)?;
    for (column, cell) in old.cells() {
        for key in table.foreign_keys_of(column) {
            let key = before.foreign_key(table, key);
            let shown = reference(&cell.value, &key);
            let after = match new {
                Some(new) => shows(
                    db,
                    schema,
                    (from, version),
                    cell.write,
                    (&row.table, &new.row().table),
                    column,
                    &key,
                    new,
                )?,
                None => None,
            };
            if let Some(after) = after {
                if after == reference_at(db, from, version, shown.clone())? {
                    continue;
                }
            }
            if let Some((stored, table)) = named(cell.write)? {
                lost_reference(
                    db,
                    &Named::of(cell.write, &stored, &table, row),
                    from,
                    &row.table,
                    column,
                    &key,
                    old.generation(),
                    shown,
                    end,
                )?;
            }
        }
    }
    Ok(())
}

/// The cells that a migration is about to delete.
pub enum Dropping<'a> {
    /// Those of every row of a table.
    Table(&'a str),
    /// Those of the column with this id.
    Column(&'a str, i64),
}

/// A migration from version `from` is about to delete `dropping` from the rows
/// that show the queue's changes. Each change that holds nothing then, and that
/// the landed rows gave no entry, gets one of the queue's.
pub fn dropping(db: &StoreSql, from: u32, dropping: &Dropping<'_>) -> Result<(), DbError> {
    let table = match dropping {
        Dropping::Table(table) | Dropping::Column(table, _) => *table,
    };
    let mut authored = BTreeMap::new();
    let mut ended = |r: &sqlive::rusqlite::Row<'_>| {
        hosted(|| -> Result<(), DbError> {
            let version: u32 = r.get(3).map_err(DbError::from)?;
            let name = match authored.entry(version) {
                std::collections::btree_map::Entry::Occupied(name) => name.into_mut(),
                std::collections::btree_map::Entry::Vacant(name) => name.insert(
                    source_names::table(db, from, table, version)?
                        .ok_or(DbError::DamagedDatabase)?,
                ),
            };
            db.execute(
                "INSERT INTO _coven_past_changes(write_id,table_name,key,audience,ended) VALUES(?1,?2,?3,?4,NULL) ON CONFLICT DO NOTHING",
                params![
                    r.get::<_, i64>(0).map_err(DbError::from)?,
                    &*name,
                    r.get::<_, Vec<u8>>(1).map_err(DbError::from)?,
                    r.get::<_, Audience>(2).map_err(DbError::from)?
                ],
            )?;
            Ok(())
        })
    };
    match dropping {
        Dropping::Table(table) => db.for_each(
            "SELECT c.write_id,r.key,r.audience,w.schema_version
             FROM _coven_rows r JOIN _coven_cells c ON c.row_id=r.id JOIN _coven_writes w ON w.id=c.write_id WHERE r.table_name=?1
             UNION SELECT r.write_id,r.key,r.audience,w.schema_version FROM _coven_rows r JOIN _coven_writes w ON w.id=r.write_id
               WHERE r.table_name=?1 AND NOT EXISTS(SELECT 1 FROM _coven_rows l WHERE l.table_name=r.table_name AND l.key=r.key AND l.audience=r.audience AND l.generation>r.generation)",
            [table],
            &mut ended,
        ),
        Dropping::Column(table, column) => db.for_each(
            "SELECT DISTINCT c.write_id,r.key,r.audience,w.schema_version
             FROM _coven_rows r JOIN _coven_cells c ON c.row_id=r.id JOIN _coven_writes w ON w.id=c.write_id
             WHERE r.table_name=?1 AND c.column_id=?2 AND r.write_id<>c.write_id
               AND NOT EXISTS(SELECT 1 FROM _coven_cells o WHERE o.row_id=c.row_id AND o.write_id=c.write_id AND o.column_id<>c.column_id)",
            params![table, column],
            &mut ended,
        ),
    }
    .map_err(Hosted::into_inner)
}

/// How a source that a write names stands for that write (§9.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    /// It holds something of its row, or ended where the write had not read.
    Counts,
    /// Its write landed, or waits in this device's queue, and it holds
    /// nothing and has no entry that the write had not read: it was refused,
    /// or the write claims to build on what its author had seen replaced.
    Dropped,
    /// Its write hasn't landed: the evidence is still unavailable.
    Unknown,
}

/// How `source`, whose write's stored row is `stored`, stands for the write of
/// `header`.
fn standing(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
    stored: Option<&StoredWrite>,
) -> Result<Standing, DbError> {
    let Some(stored) = stored else {
        return landed(db, header, source);
    };
    let row = &source.row;
    let entry = db
        .query(
            "SELECT ended FROM _coven_past_changes WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4",
            params![stored.ordinal, row.table, row.key, &row.audience],
            |r| r.get::<_, Option<Vec<u8>>>(0),
        )?
        .pop();
    if let Some(ended) = entry {
        return Ok(if unread(db, header, &row.audience, ended)? {
            Standing::Counts
        } else {
            Standing::Dropped
        });
    }
    if holds(db, call, stored, row)? {
        return Ok(Standing::Counts);
    }
    if stored.slot.is_none() {
        // This device's own write, waiting for its slot.
        return Ok(Standing::Dropped);
    }
    landed(db, header, source)
}

/// How a source stands that this device has nothing of: dropped once its write
/// landed, which its device's later writes show.
fn landed(db: &StoreSql, header: &WriteHeader, source: &ChangeId) -> Result<Standing, DbError> {
    Ok(if coven_database_base::write_metadata::landed_before(db, source.write, header.position)? {
        Standing::Dropped
    } else {
        Standing::Unknown
    })
}

/// Whether the write `stored` sets a cell of the row it named `row`, or
/// supplies its generation.
pub(crate) fn holds(
    db: &StoreSql,
    call: &StoreCall<'_>,
    stored: &StoredWrite,
    row: &RowId,
) -> Result<bool, DbError> {
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let Some(table) = source_names::table(db, stored.schema_version, &row.table, version)? else {
        return Ok(false);
    };
    Ok(db
        .query(
            "SELECT write_id=?4 OR EXISTS(SELECT 1 FROM _coven_cells c WHERE c.row_id=r.id AND c.write_id=?4)
             FROM _coven_rows r WHERE table_name=?1 AND key=?2 AND audience=?3 ORDER BY generation DESC LIMIT 1",
            params![table, row.key, &row.audience, stored.ordinal],
            |r| r.get(0),
        )?
        .pop()
        .unwrap_or(false))
}

/// Whether this device has `change` as accepted: it holds something of its row,
/// or has an entry. This holds for a change whose entry no device can have
/// forgotten yet.
pub fn accepted(db: &StoreSql, call: &StoreCall<'_>, change: &ChangeId) -> Result<bool, DbError> {
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, change.write)? else {
        return Ok(false);
    };
    let row = &change.row;
    let entry: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_past_changes WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4)",
        params![stored.ordinal, row.table, row.key, &row.audience],
        |r| r.get(0),
    )?;
    Ok(entry || holds(db, call, &stored, row)?)
}

/// Whether the row of `source`, which a change names for the row's generation
/// `generation`, can have it from there. A rebuild runs a migration over other
/// rows than its device had, so a migration write may have made no such generation
/// (§9.5): the row then lacks it, or has it from a later write. Any other write
/// makes on each device what it made on its own.
pub fn founds(
    db: &StoreSql,
    call: &StoreCall<'_>,
    source: &ChangeId,
    generation: u64,
) -> Result<bool, DbError> {
    if !crate::history::shared_reads::migration_write(db, source.write)? {
        return Ok(true);
    }
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, source.write)? else {
        // Nothing here tells of it, and `counts` finds that.
        return Ok(true);
    };
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let row = &source.row;
    let Some(table) = source_names::table(db, stored.schema_version, &row.table, version)? else {
        return Ok(false);
    };
    let made = db
        .query(
            "SELECT w.timestamp FROM _coven_rows r JOIN _coven_writes w ON w.id=r.write_id
             WHERE r.table_name=?1 AND r.key=?2 AND r.audience=?3 AND r.generation=?4",
            params![table, row.key, &row.audience, generation.to_be_bytes().as_slice()],
            |r| r.get::<_, Vec<u8>>(0),
        )?
        .pop();
    Ok(match made {
        Some(made) => decoded(merge_fields::decode_timestamp(&made))? <= stored.timestamp,
        None => false,
    })
}

/// Whether `source` counts for the write of `header`. One whose write hasn't
/// landed waits.
pub fn counts(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
) -> Result<bool, DbError> {
    let stored = coven_database_base::write_metadata::stored_write(db, source.write)?;
    counts_stored(db, call, header, source, stored.as_ref())
}

/// [`counts`] of `source`, whose write's stored row is `stored`.
pub(crate) fn counts_stored(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
    stored: Option<&StoredWrite>,
) -> Result<bool, DbError> {
    match standing(db, call, header, source, stored)? {
        Standing::Counts => Ok(true),
        Standing::Dropped => Ok(false),
        Standing::Unknown => Err(DbError::MissingWriteSources(vec![source.clone()])),
    }
}

/// The reference that `setter` wrote through `key`, which the write of
/// `header` names as version `header.schema_version` does, in the row's
/// incarnation `incarnation`: from the setter's entry when it has one that
/// the write had not read, and otherwise from the row's cell while the setter
/// sets it and the current schema has the key (§9.6). The entry comes first:
/// a cell whose foreign key a migration dropped has no parent for it.
pub fn written(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    store: &MergeStore<'_>,
    header: &WriteHeader,
    table: &str,
    setter: &CellSource,
    key: &ForeignKey,
    incarnation: u64,
) -> Result<Option<WrittenReference>, DbError> {
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, setter.change.write)?
    else {
        return Ok(None);
    };
    let row = &setter.change.row;
    let (judged, from) = (header.schema_version, stored.schema_version);
    if let Some(named) = source_names::foreign_key(db, judged, from, table, &row.table, key)? {
        let entry = db
            .query(
                "SELECT incarnation,reference,ended FROM _coven_past_references
                 WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4 AND column_name=?5 AND foreign_key=?6",
                params![
                    stored.ordinal,
                    row.table,
                    row.key,
                    &row.audience,
                    setter.column,
                    encoded(merge_fields::encode_foreign_key(&named))?
                ],
                |r| {
                    Ok((
                        counter(r.get(0)?)?,
                        decoded(merge_fields::decode_reference(&r.get::<_, Vec<u8>>(1)?))?,
                        r.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                },
            )?
            .pop();
        if let Some((set_in, written, ended)) = entry {
            if unread(db, header, &row.audience, ended)? {
                return if set_in == incarnation {
                    reference_at(db, from, judged, written).map(Some)
                } else {
                    Ok(None)
                };
            }
        }
    }
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let Some(current) = source_names::table(db, from, &row.table, version)? else {
        return Ok(None);
    };
    let state = store.row(&RowId { table: current.clone(), ..row.clone() })?.state;
    if state.generation() != incarnation {
        return Ok(None);
    }
    let Some(key) = source_names::foreign_key(db, judged, version, table, &current, key)? else {
        return Ok(None);
    };
    let Some(column) =
        source_names::column(db, from, &row.table, &setter.column, version, &current)?
    else {
        return Ok(None);
    };
    match state.cells().get(&column) {
        Some(cell) if cell.write == setter.change.write && declares(schema, &current, &key) => {
            reference_at(db, version, judged, reference(&cell.value, &key)).map(Some)
        }
        _ => Ok(None),
    }
}

/// `row`'s landed state, or each row's, is put back: the entries that this
/// device's queue gave go, and folding the queue again gives them anew.
pub fn put_back(db: &StoreSql, call: &StoreCall<'_>, row: Option<&RowId>) -> Result<(), DbError> {
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    for table in ["_coven_past_changes", "_coven_past_references"] {
        let Some(row) = row else {
            db.execute(&format!("DELETE FROM {table} WHERE ended IS NULL"), [])?;
            continue;
        };
        for (ordinal, name, from) in db.query(
            &format!(
                "SELECT DISTINCT p.write_id,p.table_name,w.schema_version FROM {table} p JOIN _coven_writes w ON w.id=p.write_id
                 WHERE p.ended IS NULL AND p.key=?1 AND p.audience=?2"
            ),
            params![row.key, &row.audience],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, u32>(2)?)),
        )? {
            if source_names::table(db, from, &name, version)?.as_ref() != Some(&row.table) {
                continue;
            }
            db.execute(
                &format!(
                    "DELETE FROM {table} WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4 AND ended IS NULL"
                ),
                params![ordinal, name, row.key, &row.audience],
            )?;
        }
    }
    Ok(())
}

/// The unsent write `ordinal` lands: what this device's queue made of its own
/// changes goes, and landing decides them anew.
pub fn landing(db: &StoreSql, ordinal: i64) -> Result<(), DbError> {
    for table in ["_coven_past_changes", "_coven_past_references"] {
        db.execute(&format!("DELETE FROM {table} WHERE write_id=?1 AND ended IS NULL"), [ordinal])?;
    }
    Ok(())
}

/// Forget the entries of `audience` that ended at or below `through`, which
/// each write still to be judged there has read past (§16.7), and look again
/// at their writes' rows.
pub fn forget(db: &StoreSql, audience: &Audience, through: u64) -> Result<(), DbError> {
    let mut writes = BTreeSet::new();
    for table in ["_coven_past_changes", "_coven_past_references"] {
        writes.extend(db.query(
            &format!("DELETE FROM {table} WHERE audience=?1 AND ended>x'' AND ended<=?2 RETURNING write_id"),
            params![audience, through.to_be_bytes().as_slice()],
            |r| r.get::<_, i64>(0),
        )?);
    }
    look_again(db, writes)
}

/// Forget each entry of `audience`: a loaded snapshot brings its own, and
/// replaying the audience's slots over no rows makes them again.
pub fn forget_audience(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    let mut writes = BTreeSet::new();
    for table in ["_coven_past_changes", "_coven_past_references"] {
        writes.extend(db.query(
            &format!(
                "DELETE FROM {table} WHERE audience=?1 AND ended IS NOT NULL RETURNING write_id"
            ),
            [audience],
            |r| r.get::<_, i64>(0),
        )?);
        writes.extend(db.query(
            &format!("DELETE FROM {table} WHERE audience=?1 AND ended IS NULL RETURNING write_id"),
            [audience],
            |r| r.get::<_, i64>(0),
        )?);
    }
    look_again(db, writes)
}

/// Look again at whether the rows of `writes`, which lost entries, can go.
fn look_again(db: &StoreSql, writes: BTreeSet<i64>) -> Result<(), DbError> {
    writes.into_iter().try_for_each(|write| crate::history::forget_entries::look_again(db, write))
}

/// The ends a loaded snapshot may leave without a slot (§18.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingStops {
    /// The snapshot is that of the raise in this slot, where each of them
    /// happened for every device.
    At(Slot),
    /// The snapshot is for a raise still to come: this device's own rebuild
    /// made it.
    Stay,
    /// None: the snapshot is of a shared state no raise made.
    Refused,
}

/// Install a snapshot's entries for `audience` from the copies its install
/// staged in `temp._coven_install_past`, once `forget_audience` deleted this
/// device's and the snapshot's writes are kept.
pub fn install(db: &StoreSql, audience: &Audience, pending: PendingStops) -> Result<(), DbError> {
    let unslotted: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM temp._coven_install_past WHERE audience=?1 AND ended=x'')",
        [audience],
        |r| r.get(0),
    )?;
    match pending {
        PendingStops::At(raise) => {
            db.execute(
                "UPDATE temp._coven_install_past SET ended=?2 WHERE audience=?1 AND ended=x''",
                params![audience, raise.get().to_be_bytes().as_slice()],
            )?;
        }
        PendingStops::Refused if unslotted => {
            return Err(coven_database_base::snapshot_error::invalid(
                "a snapshot no raise made has a stop with no slot",
            ));
        }
        PendingStops::Stay | PendingStops::Refused => {}
    }
    db.execute(
        &format!(
            "INSERT INTO _coven_past_changes(write_id,table_name,key,audience,ended)
             SELECT (SELECT w.id FROM _coven_writes w WHERE {WRITE_DEVICE_SQL}=p.device AND w.number=p.number),table_name,key,audience,ended FROM temp._coven_install_past p WHERE audience=?1 AND column_name IS NULL"
        ),
        [audience],
    )?;
    db.execute(
        &format!(
            "INSERT INTO _coven_past_references(write_id,table_name,key,audience,column_name,foreign_key,incarnation,reference,ended)
             SELECT (SELECT w.id FROM _coven_writes w WHERE {WRITE_DEVICE_SQL}=p.device AND w.number=p.number),table_name,key,audience,column_name,foreign_key,incarnation,reference,ended FROM temp._coven_install_past p WHERE audience=?1 AND column_name IS NOT NULL"
        ),
        [audience],
    )?;
    crate::history::forget_entries::look_again_all(db)
}

/// Every entry of `audience` that the landed rows gave, in the order of a
/// snapshot's section 4 (format D7.3). Those of this device's queue are left
/// out: the landed rows show what they hide.
pub fn visit<E: From<DbError>>(
    db: &StoreSql,
    audience: &Audience,
    mut visit: impl FnMut(PastChange) -> Result<(), E>,
) -> Result<(), E> {
    // The entries of one change, whose foreign keys SQLite can't order.
    let mut change: Vec<PastChange> = Vec::new();
    let mut flush = |change: &mut Vec<PastChange>| -> Result<(), E> {
        change.sort_by_cached_key(PastChange::order);
        change.drain(..).try_for_each(&mut visit)
    };
    db.for_each(
        &format!(
            "SELECT {WRITE_DEVICE_SQL} AS device,w.number,p.table_name,p.key,p.ended,NULL,NULL,NULL,NULL
               FROM _coven_past_changes p JOIN _coven_writes w ON w.id=p.write_id WHERE p.audience=?1 AND p.ended IS NOT NULL
             UNION ALL
             SELECT {WRITE_DEVICE_SQL},w.number,p.table_name,p.key,p.ended,p.column_name,p.foreign_key,p.incarnation,p.reference
               FROM _coven_past_references p JOIN _coven_writes w ON w.id=p.write_id WHERE p.audience=?1 AND p.ended IS NOT NULL
             ORDER BY 1,2,3,4"
        ),
        [audience],
        |r| {
            hosted(|| -> Result<(), E> {
                let next = read(r, audience).map_err(DbError::from)?;
                if change.last().is_some_and(|last| last.change != next.change) {
                    flush(&mut change)?;
                }
                change.push(next);
                Ok(())
            })
        },
    )
    .map_err(Hosted::into_inner)?;
    flush(&mut change)
}

/// The entry that a row of [`visit`]'s statement has.
fn read(
    r: &sqlive::rusqlite::Row<'_>,
    audience: &Audience,
) -> sqlive::rusqlite::Result<PastChange> {
    let reference = match r.get::<_, Option<String>>(5)? {
        Some(column) => Some(PastReference {
            column,
            foreign_key: decoded(merge_fields::decode_foreign_key(&r.get::<_, Vec<u8>>(6)?))?,
            incarnation: counter(r.get(7)?)?,
            written: decoded(merge_fields::decode_reference(&r.get::<_, Vec<u8>>(8)?))?,
        }),
        None => None,
    };
    let row = RowId { table: r.get(2)?, key: r.get(3)?, audience: audience.clone() };
    let write = WriteId { device: r.get(0)?, number: counter(r.get(1)?)? };
    let ended = crate::history::forget_records::decode_stop(r.get(4)?)?;
    Ok(PastChange { change: ChangeId { write, row }, reference, ended })
}

/// Whether an entry names the write `ordinal`.
pub fn names(db: &StoreSql, ordinal: i64) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_past_changes WHERE write_id=?1) OR EXISTS(SELECT 1 FROM _coven_past_references WHERE write_id=?1)",
        [ordinal],
        |r| r.get(0),
    )?)
}

/// Fill the entries' tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_past_changes SELECT i,tab,key,audience,CASE WHEN i%3>0 THEN n END FROM fixture;
         INSERT INTO _coven_past_references SELECT i,tab,key,audience,'column_' || i,x'00',n,x'00',CASE WHEN i%3>0 THEN n END FROM fixture;",
    )
    .unwrap();
}

/// The full scans these statements' plans may contain, each with its reason,
/// as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    if file != "past_changes.rs" {
        return None;
    }
    match relation {
        "p" | "temp._coven_install_past" if template.contains("_coven_install_past") => {
            Some("installing writes every entry of the snapshot once")
        }
        "p" if template.contains("UNION ALL") => {
            Some("a snapshot writes every entry of its audience once")
        }
        "_coven_past_changes" | "_coven_past_references"
            if template == "DELETE FROM {table} WHERE ended IS NULL" =>
        {
            Some("putting every landed row back takes out every entry the queue gave")
        }
        _ => None,
    }
}
