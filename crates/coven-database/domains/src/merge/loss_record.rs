//! The common durable loss record and its snapshot projection.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, damaged, decoded, encoded};
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_format::{
    loss::{Loss, LossCause, LossValues},
    merge_fields,
};
use coven_merge::{Audience, Cell, ColumnValue, LostKey, LostValue, RowId, Rule, WriteId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// The SELECT of lost values that [`read`] reads.
pub const SELECT: &str = "SELECT l.table_name,l.key,l.audience,l.generation,c.column_name,l.value,l.set_by,l.replacement_kind,l.replaced_by,l.frozen,l.column_id,c.table_name,l.id FROM _coven_lost l LEFT JOIN _coven_columns c ON c.id=l.column_id";

/// The lost value of a row of [`SELECT`], and its id.
pub fn read_with_id(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<(i64, Loss)> {
    Ok((r.get(12)?, read(r)?))
}

/// `SELECT` over only the losses of the rows a `k(t,k,a)` list names, which the
/// statement's own `WITH` gives: each listed row is looked up through the row
/// index, where a plain `WHERE ... IN (SELECT ... FROM k)` scans `k` again.
pub fn select_listed() -> String {
    SELECT.replacen(
        " FROM _coven_lost l",
        " FROM k CROSS JOIN _coven_lost l ON l.audience=k.a AND l.table_name=k.t AND l.key=k.k",
        1,
    )
}

/// Every value the merge keeps as lost.
pub fn lost_values(sql: &StoreSql) -> Result<Vec<coven_database_base::LostValue>, DbError> {
    coven_database_base::live_reads::once(&lost_values_read(), sql)
}

/// The decoded lost cells and removed rows, by id.
pub fn lost_values_read() -> coven_database_base::live_reads::CovenRead<
    impl Send + 'static,
    Vec<coven_database_base::LostValue>,
> {
    let sql = format!("{SELECT} ORDER BY l.id");
    coven_database_base::live_reads::CovenRead::new(
        sql,
        coven_database_base::live_reads::unbound,
        read,
    )
    .then(|records| records.into_iter().map(coven_database_base::LostValue::from_record).collect())
}

/// A table holding loss records: this device's, or the losses a snapshot
/// view gathers for the counted state it publishes (`snapshot_view::gather`).
#[derive(Clone, Copy)]
pub enum LossTable {
    /// The table of kept losses.
    Stored,
    /// The table of losses a snapshot's view holds.
    SnapshotView,
}

/// A loss table's statements: its name, the lookup of a frozen loss equal to
/// the one being stored, and the store and delete of one record by id.
pub struct LossStatements {
    name: &'static str,
    frozen_id: &'static str,
    put: &'static str,
    delete: &'static str,
}

/// The statements over the kept losses.
pub const STORED: LossStatements = LossStatements {
    name: "_coven_lost",
    delete: "DELETE FROM _coven_lost WHERE id=?1",
    frozen_id: "SELECT (SELECT id FROM _coven_lost WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4 AND column_id IS ?5 AND set_by=?6 AND replacement_kind=?7 AND replaced_by=?8 AND frozen=1)",
    put: "INSERT INTO _coven_lost(id,table_name,key,audience,generation,column_id,value,set_by,replacement_kind,replaced_by,frozen) VALUES(?11,?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(id) DO UPDATE SET table_name=excluded.table_name,key=excluded.key,audience=excluded.audience,generation=excluded.generation,column_id=excluded.column_id,value=excluded.value,set_by=excluded.set_by,replacement_kind=excluded.replacement_kind,replaced_by=excluded.replaced_by,frozen=excluded.frozen RETURNING id",
};

/// The statements over a snapshot view's losses.
pub const SNAPSHOT_VIEW: LossStatements = LossStatements {
    name: "temp._coven_snapshot_losses",
    delete: "DELETE FROM temp._coven_snapshot_losses WHERE id=?1",
    frozen_id: "SELECT (SELECT id FROM temp._coven_snapshot_losses WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4 AND column_id IS ?5 AND set_by=?6 AND replacement_kind=?7 AND replaced_by=?8 AND frozen=1)",
    put: "INSERT INTO temp._coven_snapshot_losses(id,table_name,key,audience,generation,column_id,value,set_by,replacement_kind,replaced_by,frozen) VALUES(?11,?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(id) DO UPDATE SET table_name=excluded.table_name,key=excluded.key,audience=excluded.audience,generation=excluded.generation,column_id=excluded.column_id,value=excluded.value,set_by=excluded.set_by,replacement_kind=excluded.replacement_kind,replaced_by=excluded.replaced_by,frozen=excluded.frozen RETURNING id",
};

impl LossTable {
    /// The statements of this table.
    pub fn statements(self) -> LossStatements {
        match self {
            LossTable::Stored => STORED,
            LossTable::SnapshotView => SNAPSHOT_VIEW,
        }
    }
}

/// Pass each loss of `audience` in `table` to `visit`.
pub fn visit_table<E: From<DbError>>(
    database: &StoreSql,
    audience: &Audience,
    table: LossTable,
    mut visit: impl FnMut(Loss) -> Result<(), E>,
) -> Result<(), E> {
    let select = SELECT.replace("_coven_lost", table.statements().name);
    database.for_each(
        &format!("{select} WHERE l.audience=?1 ORDER BY l.table_name,l.key,l.generation,_coven_loss_order(c.column_name,l.set_by),l.frozen,CASE l.replacement_kind WHEN 'write' THEN 0 WHEN 'rules' THEN 1 WHEN 'excluded' THEN 2 WHEN 'dependency' THEN 3 ELSE 4 END,CASE WHEN l.replacement_kind IN ('excluded','dependency','unauthorized') THEN substr(l.replaced_by,1,16) END"),
        [audience],
        |r| hosted(|| visit(read(r).map_err(DbError::from)?)),
    ).map_err(Hosted::into_inner)
}

/// The lost value `r` holds.
pub fn read(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<Loss> {
    let row = coven_database_base::row_queries::read_identity(r)?;
    let generation = counter(r.get(3)?)?;
    let column: Option<String> = r.get(4)?;
    let column_id: Option<i64> = r.get(10)?;
    let column_table: Option<String> = r.get(11)?;
    if column_id.is_some() && (column.is_none() || column_table.as_ref() != Some(&row.table)) {
        return Err(damaged(0, sqlive::rusqlite::types::Type::Blob));
    }
    let value: Vec<u8> = r.get(5)?;
    let setter: Vec<u8> = r.get(6)?;
    let kind: String = r.get(7)?;
    let replacement: Vec<u8> = r.get(8)?;
    let values = match column {
        Some(column) => LossValues::Cell {
            column,
            cell: Cell {
                write: decoded(merge_fields::decode_write_id(&setter))?,
                value: decoded(merge_fields::decode_column_value(&value))?,
            },
        },
        None => {
            let columns = decoded(merge_fields::decode_columns(&value))?;
            let mut setters = decoded(merge_fields::decode_setters(&setter))?;
            let cells = columns
                .into_iter()
                .map(|(name, value)| {
                    let write = setters
                        .remove(&name)
                        .ok_or_else(|| damaged(0, sqlive::rusqlite::types::Type::Blob))?;
                    Ok((name, Cell { write, value }))
                })
                .collect::<sqlive::rusqlite::Result<_>>()?;
            if !setters.is_empty() {
                return Err(damaged(0, sqlive::rusqlite::types::Type::Blob));
            }
            LossValues::Row(cells)
        }
    };
    let cause = match kind.as_str() {
        "write" => LossCause::Write(decoded(merge_fields::decode_write_id(&replacement))?),
        "rules" => LossCause::Rules(decoded(merge_fields::decode_rules(&replacement))?),
        "excluded" => {
            let (write, version) = decoded(merge_fields::decode_exclusion(&replacement))?;
            LossCause::Excluded { write, version }
        }
        "dependency" => {
            let (write, sources) = decoded(merge_fields::decode_dependency(&replacement))?;
            LossCause::Dependency { write, sources }
        }
        "unauthorized" => {
            let (write, reason) = decoded(merge_fields::decode_unauthorized(&replacement))?;
            LossCause::NotAuthorized { write, reason }
        }
        _ => return Err(damaged(0, sqlive::rusqlite::types::Type::Blob)),
    };
    if !matches!(
        (&values, &cause),
        (LossValues::Cell { .. }, LossCause::Write(_))
            | (
                LossValues::Row(_),
                LossCause::Rules(_)
                    | LossCause::Excluded { .. }
                    | LossCause::Dependency { .. }
                    | LossCause::NotAuthorized { .. }
            )
    ) {
        return Err(damaged(0, sqlive::rusqlite::types::Type::Blob));
    }
    Ok(Loss { row, generation, frozen: r.get(9)?, values, cause })
}

/// Keep an existing local identity when freezing or dismissing part of a loss.
pub fn put(
    database: &StoreSql,
    call: &StoreCall<'_>,
    loss: &Loss,
    id: Option<i64>,
) -> Result<(), DbError> {
    put_table(database, call, loss, id, LossTable::Stored)
}

/// Write `loss` to `table`, over the row `id` when given. A frozen loss kept
/// in the stored table names its files (`file_protection::name_lost`).
pub fn put_table(
    database: &StoreSql,
    call: &StoreCall<'_>,
    loss: &Loss,
    id: Option<i64>,
    table: LossTable,
) -> Result<(), DbError> {
    let statements = table.statements();
    let (column, value, setter) = match &loss.values {
        LossValues::Cell { column, cell } => (
            Some(if loss.frozen {
                coven_database_base::row_queries::frozen_column(database, &loss.row.table, column)?
            } else {
                coven_database_base::transaction_constants::column_id(
                    database,
                    call,
                    &loss.row.table,
                    column,
                )?
            }),
            encoded(merge_fields::encode_column_value(&cell.value))?,
            encoded(merge_fields::encode_write_id(&cell.write))?,
        ),
        LossValues::Row(cells) => (
            None,
            encoded(merge_fields::encode_columns(
                &cells.iter().map(|(n, c)| (n.clone(), c.value.clone())).collect(),
            ))?,
            encoded(merge_fields::encode_setters(
                &cells.iter().map(|(n, c)| (n.clone(), c.write)).collect(),
            ))?,
        ),
    };
    let (kind, cause) = match &loss.cause {
        LossCause::Write(write) => ("write", encoded(merge_fields::encode_write_id(write))?),
        LossCause::Rules(rules) => ("rules", encoded(merge_fields::encode_rules(rules))?),
        LossCause::Excluded { write, version } => {
            ("excluded", encoded(merge_fields::encode_exclusion(*write, *version))?)
        }
        LossCause::Dependency { write, sources } => {
            ("dependency", encoded(merge_fields::encode_dependency(*write, sources))?)
        }
        LossCause::NotAuthorized { write, reason } => {
            ("unauthorized", encoded(merge_fields::encode_unauthorized(*write, reason))?)
        }
    };
    // A captured migration may name a frozen loss already present in the counted
    // prefix. Its immutable identity keeps one record when the queue is folded.
    let id = if id.is_none() && loss.frozen {
        database.query_row(
            statements.frozen_id,
            params![
                loss.row.table,
                loss.row.key,
                &loss.row.audience,
                loss.generation.to_be_bytes(),
                column,
                setter,
                kind,
                cause
            ],
            |r| r.get(0),
        )?
    } else {
        id
    };
    let id: i64 = database.query_row(
        statements.put,
        params![
            loss.row.table,
            loss.row.key,
            &loss.row.audience,
            loss.generation.to_be_bytes().as_slice(),
            column,
            value,
            setter,
            kind,
            cause,
            loss.frozen,
            id
        ],
        |r| r.get(0),
    )?;
    if loss.frozen && matches!(table, LossTable::Stored) {
        crate::merge::file_protection::name_lost(database, id, loss)?;
    }
    Ok(())
}

/// Delete the stored loss `id`, with the names of its files, and list each
/// file that leaves with no reference.
pub fn delete(database: &StoreSql, id: i64) -> Result<(), DbError> {
    let named = crate::merge::file_protection::unname_lost(database, id)?;
    database.execute(STORED.delete, [id])?;
    crate::merge::file_protection::list_released(database, named)
}

/// Store `row`'s lost cell `key` as `value` names it: over its loss `id`
/// when the row holds one, as a new loss otherwise.
pub fn put_write_loss(
    database: &StoreSql,
    call: &StoreCall<'_>,
    row: &RowId,
    key: &LostKey,
    value: &LostValue<Value>,
    id: Option<i64>,
) -> Result<(), DbError> {
    let bytes = encoded(merge_fields::encode_column_value(&value.value))?;
    let setter = encoded(merge_fields::encode_write_id(&key.write))?;
    let replaced_by = encoded(merge_fields::encode_write_id(&value.replaced_by))?;
    if let Some(id) = id {
        database.execute(
            "UPDATE _coven_lost SET value=?1,set_by=?2,replaced_by=?3 WHERE id=?4",
            params![bytes, setter, replaced_by, id],
        )?;
    } else {
        let column = coven_database_base::transaction_constants::column_id(
            database,
            call,
            &row.table,
            &key.column,
        )?;
        database.execute("INSERT INTO _coven_lost(table_name,key,audience,generation,column_id,value,set_by,replacement_kind,replaced_by) VALUES(?1,?2,?3,?4,?5,?6,?7,'write',?8)",params![row.table,row.key,&row.audience,value.incarnation.to_be_bytes().as_slice(),column,bytes,setter,replaced_by])?;
    }
    Ok(())
}

/// Store that `rules` took `row` out at `generation`, holding `columns` as
/// `setters` set them: over its active rules loss `id` when it has one, as a
/// new loss otherwise. An unchanged loss is left alone, so unchanged region
/// neighbors make no metadata writes or local trigger effects.
pub fn put_rules_loss(
    database: &StoreSql,
    row: &RowId,
    generation: u64,
    columns: &BTreeMap<String, ColumnValue<Value>>,
    setters: &BTreeMap<String, WriteId>,
    rules: &BTreeSet<Rule>,
    id: Option<i64>,
) -> Result<(), DbError> {
    let values = encoded(merge_fields::encode_columns(columns))?;
    let setters = encoded(merge_fields::encode_setters(setters))?;
    let rules = encoded(merge_fields::encode_rules(rules))?;
    match id {
        Some(id) => database.execute("UPDATE _coven_lost SET value=?1,set_by=?2,replaced_by=?3 WHERE id=?4 AND (value<>?1 OR set_by<>?2 OR replaced_by<>?3)",params![values,setters,rules,id])?,
        None => database.execute("INSERT INTO _coven_lost(table_name,key,audience,generation,column_id,value,set_by,replacement_kind,replaced_by) VALUES(?1,?2,?3,?4,NULL,?5,?6,'rules',?7)",params![row.table,row.key,&row.audience,generation.to_be_bytes().as_slice(),values,setters,rules])?,
    };
    Ok(())
}

/// Whether any loss is kept.
pub fn exists(database: &StoreSql) -> Result<bool, DbError> {
    Ok(database.query_row("SELECT EXISTS(SELECT 1 FROM _coven_lost)", [], |r| r.get(0))?)
}

/// Whether `loss` is the queue's: it keeps the change of a write that hasn't
/// landed. The counted state has none of these, so no kept state records one
/// and no snapshot carries one (§6.2).
pub fn queued(database: &StoreSql, loss: &Loss) -> Result<bool, DbError> {
    match loss.cause.change_write() {
        Some(write) => Ok(!coven_database_base::write_metadata::landed(database, write)?),
        None => Ok(false),
    }
}

/// Mark the lost values that keep a change of `table`, by its name at
/// `version`, as the breaking migration to `version` stops syncing it. Folding
/// the queue, or loading a snapshot, records the lost value of a change again,
/// but no fold reads a change of such a table made before the migration
/// (§18.3), so coven deletes none of these, also once the table syncs again.
pub fn stopped(database: &StoreSql, version: u32, table: &str) -> Result<(), DbError> {
    // A frozen loss is filed under the name its write used, which is one of
    // the table's names.
    let losses = database.query(
        &format!(
            "{SELECT} WHERE l.frozen=1 AND l.replacement_kind IN ('excluded','dependency','unauthorized')
             AND l.table_name IN (SELECT named.name FROM _coven_table_origins named
                 JOIN _coven_table_origins this ON this.origin_version=named.origin_version AND this.origin_name=named.origin_name
                 WHERE this.version=?1 AND this.name=?2)"
        ),
        params![version, table],
        read_with_id,
    )?;
    for (id, loss) in losses {
        let Some(write) = loss.cause.change_write() else { continue };
        // Another table can have had the name at the write's version. Once the
        // write's entry is gone (§16.7), the name alone tells.
        if let Some(entry) = coven_database_base::write_metadata::stored_write(database, write)? {
            let filed = coven_database_base::source_names::table(
                database,
                entry.schema_version,
                &loss.row.table,
                version,
            )?;
            if filed.as_deref() != Some(table) {
                continue;
            }
        }
        database.execute("UPDATE _coven_lost SET stopped=1 WHERE id=?1", [id])?;
    }
    Ok(())
}

/// Delete the queue's losses of `row`, and those that keep the change of
/// `landing`, the write about to apply: folding the queue again, or applying
/// `landing`, records again each that still holds. Those of a change that no
/// fold reads again stay (`stopped`). Returns whether one was deleted.
pub fn forget_queued_at(
    database: &StoreSql,
    row: &RowId,
    landing: WriteId,
) -> Result<bool, DbError> {
    let mut found = false;
    for (id, loss) in database.query(
        &format!("{SELECT} WHERE l.table_name=?1 AND l.key=?2 AND l.audience=?3 AND l.frozen=1 AND l.stopped=0"),
        params![row.table, row.key, &row.audience],
        read_with_id,
    )? {
        if loss.cause.change_write() == Some(landing) || queued(database, &loss)? {
            delete(database, id)?;
            found = true;
        }
    }
    Ok(found)
}

/// Delete every loss of the queue from `table`, but those that `stays` names,
/// and of the kept losses those that no fold records again (`stopped`).
/// Returns the rows they were filed under.
pub fn forget_queued(
    database: &StoreSql,
    table: LossTable,
    stays: impl Fn(&Loss) -> bool,
) -> Result<BTreeSet<RowId>, DbError> {
    let statements = table.statements();
    let select = SELECT.replace("_coven_lost", statements.name);
    // A snapshot holds no loss of an unsent write, one that no fold records
    // again too.
    let frozen = match table {
        LossTable::Stored => format!("{SELECT} WHERE l.frozen=1 AND l.stopped=0"),
        LossTable::SnapshotView => format!("{select} WHERE l.frozen=1"),
    };
    let mut rows = BTreeSet::new();
    for (id, loss) in database.query(&frozen, [], read_with_id)? {
        if queued(database, &loss)? && !stays(&loss) {
            match table {
                LossTable::Stored => delete(database, id)?,
                LossTable::SnapshotView => {
                    database.execute(statements.delete, [id])?;
                }
            }
            rows.insert(loss.row);
        }
    }
    Ok(rows)
}

/// Delete every loss of `row`, frozen ones too, but those that no fold records
/// again (`stopped`).
pub fn forget_row(database: &StoreSql, row: &RowId) -> Result<(), DbError> {
    for (id, _) in database.query(
        &format!("{SELECT} WHERE l.table_name=?1 AND l.key=?2 AND l.audience=?3 AND l.stopped=0"),
        params![row.table, row.key, &row.audience],
        read_with_id,
    )? {
        delete(database, id)?;
    }
    Ok(())
}

/// Delete every loss of `audience`, but those that no fold records again
/// (`stopped`).
pub fn forget_audience(database: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    for (id, _) in database.query(
        &format!("{SELECT} WHERE l.audience=?1 AND l.stopped=0"),
        [audience],
        read_with_id,
    )? {
        delete(database, id)?;
    }
    Ok(())
}

/// The active losses of table `old` follow its rows to `new`: a hidden row
/// keeps its values in its removal record (§18.7). Frozen ones keep the
/// names they were frozen under.
pub fn rename_table(database: &StoreSql, old: &str, new: &str) -> Result<(), DbError> {
    database.execute(
        "UPDATE _coven_lost SET table_name=?2 WHERE table_name=?1 AND frozen=0",
        params![old, new],
    )?;
    Ok(())
}

/// A hidden row's removal record holds its values by column name: renamed
/// columns move with the row's cells, and dropped ones go with them.
/// `columns` maps each of `table`'s changed columns to its new name, or to
/// none when it is dropped.
pub fn rename_removed_values(
    database: &StoreSql,
    table: &str,
    columns: &BTreeMap<String, Option<String>>,
) -> Result<(), DbError> {
    for (id, bytes) in database.query(
        "SELECT id,value FROM _coven_lost WHERE table_name=?1 AND frozen=0 AND replacement_kind='rules' AND column_id IS NULL",
        [table],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
    )? {
        let values = decoded(merge_fields::decode_columns(&bytes))?;
        let renamed: BTreeMap<_, _> = values
            .into_iter()
            .filter_map(|(column, value)| match columns.get(&column) {
                Some(Some(new)) => Some((new.clone(), value)),
                Some(None) => None,
                None => Some((column, value)),
            })
            .collect();
        database.execute(
            "UPDATE _coven_lost SET value=?2 WHERE id=?1",
            params![id, encoded(merge_fields::encode_columns(&renamed))?],
        )?;
    }
    Ok(())
}

/// The active cell losses of column `old` follow its cells to column `new`.
pub fn move_column(database: &StoreSql, old: i64, new: i64) -> Result<(), DbError> {
    database.execute("UPDATE _coven_lost SET column_id=?2 WHERE column_id=?1 AND frozen=0 AND replacement_kind='write'",params![old,new])?;
    Ok(())
}

/// Give each active cell loss of `table` the value `carry` makes of it: a
/// lost value embeds the identities of the references it held.
pub fn carry_cell_values(
    database: &StoreSql,
    table: &str,
    carry: impl Fn(ColumnValue<Value>) -> ColumnValue<Value>,
) -> Result<(), DbError> {
    database.for_each::<_, DbError>("SELECT id,value FROM _coven_lost WHERE table_name=?1 AND frozen=0 AND replacement_kind='write'",[table],|r| {
        let id: i64 = r.get(0)?;
        let old = decoded(merge_fields::decode_column_value(&r.get::<_,Vec<u8>>(1)?))?;
        let value = carry(old.clone());
        if value != old {
            database.execute("UPDATE _coven_lost SET value=?2 WHERE id=?1",params![id,encoded(merge_fields::encode_column_value(&value))?])?;
        }
        Ok(())
    })
}

/// Delete the stored loss equal to `loss`, a frozen one; whether there was one.
pub fn remove(database: &StoreSql, loss: &Loss) -> Result<bool, DbError> {
    let ids = database.query(
        "SELECT id FROM _coven_lost WHERE table_name=?1 AND key=?2 AND audience=?3 AND frozen=1",
        params![loss.row.table, loss.row.key, &loss.row.audience],
        |r| r.get::<_, i64>(0),
    )?;
    for id in ids {
        let stored = database.query_row(&format!("{SELECT} WHERE l.id=?1"), [id], read)?;
        if stored == *loss {
            delete(database, id)?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// A row removal rules took out, as its active loss holds it.
pub struct RemovedRow {
    /// The loss's id.
    pub(crate) loss: i64,
    /// The row's values when the rules took it out.
    pub(crate) columns: BTreeMap<String, ColumnValue<Value>>,
}

/// The row removal rules took out of `row` at `generation`: none while the
/// rules leave it shown. A row has at most one (format.md D7.2); a second is
/// `DamagedDatabase` (§19.3).
pub fn removed(
    database: &StoreSql,
    row: &coven_merge::RowId,
    generation: u64,
) -> Result<Option<RemovedRow>, DbError> {
    let mut removed = database.query(
        "SELECT id,value FROM _coven_lost WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4 AND column_id IS NULL AND replacement_kind='rules' AND frozen=0",
        params![row.table, row.key, &row.audience, generation.to_be_bytes().as_slice()],
        |r| {
            Ok(RemovedRow {
                loss: r.get(0)?,
                columns: decoded(merge_fields::decode_columns(
                    &r.get::<_, Vec<u8>>(1)?,
                ))?,
            })
        },
    )?;
    if removed.len() > 1 {
        return Err(DbError::DamagedDatabase);
    }
    Ok(removed.pop())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_lost
           (table_name,key,audience,generation,column_id,value,set_by,frozen,replacement_kind,replaced_by)
           SELECT tab,key,audience,counter(1),CASE WHEN i%3=0 THEN i END,
                  zeroblob(64),n,i%2,CASE WHEN i%3=0 THEN 'write' ELSE 'rules' END,n FROM fixture;",
    )
    .unwrap();
}

/// Replace every loss's setters with `setters`.
#[cfg(any(test, feature = "test-utils"))]
pub fn replace_setters(db: &StoreSql, setters: Vec<u8>) {
    db.execute("UPDATE _coven_lost SET set_by=?1", [setters]).unwrap();
}

/// Damage every loss's value.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_values(db: &StoreSql) {
    db.batch("UPDATE _coven_lost SET value=x'ff'").unwrap();
}

/// Delete every loss.
#[cfg(any(test, feature = "test-utils"))]
pub fn delete_all(db: &StoreSql) {
    db.batch("DELETE FROM _coven_lost").unwrap();
}

/// Delete the losses of the rows removal rules took out.
#[cfg(any(test, feature = "test-utils"))]
pub fn lose_removed_rows(db: &StoreSql) {
    db.execute("DELETE FROM _coven_lost WHERE column_id IS NULL AND replacement_kind='rules'", [])
        .unwrap();
}

/// Store a loss of row `key` of `notes` as coven does: excluded, dependent
/// and unauthorized ones frozen, as the table's check requires (format.md
/// D7.2).
#[allow(clippy::too_many_arguments)]
#[cfg(any(test, feature = "test-utils"))]
pub fn insert_note_loss(
    db: &StoreSql,
    key: Vec<u8>,
    column: Option<i64>,
    value: Vec<u8>,
    setters: Vec<u8>,
    kind: &str,
    replacement: Vec<u8>,
) {
    db.execute("INSERT INTO _coven_lost(table_name,key,audience,generation,column_id,value,set_by,replacement_kind,replaced_by,frozen) VALUES ('notes',?1,'store',?2,?3,?4,?5,?6,?7,?8)",
        (key, 0u64.to_be_bytes().to_vec(), column, value, setters, kind, replacement, matches!(kind, "excluded" | "dependency" | "unauthorized"))).unwrap();
}

#[cfg(test)]
#[path = "loss_record_tests.rs"]
mod tests;
