//! Install a staged snapshot's rows on the writer: copy each staged row from
//! the input connection once, check the copies with SQL, and write the merge
//! records from them one table at a time (§16.2, §21.2).

use crate::snapshots::snapshot_preparation::{PreparedFile, PreparedSnapshot};
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::removal_sql;
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::sql_value;
use coven_database_base::write_schema::{evaluation_name, ordinal, WriteSchema};
use coven_database_base::{DbError, LoadStep};
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_foundation::progress::ProgressReport;
use coven_merge::{Audience, RowId};
use sqlive::rusqlite::types::{ToSqlOutput, Value};
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;
use std::collections::BTreeSet;

/// The passes installing makes over each snapshot's tables, one table at a
/// time: `copy_rows` and `persist_rows`. Each table counts once in each pass
/// toward the `Installing` step (§13.4).
pub const TABLE_PASSES: u64 = 2;

/// The writer's tables for the snapshots one reload installs: each synced
/// table's rows, their earlier generations, and their past changes; and
/// what installing works out from them: the rows shown before, those the
/// removal rules start from and reach, the app rows changed, and what those
/// rows protect.
pub fn create_tables(db: &StoreSql, schema: &WriteSchema) -> Result<(), DbError> {
    for table in &SnapshotLayout::new(schema).tables {
        db.batch(&table.create_installed(schema))?;
    }
    Ok(db.batch(
        "CREATE TEMP TABLE _coven_install_generations(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,generation BLOB NOT NULL,device BLOB NOT NULL,number BLOB NOT NULL);
         CREATE TEMP TABLE _coven_install_past(device BLOB NOT NULL,number BLOB NOT NULL,table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,ended BLOB NOT NULL,column_name TEXT,foreign_key BLOB,incarnation BLOB,reference BLOB);
         CREATE TEMP TABLE _coven_install_before(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,shown INTEGER NOT NULL,PRIMARY KEY(table_name,key,audience)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_conflicts(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,PRIMARY KEY(table_name,key,audience)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_region(table_name TEXT NOT NULL,key BLOB NOT NULL,audience TEXT NOT NULL,PRIMARY KEY(table_name,key,audience)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_changed(table_name TEXT NOT NULL,key BLOB NOT NULL,kind TEXT NOT NULL,PRIMARY KEY(table_name,key,kind)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_protected(table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(table_name,key)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_references(file TEXT NOT NULL,table_name TEXT NOT NULL,key BLOB NOT NULL,column_name TEXT NOT NULL,PRIMARY KEY(file,table_name,key,column_name)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_stored(device BLOB NOT NULL,object BLOB NOT NULL,table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(device,object,table_name,key)) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_released(file TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
         CREATE TEMP TABLE _coven_install_records(file TEXT PRIMARY KEY NOT NULL,namespace TEXT,object_path TEXT) WITHOUT ROWID;",
    )?)
}

/// Drop the install's tables whole.
pub fn drop_tables(db: &StoreSql, schema: &WriteSchema) -> Result<(), DbError> {
    for table in &SnapshotLayout::new(schema).tables {
        db.batch(&format!("DROP TABLE {}", table.installed()))?;
    }
    Ok(db.batch(
        "DROP TABLE temp._coven_install_generations; DROP TABLE temp._coven_install_past;
         DROP TABLE temp._coven_install_before; DROP TABLE temp._coven_install_conflicts; DROP TABLE temp._coven_install_region;
         DROP TABLE temp._coven_install_changed; DROP TABLE temp._coven_install_protected; DROP TABLE temp._coven_install_references;
         DROP TABLE temp._coven_install_stored; DROP TABLE temp._coven_install_released; DROP TABLE temp._coven_install_records",
    )?)
}

/// Copy `select`'s rows from `file`'s staged tables into the writer with
/// `insert`, which takes each row's columns as its parameters, in order.
/// `select` gives the file's audience, its parameter, as a column.
pub fn copy(
    db: &StoreSql,
    file: &PreparedFile<'_>,
    select: &str,
    insert: &str,
) -> Result<(), DbError> {
    file.each(select, [&file.header().id.audience], |row| {
        let count = row.as_ref().column_count();
        let values = (0..count)
            .map(|i| row.get_ref(i).map(ToSqlOutput::Borrowed))
            .collect::<sqlive::rusqlite::Result<Vec<_>>>()?;
        db.execute(insert, params_from_iter(values))?;
        Ok(())
    })
}

/// Copy the snapshot's rows and earlier generations, a file at a time. A row's
/// app columns are given as SQLite stores them: a column a cell sets takes the
/// cell's value, any other its default. Each copied row is judged by its
/// table's schema.
pub fn copy_rows(
    db: &StoreSql,
    schema: &WriteSchema,
    prepared: &mut PreparedSnapshot<'_>,
    layout: &SnapshotLayout,
    progress: &mut ProgressReport<LoadStep>,
) -> Result<(), DbError> {
    for table in &layout.tables {
        let names = table.names();
        let mut staged = names.clone();
        staged[TableLayout::AUDIENCE] = "?1".to_owned();
        let mut columns = names.clone();
        let mut values: Vec<String> = (1..=names.len()).map(|i| format!("?{i}")).collect();
        for (j, name) in table.columns.iter().enumerate() {
            columns.push(identifier(name));
            values.push(table.set_or_default(
                j,
                &format!("?{}", table.setter_at(j) + 1),
                &format!("?{}", table.value_at(j) + 1),
            ));
        }
        let insert = format!(
            "INSERT INTO {}({}) VALUES({})",
            table.installed(),
            columns.join(","),
            values.join(",")
        );
        prepared.each_file(|file| {
            copy(
                db,
                file,
                &format!(
                    "SELECT {} FROM {} ORDER BY {}",
                    staged.join(","),
                    table.staged(file.staging()),
                    table.column("key")
                ),
                &insert,
            )
        })?;
        judge_rows(db, schema, table).map_err(|error| prepared.refused(error))?;
        progress.advance();
    }
    prepared.each_file(|file| {
        copy(
            db,
            file,
            &format!(
                "SELECT table_name,key,?1,generation,device,number FROM {} ORDER BY table_name,key,generation",
                file.table("generations")
            ),
            "INSERT INTO temp._coven_install_generations(table_name,key,audience,generation,device,number) VALUES(?1,?2,?3,?4,?5,?6)",
        )
    })
}

/// How many rows a load judges with one statement for each part of
/// their table's schema. The temporary tables that judge them hold no more,
/// whatever the table's size.
pub const JUDGED_AT_ONCE: u16 = 500;

/// Judge each present row the copy added to a table whose schema can fail
/// one (§9.3), a batch at a time: a batch passes when SQLite takes it in the
/// table of each part, and the rows of a batch SQLite refuses are judged one
/// at a time, so that an error on a row's values fails that row alone. A row
/// that passes takes the generated values SQLite computes from its merged
/// values. A row an earlier snapshot added has its verdict already.
fn judge_rows(db: &StoreSql, schema: &WriteSchema, table: &TableLayout) -> Result<(), DbError> {
    let rules = &schema.rules[&table.table];
    if rules.parts.is_empty() {
        return Ok(());
    }
    let schema_table = schema.table(&table.table);
    let generated: Vec<_> = schema_table
        .columns
        .iter()
        .filter(|column| column.generated)
        .map(|column| identifier(&column.name))
        .collect();
    let installed = table.installed();
    let key = table.column("key");
    let audience_column = table.column("audience");
    let present = table.column("present");
    let passes = table.passes();
    let next = format!(
        "SELECT {key},{audience_column} FROM {installed} WHERE {present}=1 AND {passes} IS NULL
         AND ({key},{audience_column})>(?1,?2) ORDER BY {key},{audience_column} LIMIT ?3"
    );
    // The rows of one batch: those `next` gave, from after the last batch's
    // last row through this one's.
    let batch = format!(
        "{present}=1 AND {passes} IS NULL AND ({key},{audience_column})>(?1,?2)
         AND ({key},{audience_column})<=(?3,?4)"
    );
    let merged: Vec<_> = (0..table.columns.len())
        .map(|j| table.set_or_default(j, &table.setter_device(j), &table.value(j)))
        .collect();
    let evaluation = evaluation_name(schema_table);
    let ordinal = identifier(&ordinal(schema_table));
    // A row's ordinal in the temporary tables is one more than its number
    // here: ordinal 1 is the row that is judged or evaluated alone.
    let source =
        format!("SELECT {}+1,{} FROM {installed} WHERE {batch}", table.row(), merged.join(","));
    let passed = format!("UPDATE {installed} SET {passes}=1 WHERE {batch}");
    let assignments: Vec<_> = std::iter::once(format!("{passes}=1"))
        .chain(generated.iter().map(|column| format!("{column}=e.{column}")))
        .collect();
    let filled = format!(
        "UPDATE {installed} AS i SET {} FROM temp.{} AS e WHERE i.{}=e.{ordinal}-1",
        assignments.join(","),
        identifier(&evaluation),
        table.row()
    );
    // Every key is above the empty one.
    let mut last = (Value::Blob(Vec::new()), Value::Text(String::new()));
    loop {
        let rows = db.query(&next, params![last.0, last.1, JUDGED_AT_ONCE], |r| {
            Ok(RowId {
                table: table.table.clone(),
                key: r.get(0)?,
                audience: coven_database_base::write_encoding::audience(r, 1)?,
            })
        })?;
        let Some(end) = rows.last() else { break };
        let end = (Value::Blob(end.key.clone()), Value::from(&end.audience));
        let bounds = [last.0, last.1, end.0.clone(), end.1.clone()];
        removal_sql::clear(db, schema_table, rules)?;
        if !removal_sql::all_pass(db, schema_table, rules, &source, &bounds)? {
            removal_sql::clear(db, schema_table, rules)?;
            for row in &rows {
                judge_row(db, schema, table, row)?;
            }
        } else if generated.is_empty() {
            db.execute(&passed, params_from_iter(&bounds))?;
        } else {
            db.execute(
                &removal_sql::staging_rows(&evaluation, schema_table, &source),
                params_from_iter(&bounds),
            )?;
            db.execute(&filled, [])?;
        }
        last = end;
    }
    removal_sql::clear(db, schema_table, rules)
}

/// Judge the one installed row `row`, finding each part of its table's schema
/// that fails on it.
fn judge_row(
    db: &StoreSql,
    schema: &WriteSchema,
    table: &TableLayout,
    row: &RowId,
) -> Result<(), DbError> {
    let rules = &schema.rules[&table.table];
    let schema_table = schema.table(&table.table);
    let generated: Vec<_> = schema_table.columns.iter().filter(|column| column.generated).collect();
    let values =
        coven_database_domains::staging::staged_rows::installed_values(db, &schema.schema, row)?;
    let passing = removal_sql::failures(db, schema_table, rules, &values)?.is_empty();
    let computed = if passing && !generated.is_empty() {
        Some(removal_sql::evaluate_values(db, schema_table, &values)?)
    } else {
        None
    };
    let assignments: Vec<_> = std::iter::once(table.passes())
        .chain(generated.iter().map(|column| identifier(&column.name)))
        .map(|column| format!("{column}=?"))
        .collect();
    let mut parameters = vec![Value::Integer(passing.into())];
    parameters.extend(generated.iter().map(|column| match &computed {
        Some(computed) => sql_value(&computed[&column.name]),
        None => Value::Null,
    }));
    parameters.push(Value::Blob(row.key.clone()));
    parameters.push(Value::from(&row.audience));
    db.execute(
        &format!(
            "UPDATE {} SET {} WHERE {}=? AND {}=?",
            table.installed(),
            assignments.join(","),
            table.column("key"),
            table.column("audience")
        ),
        params_from_iter(parameters),
    )?;
    Ok(())
}

/// Write the merge records of the audience's rows, one statement per table
/// for its rows and its earlier generations, one per column for the cells that
/// another write than their row's set, and one per reference for their parents. The audience's records were
/// deleted first, so nothing conflicts.
pub fn persist_rows(
    db: &StoreSql,
    call: &StoreCall<'_>,
    layout: &SnapshotLayout,
    audience: &Audience,
    progress: &mut ProgressReport<LoadStep>,
) -> Result<(), DbError> {
    db.execute(
        &format!(
            "INSERT INTO _coven_rows(table_name,key,audience,generation,write_id)
             SELECT g.table_name,g.key,g.audience,g.generation,
               (SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=g.device AND number=g.number)
             FROM temp._coven_install_generations AS g WHERE g.audience=?1"
        ),
        params![audience],
    )?;
    db.batch("CREATE TEMP TABLE _coven_install_sets(own TEXT PRIMARY KEY NOT NULL,id INTEGER) WITHOUT ROWID;")?;
    for table in &layout.tables {
        let installed = table.installed();
        let key = table.column("key");
        let audience_column = table.column("audience");
        let generation = table.column("generation");
        let ids = table
            .columns
            .iter()
            .map(|name| {
                coven_database_base::transaction_constants::column_id(db, call, &table.table, name)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let edited = store_sets(db, table, audience, &ids)?;
        db.execute(
            &format!(
                "INSERT INTO _coven_rows(table_name,key,audience,generation,write_id,columns_id)
                 SELECT ?2,i.{key},i.{audience_column},i.{generation},
                   (SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=i.{device} AND number=i.{number}),
                   (SELECT id FROM temp._coven_install_sets WHERE own={own})
                 FROM {installed} AS i WHERE i.{audience_column}=?1 ORDER BY i.{key}",
                device = table.column("device"),
                number = table.column("number"),
                own = own_columns(table),
            ),
            params![audience, table.table],
        )?;
        for j in edited {
            db.execute(
                &format!(
                    "INSERT INTO _coven_cells(column_id,row_id,write_id)
                     SELECT ?3,r.id,(SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=i.{setter_device} AND number=i.{setter_number})
                     FROM {installed} AS i JOIN _coven_rows r ON r.table_name=?2 AND r.key=i.{key} AND r.audience=i.{audience_column} AND r.generation=i.{generation}
                     WHERE i.{audience_column}=?1 AND i.{setter_device} IS NOT NULL AND NOT {own}",
                    setter_device = table.setter_device(j),
                    setter_number = table.setter_number(j),
                    own = own_column(table, j),
                ),
                params![audience, table.table, ids[j]],
            )?;
        }
        for (q, (j, foreign)) in table.pairs.iter().enumerate() {
            db.execute(
                &format!(
                    "INSERT INTO _coven_references(row_id,column_id,foreign_key_id,parent_table,parent_key,parent_audience,parent_generation)
                     SELECT r.id,?3,?4,?5,i.{parent_key},i.{parent_audience},i.{parent_generation}
                     FROM {installed} AS i JOIN _coven_rows r ON r.table_name=?2 AND r.key=i.{key} AND r.audience=i.{audience_column} AND r.generation=i.{generation}
                     WHERE i.{audience_column}=?1 AND i.{parent_key} IS NOT NULL",
                    parent_key = table.parent_key(q),
                    parent_audience = table.parent_audience(q),
                    parent_generation = table.parent_generation(q),
                ),
                params![
                    audience,
                    table.table,
                    coven_database_base::transaction_constants::column_id(db, call, &table.table, &table.columns[*j])?,
                    coven_database_base::row_queries::foreign_key(db, call, &table.table, foreign)?,
                    foreign.parent
                ],
            )?;
        }
        progress.advance();
    }
    Ok(db.batch("DROP TABLE temp._coven_install_sets")?)
}

/// Whether the write of the installed row `i`'s generation set column `j`: 1
/// or 0.
fn own_column(table: &TableLayout, j: usize) -> String {
    format!(
        "(i.{} IS i.{} AND i.{} IS i.{})",
        table.setter_device(j),
        table.column("device"),
        table.setter_number(j),
        table.column("number")
    )
}

/// One digit for each column of the installed row `i`: whether its
/// generation's write set the column.
fn own_columns(table: &TableLayout) -> String {
    std::iter::once("''".to_owned())
        .chain((0..table.columns.len()).map(|j| own_column(table, j)))
        .collect::<Vec<_>>()
        .join("||")
}

/// Store the sets of columns that the generations of `table`'s installed rows
/// need, with `ids` the columns' ids, and name each by its digits in
/// `_coven_install_sets`. Returns the columns that another write set in some row.
fn store_sets(
    db: &StoreSql,
    table: &TableLayout,
    audience: &Audience,
    ids: &[i64],
) -> Result<Vec<usize>, DbError> {
    let others = (0..table.columns.len())
        .map(|j| {
            format!("(i.{} IS NOT NULL AND NOT {})", table.setter_device(j), own_column(table, j))
        })
        .collect::<Vec<_>>()
        .join("||");
    let digits = |text: String| -> Vec<usize> {
        text.bytes().enumerate().filter(|(_, digit)| *digit == b'1').map(|(j, _)| j).collect()
    };
    let shapes: Vec<(String, String)> = db.query(
        &format!(
            "SELECT DISTINCT {},''||{others} FROM {} AS i WHERE i.{}=?1",
            own_columns(table),
            table.installed(),
            table.column("audience")
        ),
        params![audience],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    db.execute("DELETE FROM temp._coven_install_sets", [])?;
    let mut edited = BTreeSet::new();
    for (own, others) in shapes {
        edited.extend(digits(others));
        let mut columns: Vec<_> = digits(own.clone()).into_iter().map(|j| ids[j]).collect();
        columns.sort_unstable();
        if !columns.is_empty() {
            let id = coven_database_domains::merge::write_commit_store::column_set(db, &columns)?;
            db.execute(
                "INSERT INTO temp._coven_install_sets(own,id) VALUES(?1,?2) ON CONFLICT DO NOTHING",
                params![own, id],
            )?;
        }
    }
    Ok(edited.into_iter().collect())
}

/// The first of the audience's rows, by its table and key, that the removal
/// rules don't reach and that has a cell with another value than SQLite stores
/// for its column. The rules work out the values of a row
/// they reach with SQLite, which converts each cell, and a row they take out
/// keeps its cells as written, whatever the columns became since. No check can
/// tell a wrong snapshot by such a row: its author may have taken it out, and
/// a slot after the snapshot may have brought it back (§16.5).
pub fn stored_cells(
    db: &StoreSql,
    layout: &SnapshotLayout,
    audience: &Audience,
) -> Result<Option<(String, Vec<u8>)>, DbError> {
    for table in &layout.tables {
        let stored: Vec<_> = table
            .columns
            .iter()
            .enumerate()
            .map(|(j, name)| {
                format!(
                    "(i.{} IS NOT NULL AND NOT {})",
                    table.setter_device(j),
                    coven_database_base::schema_sql::same_value(
                        &format!("i.{}", table.value(j)),
                        &format!("i.{}", identifier(name))
                    )
                )
            })
            .collect();
        let refused = db.query(
            &format!(
                "SELECT i.{key} FROM {installed} AS i WHERE {clean} AND i.{audience_column}=?2 AND ({stored}) LIMIT 1",
                key = table.column("key"),
                installed = table.installed(),
                clean = crate::snapshots::snapshot_materialize::clean(table),
                audience_column = table.column("audience"),
                stored = stored.join(" OR "),
            ),
            params![table.table, audience],
            |r| r.get(0),
        )?;
        if let Some(key) = refused.into_iter().next() {
            return Ok(Some((table.table.clone(), key)));
        }
    }
    Ok(None)
}

/// The stops that a loaded file may have without a slot (§18.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingStops {
    /// The file is that of the raise in this slot, where each of them
    /// happened for every device.
    At(coven_merge::Slot),
    /// The file is for a raise still to come: this device's own rebuild
    /// made it.
    Stay,
    /// None: the file is of a shared state no raise made.
    Refused,
}

/// Copy a file's entries of past changes (D7.3), for `past_changes::install`.
/// `pending` says what the file may say of stops with no slot.
pub fn copy_past_changes(
    db: &StoreSql,
    file: &PreparedFile<'_>,
    pending: PendingStops,
) -> Result<(), DbError> {
    let past = file.table("past");
    let ended = match pending {
        PendingStops::At(raise) => {
            format!("CASE ended WHEN x'' THEN x'{:016x}' ELSE ended END", raise.get())
        }
        PendingStops::Stay | PendingStops::Refused => "ended".to_owned(),
    };
    if pending == PendingStops::Refused {
        file.each(&format!("SELECT 1 FROM {past} WHERE ended=x'' LIMIT 1"), [], |_| {
            Err(invalid("a snapshot no raise made has a stop with no slot"))
        })?;
    }
    copy(
        db,
        file,
        &format!(
            "SELECT device,number,table_name,key,?1,{ended},nullif(column_name,''),nullif(foreign_key,x''),incarnation,reference FROM {past} ORDER BY table_name,key,device,number,column_name,foreign_key"
        ),
        "INSERT INTO temp._coven_install_past(device,number,table_name,key,audience,ended,column_name,foreign_key,incarnation,reference) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
    )
}

/// A file's creations, after `ownership::clear_audience` removed the
/// audience's earlier ones.
pub fn creations(db: &StoreSql, file: &PreparedFile<'_>) -> Result<(), DbError> {
    copy(
        db,
        file,
        &format!(
            "SELECT table_name,key,?1,write_id,creator FROM {} ORDER BY table_name,key",
            file.table("creations")
        ),
        coven_database_domains::store::ownership::LOADED,
    )
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("snapshot_install.rs", sql, "g")
    if sql.starts_with("INSERT INTO _coven_rows(") =>
    Some("installing writes each earlier generation of the snapshot's rows; its write lookup is indexed"),
("snapshot_install.rs", sql, "i")
    if sql.starts_with("INSERT INTO _coven_rows(")
        || sql.starts_with("INSERT INTO _coven_cells(")
        || sql.starts_with("INSERT INTO _coven_references(") =>
    Some("installing writes the merge records of every row of the snapshot, one statement per table, column and reference; each lookup is indexed"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "snapshot_install_tests.rs"]
mod tests;
