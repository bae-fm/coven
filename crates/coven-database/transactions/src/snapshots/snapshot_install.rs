//! Install a staged snapshot's rows on the writer: copy each staged row from
//! the connection that staged it once, unless the library has no rows and the
//! writer reads the staging file in place; check the rows with SQL; and write
//! the merge records from them one table at a time (§16.2, §21.2).

use crate::snapshots::snapshot_judging::{judge, Unjudged};
use crate::snapshots::snapshot_preparation::{
    drop_views, PreparedFile, PreparedSnapshot, StagedIn,
};
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, LoadStep};
use coven_database_domains::staging::snapshot_layout::{
    SnapshotLayout, TableLayout, CREATE_FILES, FILES,
};
use coven_foundation::progress::ProgressReport;
use coven_merge::Audience;
use sqlive::rusqlite::types::ToSqlOutput;
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;
use std::collections::BTreeSet;

/// The passes installing makes over each snapshot's tables, one table at a
/// time: `copy_rows`, unless the writer reads the staged rows in place, and
/// `persist_rows`. Each table counts once in each pass toward the `Installing`
/// step (§13.4).
pub(crate) fn table_passes(staged: StagedIn<'_>) -> u64 {
    if staged.in_place() {
        1
    } else {
        2
    }
}

/// Whether the library has no merge row, loss, unsent write, published state
/// kept beside the queue, or row of a synced table. A load into one reads the
/// staged rows in place (§16.2).
pub fn library_is_empty(db: &StoreSql, schema: &WriteSchema) -> Result<bool, DbError> {
    let has = |table: &str| -> Result<bool, DbError> {
        Ok(db.query_row(&format!("SELECT EXISTS(SELECT 1 FROM main.{table})"), [], |r| r.get(0))?)
    };
    if has("_coven_rows")?
        || coven_database_domains::merge::loss_record::exists(db)?
        || coven_database_domains::sending::upload::waiting(db)?
        || coven_database_domains::history::published::exists(db)?
    {
        return Ok(false);
    }
    for table in &schema.declarations {
        if has(&identifier(&table.name))? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The writer's tables for the snapshots one reload installs: each synced
/// table's rows, a view where the writer reads them in place, their earlier
/// generations, and their past changes; and what installing works out from
/// them: the rows shown before, those the removal rules start from and reach,
/// the app rows changed, and what those rows protect.
pub(crate) fn create_tables(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    staged: StagedIn<'_>,
) -> Result<(), DbError> {
    if staged.in_place() {
        db.batch(CREATE_FILES)?;
    }
    for table in &layout.tables {
        db.batch(&match staged {
            StagedIn::Attached(database) => table.create_installed_view(schema, database),
            StagedIn::Temporary | StagedIn::File => table.create_installed(schema),
        })?;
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

/// Drop the install's tables whole, and what names the tables of an attached
/// staging file, which has `stagings`.
pub(crate) fn drop_tables(
    db: &StoreSql,
    layout: &SnapshotLayout,
    staged: StagedIn<'_>,
    stagings: &[i64],
) -> Result<(), DbError> {
    let kind = if staged.in_place() { "VIEW" } else { "TABLE" };
    for table in &layout.tables {
        db.batch(&format!("DROP {kind} {}", table.installed()))?;
    }
    if staged.in_place() {
        drop_views(db, layout, stagings)?;
        db.batch(&format!("DROP TABLE {FILES}"))?;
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
fn copy_each(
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

/// Put `select`'s rows from `file`'s staged tables in the `columns` of `table`,
/// a table of the writer. `select` gives a value for each column, the file's
/// audience, its parameter, as one of them.
fn put(
    db: &StoreSql,
    file: &PreparedFile<'_>,
    table: &str,
    columns: &[&str],
    select: &str,
) -> Result<(), DbError> {
    let insert = format!("INSERT INTO {table}({})", columns.join(","));
    if file.in_place() {
        db.execute(&format!("{insert} {select}"), [&file.header().id.audience])?;
        return Ok(());
    }
    let values: Vec<_> = (1..=columns.len()).map(|number| format!("?{number}")).collect();
    copy_each(db, file, select, &format!("{insert} VALUES({})", values.join(",")))
}

/// The conditions on the installed row `i` that together give each row of
/// `table` once, of `audience` if given: one statement reads the rows of each in
/// the order of their keys without sorting them. The writer's copies are in that
/// order together, and the rows of a staging file are for each staging. The file
/// that has the most rows of a snapshot, its whole one, comes first.
pub(crate) fn in_key_order(
    db: &StoreSql,
    table: &TableLayout,
    staged: StagedIn<'_>,
    audience: Option<&Audience>,
) -> Result<Vec<String>, DbError> {
    if !staged.in_place() {
        return Ok(vec!["1".to_owned()]);
    }
    Ok(db.query(
        &format!(
            "SELECT staging FROM {FILES} WHERE audience=?1 OR ?1 IS NULL ORDER BY older DESC,staging DESC"
        ),
        [audience],
        |r| Ok(format!("i.{}={}", table.staging(), r.get::<_, i64>(0)?)),
    )?)
}

/// Copy the snapshot's rows, a file at a time. A row's app columns are given as
/// SQLite stores them: a column a cell sets takes the cell's value, any other
/// its default. Each copied row is judged by its table's schema. A row an
/// earlier snapshot added has its verdict already.
pub(crate) fn copy_rows(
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
        let values = (1..=names.len()).map(|i| format!("?{i}"));
        let insert = format!(
            "INSERT INTO {}({}) VALUES({})",
            table.installed(),
            names.iter().cloned().chain(table.app_columns()).collect::<Vec<_>>().join(","),
            values.chain(table.app_values(|at| at + 1)).collect::<Vec<_>>().join(",")
        );
        prepared.each_file(|file| {
            copy_each(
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
        judge(db, schema, Unjudged::installed(table)).map_err(|error| prepared.refused(error))?;
        progress.advance();
    }
    Ok(())
}

/// Put a file's earlier generations of its rows with those to install.
pub(crate) fn generations(db: &StoreSql, file: &PreparedFile<'_>) -> Result<(), DbError> {
    put(
        db,
        file,
        "temp._coven_install_generations",
        &["table_name", "key", "audience", "generation", "device", "number"],
        &format!(
            "SELECT table_name,key,?1,generation,device,number FROM {} ORDER BY table_name,key,generation",
            file.table("generations")
        ),
    )
}

/// Write the merge records of the audience's rows, one statement per table
/// for its rows and its earlier generations, one per column for the cells that
/// another write than their row's set, and one per reference for their parents.
/// A table's rows take a statement for each of [`in_key_order`]'s conditions.
/// The audience's records were deleted first, so nothing conflicts.
pub(crate) fn persist_rows(
    db: &StoreSql,
    call: &StoreCall<'_>,
    layout: &SnapshotLayout,
    audience: &Audience,
    staged: StagedIn<'_>,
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
        for rows in in_key_order(db, table, staged, Some(audience))? {
            db.execute(
                &format!(
                    "INSERT INTO _coven_rows(table_name,key,audience,generation,write_id,columns_id)
                     SELECT ?2,i.{key},i.{audience_column},i.{generation},
                       (SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=i.{device} AND number=i.{number}),
                       (SELECT id FROM temp._coven_install_sets WHERE own={own})
                     FROM {installed} AS i WHERE i.{audience_column}=?1 AND {rows} ORDER BY i.{key}",
                    device = table.column("device"),
                    number = table.column("number"),
                    own = own_columns(table),
                ),
                params![audience, table.table],
            )?;
        }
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

/// Put a file's entries of past changes with those to install (D7.3), for `past_changes::install`.
/// `pending` says what the file may say of stops with no slot.
pub(crate) fn past_changes(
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
    put(
        db,
        file,
        "temp._coven_install_past",
        &[
            "device",
            "number",
            "table_name",
            "key",
            "audience",
            "ended",
            "column_name",
            "foreign_key",
            "incarnation",
            "reference",
        ],
        &format!(
            "SELECT device,number,table_name,key,?1,{ended},nullif(column_name,''),nullif(foreign_key,x''),incarnation,reference FROM {past} ORDER BY table_name,key,position"
        ),
    )
}

/// A file's creations, after `ownership::clear_audience` removed the
/// audience's earlier ones.
pub(crate) fn creations(db: &StoreSql, file: &PreparedFile<'_>) -> Result<(), DbError> {
    put(
        db,
        file,
        "_coven_creations",
        &["table_name", "key", "audience", "write_id", "creator"],
        &format!(
            "SELECT table_name,key,?1,write_id,creator FROM {} ORDER BY table_name,key",
            file.table("creations")
        ),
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
("snapshot_files.rs", sql, "i")
    if sql.starts_with("INSERT INTO temp._coven_install_protected(") =>
    Some("installing protects the files that each new row of the snapshot names; each lookup is indexed"),
        _ => None,
    }
}
