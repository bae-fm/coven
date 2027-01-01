//! Show the installed rows the removal rules don't reach (§8.4, §16.5).
//!
//! Each such row is shown as SQLite stores its merged values. A new device
//! inserts them a table at a time, parents first, and reads them from the
//! staging file they are in. A device that already has rows changes in place each one its app's table shows differently, then
//! deletes, children first, each one the snapshot no longer has. The rules
//! ran first over the rows they reach, so a key or unique value one of those
//! gives up is free before an installed row takes it, and each of the app's
//! triggers that the load keeps sees every change once, a parent's before its
//! children's. The load drops the triggers of each fill that it uses, and runs
//! the fill's SQL after these changes (§16.5).

use crate::snapshots::snapshot_install::in_key_order;
use crate::snapshots::snapshot_preparation::StagedIn;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{sql_value, value};
use coven_database_base::write_rows::{key_columns, key_parameters, key_predicate, AppValues};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::apply::removal::change_app_rows;
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_merge::RowId;
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;
use std::collections::BTreeSet;

/// Keep the rows the removal rules reached, by which [`clean`] tells the
/// others.
pub fn reached(db: &StoreSql, region: &BTreeSet<RowId>) -> Result<(), DbError> {
    for row in region {
        db.execute(
            "INSERT INTO temp._coven_install_region(table_name,key,audience) VALUES(?1,?2,?3)",
            params![row.table, row.key, &row.audience],
        )?;
    }
    Ok(())
}

/// Write the installed rows that the rules didn't reach into the app's
/// tables. Where the load reads them in place, the library has no other row, so
/// each is inserted.
pub(crate) fn materialize(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    staged: StagedIn<'_>,
    files: &crate::local::file_write::FileWrite<'_>,
) -> Result<(), DbError> {
    let order = crate::snapshots::snapshot_conflicts::parents_first(schema);
    coven_database_domains::apply::removal::applying(db, |db| {
        if staged.in_place() {
            return order.iter().try_for_each(|name| insert(db, layout.table(name), staged, None));
        }
        for name in &order {
            insert_new(db, schema, layout.table(name), staged)?;
        }
        for name in &order {
            update(db, schema, layout.table(name))?;
        }
        for name in order.iter().rev() {
            delete(db, schema, layout.table(name))?;
        }
        Ok(())
    })?;
    crate::snapshots::snapshot_files::protect(db, schema, layout, staged, files)
}

/// The installed row in `i` is one the rules didn't reach.
pub fn clean(table: &TableLayout) -> String {
    format!(
        "{present} AND NOT EXISTS(SELECT 1 FROM temp._coven_install_region g WHERE g.table_name=?1 AND g.key=i.{key} AND g.audience=i.{audience})",
        present = present(table),
        key = table.column("key"),
        audience = table.column("audience"),
    )
}

/// The installed row in `i` is one the snapshot holds.
pub fn present(table: &TableLayout) -> String {
    format!("i.{}=1", table.column("present"))
}

/// The app's table has no row of the key of the installed row in `i`.
fn absent_from_app(schema: &WriteSchema, table: &TableLayout) -> String {
    format!(
        "NOT EXISTS(SELECT 1 FROM main.{} AS a WHERE {})",
        identifier(&table.table),
        same_key(schema, table, "a", "i")
    )
}

/// The app columns coven writes: every synced one, since SQLite computes
/// the generated ones.
pub fn written_columns(table: &TableLayout) -> Vec<String> {
    table.columns.iter().map(|name| identifier(name)).collect()
}

/// `a`'s key columns equal `b`'s.
pub fn same_key(schema: &WriteSchema, table: &TableLayout, a: &str, b: &str) -> String {
    key_columns(schema.table(&table.table))
        .iter()
        .map(|column| format!("{a}.{name}={b}.{name}", name = identifier(&column.name)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// Insert the rows the app's table doesn't have yet, and list them as changed.
fn insert_new(
    db: &StoreSql,
    schema: &WriteSchema,
    table: &TableLayout,
    staged: StagedIn<'_>,
) -> Result<(), DbError> {
    let absent = absent_from_app(schema, table);
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_changed(table_name,key,kind) SELECT ?1,i.{},'insert' FROM {} AS i WHERE {} AND {absent}",
            table.column("key"),
            table.installed(),
            clean(table),
        ),
        [&table.table],
    )?;
    insert(db, table, staged, Some(&absent))
}

/// Insert the rows that the rules didn't reach and that `new`, if given, holds
/// for, in key order.
fn insert(
    db: &StoreSql,
    table: &TableLayout,
    staged: StagedIn<'_>,
    new: Option<&str>,
) -> Result<(), DbError> {
    let schema_table = format!("main.{}", identifier(&table.table));
    let new = format!(
        "FROM {} AS i WHERE {} AND {}",
        table.installed(),
        clean(table),
        new.unwrap_or("1")
    );
    let count: i64 =
        db.query_row(&format!("SELECT count(*) {new}"), [&table.table], |r| r.get(0))?;
    if count == 0 {
        return Ok(());
    }
    let columns = written_columns(table);
    let statements: Vec<_> = in_key_order(db, table, staged, None)?
        .iter()
        .map(|rows| {
            format!(
                "INSERT INTO {schema_table}({}) SELECT {} {new} AND {rows} ORDER BY i.{}",
                columns.join(","),
                columns.iter().map(|column| format!("i.{column}")).collect::<Vec<_>>().join(","),
                table.column("key")
            )
        })
        .collect();
    let inserted = db.fill_then_index(&[&table.table], count.unsigned_abs(), |db| {
        statements.iter().try_fold(0, |inserted, statement| {
            let rows = change_app_rows(db, || Ok(db.execute(statement, [&table.table])?))?;
            Ok::<_, DbError>(inserted + rows)
        })
    })?;
    if inserted as i64 != count {
        return Err(sqlive::rusqlite::Error::StatementChangedRows(inserted).into());
    }
    #[cfg(any(test, feature = "test-utils"))]
    db.test_point(&format!("inserted {}", table.table));
    Ok(())
}

/// Change in place each row the app's table shows differently, setting
/// only the columns that differ.
pub fn update(db: &StoreSql, schema: &WriteSchema, table: &TableLayout) -> Result<(), DbError> {
    let schema_table = schema.table(&table.table);
    let app = format!("main.{}", identifier(&table.table));
    let columns = written_columns(table);
    let differs: Vec<_> = columns
        .iter()
        .map(|column| {
            format!(
                "NOT {}",
                coven_database_base::schema_sql::same_value(
                    &format!("i.{column}"),
                    &format!("a.{column}")
                )
            )
        })
        .collect();
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_changed(table_name,key,kind)
             SELECT ?1,i.{},'update' FROM {} AS i JOIN {app} AS a ON {} WHERE {} AND ({})",
            table.column("key"),
            table.installed(),
            same_key(schema, table, "a", "i"),
            clean(table),
            differs.join(" OR ")
        ),
        [&table.table],
    )?;
    let names = &table.columns;
    let select = |alias: &str| {
        names
            .iter()
            .map(|name| format!("{alias}.{}", identifier(name)))
            .collect::<Vec<_>>()
            .join(",")
    };
    let row = format!(
        "SELECT {},{} FROM {} AS i JOIN {app} AS a ON {} WHERE i.{}=?2 AND {}",
        select("i"),
        select("a"),
        table.installed(),
        same_key(schema, table, "a", "i"),
        table.column("key"),
        clean(table),
    );
    each_changed(db, &table.table, "update", |key| {
        let (values, before) = db.query_row(&row, params![&table.table, key], |r| {
            let read = |offset: usize| -> sqlive::rusqlite::Result<AppValues> {
                names
                    .iter()
                    .enumerate()
                    .map(|(n, name)| Ok((name.clone(), value(r.get_ref(offset + n)?)?)))
                    .collect()
            };
            Ok((read(0)?, read(names.len())?))
        })?;
        let changed: Vec<_> = names.iter().filter(|name| before[*name] != values[*name]).collect();
        let parameters = changed
            .iter()
            .map(|name| sql_value(&values[*name]))
            .chain(key_columns(schema_table).iter().map(|column| sql_value(&before[&column.name])))
            .collect::<Vec<_>>();
        let statement = format!(
            "UPDATE {app} SET {} WHERE {}",
            changed
                .iter()
                .map(|name| format!("{}=?", identifier(name)))
                .collect::<Vec<_>>()
                .join(","),
            key_predicate(schema_table)
        );
        let changed_rows =
            change_app_rows(db, || Ok(db.execute(&statement, params_from_iter(&parameters))?))?;
        coven_database_base::sqlite::changed_once(changed_rows)
    })
}

/// Delete each row the app showed for the audience that its snapshot no
/// longer has.
pub fn delete(db: &StoreSql, schema: &WriteSchema, table: &TableLayout) -> Result<(), DbError> {
    let schema_table = schema.table(&table.table);
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_changed(table_name,key,kind)
             SELECT b.table_name,b.key,'delete' FROM temp._coven_install_before b WHERE b.table_name=?1 AND b.shown=1
             AND NOT EXISTS(SELECT 1 FROM {} AS i WHERE i.{}=b.key AND i.{}=b.audience AND i.{}=1)
             AND NOT EXISTS(SELECT 1 FROM temp._coven_install_region g WHERE g.table_name=b.table_name AND g.key=b.key AND g.audience=b.audience)",
            table.installed(),
            table.column("key"),
            table.column("audience"),
            table.column("present"),
        ),
        [&table.table],
    )?;
    each_changed(db, &table.table, "delete", |key| {
        if coven_database_base::write_rows::read_values(db, schema_table, key)?.is_none() {
            return Ok(());
        }
        let statement = format!(
            "DELETE FROM main.{} WHERE {}",
            identifier(&table.table),
            key_predicate(schema_table)
        );
        let parameters = key_parameters(key)?;
        let changed =
            change_app_rows(db, || Ok(db.execute(&statement, params_from_iter(&parameters))?))?;
        coven_database_base::sqlite::changed_once(changed)
    })
}

/// Run `change` on the key of each row of `table` that `kind` says to change,
/// in key order. A statement of its own reads each key past the last, so no
/// read is running while the row changes (`change_app_rows`).
fn each_changed(
    db: &StoreSql,
    table: &str,
    kind: &str,
    mut change: impl FnMut(&[u8]) -> Result<(), DbError>,
) -> Result<(), DbError> {
    // Every key is above the empty one.
    let mut last = Vec::new();
    while let Some(key) = db
        .query(
            "SELECT key FROM temp._coven_install_changed
             WHERE table_name=?1 AND kind=?2 AND key>?3 ORDER BY key LIMIT 1",
            params![table, kind, last],
            |r| r.get::<_, Vec<u8>>(0),
        )?
        .pop()
    {
        change(&key)?;
        last = key;
    }
    Ok(())
}
