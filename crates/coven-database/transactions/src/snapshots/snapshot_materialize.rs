//! Show the installed rows the removal rules don't reach (§8.4, §16.5).
//!
//! Each such row is shown as SQLite stores its merged values. A new device
//! inserts them a table at a time, parents first. A device that already has
//! rows changes in place each one its app's table shows differently, then
//! deletes, children first, each one the snapshot no longer has. The rules
//! ran first over the rows they reach, so a key or unique value one of those
//! gives up is free before an installed row takes it, and the app's triggers
//! see every change once, a parent's before its children's.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{sql_value, value};
use coven_database_base::write_rows::{key_columns, key_parameters, key_predicate, AppValues};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::apply::removal::Deferral;
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_merge::RowId;
use sqlive::rusqlite::{params, params_from_iter};
use sqlive::sql::identifier;
use std::collections::BTreeSet;

/// Write the rows of `region` from the merge into the app's tables.
pub fn materialize(
    db: &StoreSql,
    schema: &WriteSchema,
    region: &BTreeSet<RowId>,
    files: &crate::local::file_write::FileWrite<'_>,
) -> Result<(), DbError> {
    for row in region {
        db.execute(
            "INSERT INTO temp._coven_install_region(table_name,key,audience) VALUES(?1,?2,?3)",
            params![row.table, row.key, &row.audience],
        )?;
    }
    let layout = SnapshotLayout::new(schema);
    let order = crate::snapshots::snapshot_conflicts::parents_first(schema);
    coven_database_domains::apply::removal::applying(db, |db| {
        let mut deferred = Deferral::new(db);
        for name in &order {
            insert(db, schema, layout.table(name), &mut deferred)?;
        }
        for name in &order {
            update(db, schema, layout.table(name), &mut deferred)?;
        }
        for name in order.iter().rev() {
            delete(db, schema, layout.table(name), &mut deferred)?;
        }
        Ok(())
    })?;
    crate::snapshots::snapshot_files::protect(db, schema, &layout, files)
}

/// The installed row in `i` is one the rules didn't reach.
pub fn clean(table: &TableLayout) -> String {
    format!(
        "i.{present}=1 AND NOT EXISTS(SELECT 1 FROM temp._coven_install_region g WHERE g.table_name=?1 AND g.key=i.{key} AND g.audience=i.{audience})",
        present = table.column("present"),
        key = table.column("key"),
        audience = table.column("audience"),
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

/// Insert the rows the app's table doesn't have yet, in key order.
pub fn insert(
    db: &StoreSql,
    schema: &WriteSchema,
    table: &TableLayout,
    deferred: &mut Deferral<'_>,
) -> Result<(), DbError> {
    let schema_table = format!("main.{}", identifier(&table.table));
    let new = format!(
        "FROM {} AS i WHERE {} AND NOT EXISTS(SELECT 1 FROM {schema_table} AS a WHERE {})",
        table.installed(),
        clean(table),
        same_key(schema, table, "a", "i")
    );
    let count: i64 =
        db.query_row(&format!("SELECT count(*) {new}"), [&table.table], |r| r.get(0))?;
    if count == 0 {
        return Ok(());
    }
    db.execute(
        &format!(
            "INSERT INTO temp._coven_install_changed(table_name,key,kind) SELECT ?1,i.{},'insert' {new}",
            table.column("key")
        ),
        [&table.table],
    )?;
    deferred.before_change()?;
    let columns = written_columns(table);
    let inserted = db.execute(
        &format!(
            "INSERT INTO {schema_table}({}) SELECT {} {new} ORDER BY i.{}",
            columns.join(","),
            columns.iter().map(|column| format!("i.{column}")).collect::<Vec<_>>().join(","),
            table.column("key")
        ),
        [&table.table],
    )?;
    if inserted as i64 != count {
        return Err(sqlive::rusqlite::Error::StatementChangedRows(inserted).into());
    }
    Ok(())
}

/// Change in place each row the app's table shows differently, setting
/// only the columns that differ.
pub fn update(
    db: &StoreSql,
    schema: &WriteSchema,
    table: &TableLayout,
    deferred: &mut Deferral<'_>,
) -> Result<(), DbError> {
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
        deferred.before_change()?;
        let parameters = changed
            .iter()
            .map(|name| sql_value(&values[*name]))
            .chain(key_columns(schema_table).iter().map(|column| sql_value(&before[&column.name])))
            .collect::<Vec<_>>();
        let changed_rows = db.execute(
            &format!(
                "UPDATE {app} SET {} WHERE {}",
                changed
                    .iter()
                    .map(|name| format!("{}=?", identifier(name)))
                    .collect::<Vec<_>>()
                    .join(","),
                key_predicate(schema_table)
            ),
            params_from_iter(parameters),
        )?;
        coven_database_base::sqlite::changed_once(changed_rows)
    })
}

/// Delete each row the app showed for the audience that its snapshot no
/// longer has.
pub fn delete(
    db: &StoreSql,
    schema: &WriteSchema,
    table: &TableLayout,
    deferred: &mut Deferral<'_>,
) -> Result<(), DbError> {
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
        deferred.before_change()?;
        let changed = db.execute(
            &format!(
                "DELETE FROM main.{} WHERE {}",
                identifier(&table.table),
                key_predicate(schema_table)
            ),
            params_from_iter(key_parameters(key)?),
        )?;
        coven_database_base::sqlite::changed_once(changed)
    })
}

/// Run `change` on the key of each row of `table` that `kind` says to change,
/// in key order. A statement of its own reads each key past the last, so no
/// read is running while the row changes: setting the flag PRAGMA that defers
/// foreign keys aborts a running statement at the next cursor it opens.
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
