//! Which of the app's fills a load uses (§16.5).

use crate::snapshots::snapshot_materialize::present;
use crate::snapshots::snapshot_preparation::StagedIn;
use coven_database_base::migration_snapshot::key_sql;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, Fill};
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use sqlive::sql::identifier;

/// The fills that stand in for their triggers in this load, once its rows are
/// staged and before any of them reaches the app's tables: those whose
/// triggers follow synced tables that the load brings most of their rows,
/// counted over those tables together. None stands in while a temporary table
/// or view hides one of the main schema: a fill's SQL names tables without a
/// schema, and would take the temporary one. Every row is new where the load
/// reads the staged ones in place.
pub(crate) fn used(
    db: &StoreSql,
    schema: &WriteSchema,
    staged: StagedIn<'_>,
) -> Result<Vec<Fill>, DbError> {
    if schema.fills.is_empty() || hidden(db)? {
        return Ok(Vec::new());
    }
    let layout = SnapshotLayout::new(schema);
    let triggers =
        db.query("SELECT name,tbl_name FROM main.sqlite_schema WHERE type='trigger'", [], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
    let mut used = Vec::new();
    for fill in &schema.fills {
        let followed: Vec<_> = layout
            .tables
            .iter()
            .filter(|table| {
                triggers.iter().any(|(name, follows)| {
                    follows.eq_ignore_ascii_case(&table.table)
                        && fill.triggers.iter().any(|trigger| trigger.eq_ignore_ascii_case(name))
                })
            })
            .collect();
        let names: Vec<_> = followed.iter().map(|table| table.table.as_str()).collect();
        // Telling which staged rows are new reads the app's tables, so first
        // ask whether all of them would be enough.
        let mut given = 0;
        for table in &followed {
            given += count(db, table, &format!("SELECT count(*) FROM ({})", keys(table)))?;
        }
        if !db.brings_most_rows(&names, given)? {
            continue;
        }
        if staged.in_place() {
            used.push(*fill);
            continue;
        }
        let mut brought = 0;
        for table in &followed {
            let new = format!(
                "SELECT count(*) FROM ({}) AS n WHERE n.key NOT IN (SELECT {} FROM main.{} AS a)",
                keys(table),
                key_sql(schema.table(&table.table), "a."),
                identifier(&table.table)
            );
            brought += count(db, table, &new)?;
        }
        if db.brings_most_rows(&names, brought)? {
            used.push(*fill);
        }
    }
    Ok(used)
}

/// Whether a temporary table or view hides one of the main schema.
fn hidden(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM temp.sqlite_schema AS t
         JOIN main.sqlite_schema AS m ON m.name=t.name COLLATE NOCASE
         WHERE t.type IN ('table','view') AND m.type IN ('table','view'))",
        [],
        |r| r.get(0),
    )?)
}

/// The keys, as `key`, of the rows of `table`, named by `?1`, that the load
/// gives values: those that its slots staged, and those of the installed rows
/// that no slot staged anew.
fn keys(table: &TableLayout) -> String {
    format!(
        "SELECT d.key AS key FROM temp._coven_download_rows AS d
         WHERE d.table_name=?1 AND d.columns IS NOT NULL
         UNION SELECT i.{key} FROM {installed} AS i WHERE {present} AND NOT EXISTS(
           SELECT 1 FROM temp._coven_download_rows AS d
           WHERE d.table_name=?1 AND d.key=i.{key} AND d.audience=i.{audience_column})",
        key = table.column("key"),
        installed = table.installed(),
        present = present(table),
        audience_column = table.column("audience"),
    )
}

/// The number that `query`, over the rows of `table`, gives.
fn count(db: &StoreSql, table: &TableLayout, query: &str) -> Result<u64, DbError> {
    let count: i64 = db.query_row(query, [&table.table], |r| r.get(0))?;
    Ok(count.unsigned_abs())
}
