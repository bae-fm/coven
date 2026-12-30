//! Hidden row addresses remain stable even when a declared column shadows ROWID.

use super::StoreSql;
use crate::store_failure::StoreFailure;
use crate::DbError;
use sqlive::sql::identifier;
use sqlive::{ListedTable, MainTables, Rowid};
use std::collections::BTreeSet;

/// The tables whose guards to make again.
#[derive(Clone, Copy)]
pub enum Guarding<'a> {
    /// These, by schema and lowercase name, each read by itself.
    Named(&'a BTreeSet<(String, String)>),
    /// Every table: those of the main schema as listed, and the temp
    /// schema's.
    All(&'a MainTables),
}

/// Guard each hidden rowid app SQL could change among the tables `guarding`
/// names, and return those of them whose hidden rowid is unambiguous, which
/// the guards keep app SQL from changing.
pub fn guard_rowids(
    sql: &StoreSql,
    guarding: Guarding<'_>,
) -> Result<BTreeSet<(String, String)>, sqlive::Error<StoreFailure, DbError>> {
    let guards = match guarding {
        Guarding::Named(tables) => {
            tables.iter().map(|(schema, table)| guard(schema, table)).collect()
        }
        Guarding::All(_) => sql.query(
            "SELECT name FROM temp.sqlite_schema WHERE type='trigger' AND name GLOB '_coven_rowid_guard_*'",
            [],
            |r| r.get::<_, String>(0),
        )?,
    };
    for guard in guards {
        sql.batch(&format!("DROP TRIGGER IF EXISTS temp.{}", identifier(&guard)))?;
    }
    let mut unambiguous = BTreeSet::new();
    match guarding {
        Guarding::Named(tables) => {
            for (schema, name) in tables {
                if let Some(table) = sql.stored_table(schema, name)? {
                    guard_table(sql, schema, &table, &mut unambiguous)?;
                }
            }
        }
        Guarding::All(listed) => {
            for table in listed.tables() {
                guard_table(sql, "main", table, &mut unambiguous)?;
            }
            // The temp schema's tables, by name: listing every table to
            // find them reads each of main's again.
            let temporary = sql.query(
                "SELECT lower(name) FROM temp.sqlite_schema WHERE type='table'",
                [],
                |r| r.get::<_, String>(0),
            )?;
            for name in temporary {
                if let Some(table) = sql.stored_table("temp", &name)? {
                    guard_table(sql, "temp", &table, &mut unambiguous)?;
                }
            }
        }
    }
    Ok(unambiguous)
}

/// Add `table` of `schema` to `unambiguous` when no declared column of it
/// names its hidden rowid, and guard that rowid when one does.
fn guard_table(
    sql: &StoreSql,
    schema: &str,
    table: &ListedTable,
    unambiguous: &mut BTreeSet<(String, String)>,
) -> Result<(), sqlive::Error<StoreFailure, DbError>> {
    // A table with no rowid, or whose key is its rowid, hides none.
    if table.rowid != Rowid::Hidden {
        return Ok(());
    }
    let declares =
        |name: &str| table.columns.iter().any(|column| column.name.eq_ignore_ascii_case(name));
    let name = table.name.to_ascii_lowercase();
    if !declares("rowid") {
        unambiguous.insert((schema.to_owned(), name));
        return Ok(());
    }
    let alias = if !declares("_rowid_") {
        "_rowid_"
    } else if !declares("oid") {
        "oid"
    } else {
        // All names are declared columns: the hidden address cannot be named.
        return Ok(());
    };
    // SQLITE_UPDATE reports "ROWID" for every hidden alias, and also
    // for a declared column of that name. Let SQLite compare the actual
    // addresses instead of rejecting legitimate declared-column writes.
    // TEMP keeps this connection's guard out of the app's durable schema.
    sql.batch(&format!(
        "CREATE TEMP TRIGGER {} BEFORE UPDATE ON {}.{}
             WHEN old.{alias} IS NOT new.{alias}
             BEGIN SELECT _coven_rowid_changed(); END",
        identifier(&guard(schema, &name)),
        identifier(schema),
        identifier(&name),
    ))?;
    Ok(())
}

/// The guard trigger of a table whose declared column shadows `rowid`.
pub fn guard(schema: &str, table: &str) -> String {
    format!("{GUARD}{schema}_{table}")
}

/// The prefix of each rowid guard's name.
pub const GUARD: &str = "_coven_rowid_guard_";

/// Whether `trigger` is one of the guards on a hidden rowid.
pub fn rowid_guard(trigger: &str) -> bool {
    trigger.to_ascii_lowercase().starts_with(GUARD)
}

#[cfg(test)]
#[path = "rowid_policy_tests.rs"]
mod tests;
