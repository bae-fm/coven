//! Hidden row addresses remain stable even when a declared column shadows ROWID.

use super::StoreSql;
use crate::store_failure::StoreFailure;
use crate::DbError;
use sqlive::sql::identifier;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

/// Guard the hidden rowids of the tables `only` names, by schema and
/// lowercase name, or of every table when `None`. Return those of the tables
/// whose hidden rowid is unambiguous, which the guards keep app SQL from
/// changing. A failure is SQLite's error, as the policy's refresh reports
/// it.
pub fn protect_rowids(
    sql: &StoreSql,
    only: Option<&BTreeSet<(String, String)>>,
    shared: &SharedRowids,
) -> sqlive::rusqlite::Result<BTreeSet<(String, String)>> {
    guard_rowids(sql, only, shared).map_err(|error| match error {
        sqlive::Error::Sqlite(error) => error,
        other => sqlive::rusqlite::Error::UserFunctionError(Box::new(other)),
    })
}

/// Guard each hidden rowid app SQL could change, and return the tables whose
/// rowid is unambiguous.
pub fn guard_rowids(
    sql: &StoreSql,
    only: Option<&BTreeSet<(String, String)>>,
    shared: &SharedRowids,
) -> Result<BTreeSet<(String, String)>, sqlive::Error<StoreFailure, DbError>> {
    let guards = match only {
        Some(tables) => tables.iter().map(|(schema, table)| guard(schema, table)).collect(),
        None => sql.query(
            "SELECT name FROM temp.sqlite_schema WHERE type='trigger' AND name GLOB '_coven_rowid_guard_*'",
            [],
            |r| r.get::<_, String>(0),
        )?,
    };
    for guard in guards {
        sql.batch(&format!("DROP TRIGGER IF EXISTS temp.{}", identifier(&guard)))?;
    }
    let tables = match only {
        None => {
            let mut all = main_tables(shared, sql)?.to_vec();
            // The temp schema's tables, by name: listing every table to
            // find them reads each of main's again.
            let temporary = sql.query(
                "SELECT lower(name) FROM temp.sqlite_schema WHERE type='table'",
                [],
                |r| r.get::<_, String>(0),
            )?;
            for table in temporary {
                all.extend(table_rowids(sql, Some(("temp", &table)))?);
            }
            all
        }
        Some(tables) => {
            let mut found = Vec::new();
            for (schema, table) in tables {
                found.extend(table_rowids(sql, Some((schema, table)))?);
            }
            found
        }
    };
    let mut unambiguous = BTreeSet::new();
    for TableRowids { schema, table, rowid, underscore, oid } in tables {
        if !rowid {
            unambiguous.insert((schema, table));
            continue;
        }
        let alias = if !underscore {
            "_rowid_"
        } else if !oid {
            "oid"
        } else {
            // All names are declared columns: the hidden address cannot be named.
            continue;
        };
        // SQLITE_UPDATE reports "ROWID" for every hidden alias, and also
        // for a declared column of that name. Let SQLite compare the actual
        // addresses instead of rejecting legitimate declared-column writes.
        // TEMP keeps this connection's guard out of the app's durable schema.
        sql.batch(&format!(
            "CREATE TEMP TRIGGER {} BEFORE UPDATE ON {}.{}
                 WHEN old.{alias} IS NOT new.{alias}
                 BEGIN SELECT _coven_rowid_changed(); END",
            identifier(&guard(&schema, &table)),
            identifier(&schema),
            identifier(&table),
        ))?;
    }
    Ok(unambiguous)
}

/// Which of its hidden addresses a table's declared columns name.
#[derive(Clone, Debug)]
pub struct TableRowids {
    schema: String,
    table: String,
    rowid: bool,
    underscore: bool,
    oid: bool,
}

/// The tables whose hidden rowid guards need deciding: the one `named`, by
/// schema and lowercase name, or with none, those of the main schema.
pub fn table_rowids(
    sql: &StoreSql,
    named: Option<(&str, &str)>,
) -> Result<Vec<TableRowids>, sqlive::Error<StoreFailure, DbError>> {
    // `pragma_table_list` given a table's name lists that table alone, where
    // given NULL it lists every table: one created table is read without
    // reading the others.
    // A separate primary-key index distinguishes an ordinary rowid from
    // an INTEGER PRIMARY KEY alias, including INTEGER PRIMARY KEY DESC.
    let tables_sql = "SELECT lower(schema),lower(name),
                    EXISTS(SELECT 1 FROM pragma_table_xinfo(t.name,t.schema) WHERE lower(name)='rowid'),
                    EXISTS(SELECT 1 FROM pragma_table_xinfo(t.name,t.schema) WHERE lower(name)='_rowid_'),
                    EXISTS(SELECT 1 FROM pragma_table_xinfo(t.name,t.schema) WHERE lower(name)='oid')
             FROM pragma_table_list(?2) AS t
             WHERE lower(schema)=coalesce(?1,'main')
             AND (?2 IS NULL OR lower(name)=?2)
             AND schema IN ('main','temp') AND type IN ('table','shadow') AND wr=0
             AND name NOT GLOB 'sqlite_*'
             AND (NOT EXISTS (SELECT 1 FROM pragma_table_xinfo(t.name,t.schema) WHERE pk>0)
                  OR EXISTS (SELECT 1 FROM pragma_index_list(t.name,t.schema) WHERE origin='pk'))";
    let read = |r: &sqlive::rusqlite::Row<'_>| {
        Ok(TableRowids {
            schema: r.get::<_, String>(0)?,
            table: r.get::<_, String>(1)?,
            rowid: r.get::<_, bool>(2)?,
            underscore: r.get::<_, bool>(3)?,
            oid: r.get::<_, bool>(4)?,
        })
    };
    let (schema_name, table_name) = named.unzip();
    sql.query(tables_sql, [schema_name, table_name], read)
}

/// What the connections of one database read of its main schema's tables, kept
/// for as long as the schema cookie stays the same, so the connections that
/// open together read the tables once between them. Each connection still
/// makes its own guards, which are temporary objects of its own.
pub struct SharedRowids {
    read: Mutex<Option<(i64, Arc<Vec<TableRowids>>)>>,
}

impl SharedRowids {
    /// A policy's shared record of hidden rowids, with no table read yet.
    pub fn new() -> Self {
        Self { read: Mutex::new(None) }
    }
}

/// The tables of `sql`'s main schema, read by the first connection of a
/// database that asks at this schema cookie and shared with the others.
pub fn main_tables(
    shared: &SharedRowids,
    sql: &StoreSql,
) -> Result<Arc<Vec<TableRowids>>, sqlive::Error<StoreFailure, DbError>> {
    let cookie: i64 = sql.query_row("PRAGMA main.schema_version", [], |r| r.get(0))?;
    let mut kept = coven_foundation::locks::lock_unpoisoned(&shared.read);
    if let Some((read_at, tables)) = kept.as_ref() {
        if *read_at == cookie {
            return Ok(Arc::clone(tables));
        }
    }
    let tables = Arc::new(table_rowids(sql, None)?);
    *kept = Some((cookie, Arc::clone(&tables)));
    Ok(tables)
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
