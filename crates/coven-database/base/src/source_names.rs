//! Schema identities used to validate original sources across explicit renames,
//! and the tables that the database's breaking migrations stopped syncing.

use crate::sqlite::StoreSql;
use crate::{migration_names::MigrationMatch, schema::Schema, DbError};
use coven_merge::{ColumnValue, ConstraintColumns, ForeignKey};
use sqlive::rusqlite::params;
use std::collections::BTreeMap;

/// Record where each table and column of version `version` came from in
/// `previous`.
pub fn record(
    db: &StoreSql,
    previous: u32,
    version: u32,
    after: &Schema,
    names: &MigrationMatch,
) -> Result<(), DbError> {
    for table in after.tables.values() {
        // Coven's files table is one table in every version, which no
        // migration renames: its origin is fixed.
        if crate::file_table::is_files(&table.name) {
            db.execute(
                "INSERT INTO _coven_table_origins VALUES(?1,?2,0,?2) ON CONFLICT(version,name) DO NOTHING",
                params![version, table.name],
            )?;
            for column in &table.columns {
                db.execute(
                    "INSERT INTO _coven_column_origins VALUES(?1,?2,?3,0,?2,?3) ON CONFLICT(version,table_name,name) DO NOTHING",
                    params![version, table.name, column.name],
                )?;
            }
            continue;
        }
        let prior =
            names.tables.iter().find(|(_, target)| **target == table.name).map(|(old, _)| old);
        let origin = match prior {
            Some(old) => table_origin(db, previous, old)?,
            None => (version, table.name.clone()),
        };
        // A batch can introduce an object before its final version. Its per-step
        // origin remains authoritative when it has no predecessor at batch start.
        db.execute(
            "INSERT INTO _coven_table_origins VALUES(?1,?2,?3,?4) ON CONFLICT(version,name) DO UPDATE SET origin_version=excluded.origin_version,origin_name=excluded.origin_name WHERE ?5",
            params![version,table.name,origin.0,origin.1,prior.is_some()],
        )?;
        for column in &table.columns {
            let prior = prior.and_then(|table| {
                names.columns.iter().find(|((t, _), target)| t == table && **target == column.name)
            });
            let origin = match prior {
                Some(((table, column), _)) => column_origin(db, previous, table, column)?,
                None => (version, table.name.clone(), column.name.clone()),
            };
            db.execute(
                "INSERT INTO _coven_column_origins VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(version,table_name,name) DO UPDATE SET origin_version=excluded.origin_version,origin_table=excluded.origin_table,origin_name=excluded.origin_name WHERE ?7",
                params![version,table.name,column.name,origin.0,origin.1,origin.2,prior.is_some()],
            )?;
        }
    }
    Ok(())
}

/// The version and name `table` of `version` first had.
pub fn table_origin(db: &StoreSql, version: u32, table: &str) -> Result<(u32, String), DbError> {
    Ok(db.query_row(
        "SELECT origin_version,origin_name FROM _coven_table_origins WHERE version=?1 AND name=?2",
        params![version, table],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

/// The version, table and name `column` of `table` first had.
pub fn column_origin(
    db: &StoreSql,
    version: u32,
    table: &str,
    column: &str,
) -> Result<(u32, String, String), DbError> {
    Ok(db.query_row("SELECT origin_version,origin_table,origin_name FROM _coven_column_origins WHERE version=?1 AND table_name=?2 AND name=?3",params![version,table,column],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?)
}

/// Record that the breaking migration to `version` stopped syncing `table`, by
/// its name there. The app's declarations say it only while the app declares the
/// table no more, so the database keeps it (§18.3, Lean `later_release_hides_a_stop`).
pub fn record_stop(db: &StoreSql, version: u32, table: &str) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_stopped_tables(origin_version,origin_name,version)
         SELECT origin_version,origin_name,?1 FROM _coven_table_origins WHERE version=?1 AND name=?2
         ON CONFLICT(origin_version,origin_name) DO UPDATE SET version=excluded.version",
        params![version, table],
    )?;
    Ok(())
}

/// The version of the newest breaking migration of this database that stopped
/// syncing `table` of version `version`, if one did.
pub fn stopped(db: &StoreSql, version: u32, table: &str) -> Result<Option<u32>, DbError> {
    Ok(db.query_row(
        "SELECT (SELECT s.version FROM _coven_table_origins o JOIN _coven_stopped_tables s ON s.origin_version=o.origin_version AND s.origin_name=o.origin_name WHERE o.version=?1 AND o.name=?2)",
        params![version, table],
        |r| r.get(0),
    )?)
}

/// Whether a change made at version `written`, of the table that version names
/// `name`, was made before a breaking migration of this database stopped
/// syncing the table, as version `current` sees it. coven leaves such a change
/// out and gives no verdict on it (§18.3).
pub fn changed_before_stop(
    db: &StoreSql,
    written: u32,
    name: &str,
    current: u32,
) -> Result<bool, DbError> {
    // No migration stopped a table past the version the database has. A stop
    // is of the table's identity, so a later migration that renames or drops
    // the table changes nothing here.
    Ok(written < current && stopped(db, written, name)?.is_some_and(|version| written < version))
}

/// Resolve one known schema identity into another version. Absence means the
/// target schema has no such object; a reused spelling is a different origin.
pub fn table(db: &StoreSql, from: u32, name: &str, to: u32) -> Result<Option<String>, DbError> {
    if from == to {
        return Ok(Some(name.to_owned()));
    }
    Ok(db.query_row("SELECT (SELECT target.name FROM _coven_table_origins source JOIN _coven_table_origins target ON target.origin_version=source.origin_version AND target.origin_name=source.origin_name WHERE source.version=?1 AND source.name=?2 AND target.version=?3)",params![from,name,to],|r| r.get(0))?)
}

/// `table` of version `version`, and each other name that the same table has
/// had in the versions this device knows. A table that the version doesn't have
/// has its own name alone.
pub fn names(db: &StoreSql, version: u32, table: &str) -> Result<Vec<String>, DbError> {
    Ok(db.query(
        "SELECT ?2 UNION SELECT other.name FROM _coven_table_origins source JOIN _coven_table_origins other ON other.origin_version=source.origin_version AND other.origin_name=source.origin_name WHERE source.version=?1 AND source.name=?2",
        params![version, table],
        |r| r.get(0),
    )?)
}

/// The column of `target` at version `to` that `name` of `table` at version
/// `from` became.
pub fn column(
    db: &StoreSql,
    from: u32,
    table: &str,
    name: &str,
    to: u32,
    target: &str,
) -> Result<Option<String>, DbError> {
    if from == to {
        return Ok((table == target).then(|| name.to_owned()));
    }
    Ok(db.query_row("SELECT (SELECT target.name FROM _coven_column_origins source JOIN _coven_column_origins target ON target.origin_version=source.origin_version AND target.origin_table=source.origin_table AND target.origin_name=source.origin_name WHERE source.version=?1 AND source.table_name=?2 AND source.name=?3 AND target.version=?4 AND target.table_name=?5)",params![from,table,name,to,target],|r| r.get(0))?)
}

/// `foreign_key` of table `old` at version `from`, as version `to` names it with
/// the table `new` there. None when a table or a column of it is gone.
pub fn foreign_key(
    db: &StoreSql,
    from: u32,
    to: u32,
    old: &str,
    new: &str,
    foreign_key: &ForeignKey,
) -> Result<Option<ForeignKey>, DbError> {
    if from == to {
        return Ok(Some(foreign_key.clone()));
    }
    let Some(parent) = table(db, from, &foreign_key.parent, to)? else {
        return Ok(None);
    };
    let columns = |table: &str, names: &ConstraintColumns, target: &str| {
        names
            .0
            .iter()
            .map(|name| column(db, from, table, name, to, target))
            .collect::<Result<Option<Vec<_>>, DbError>>()
    };
    Ok(columns(old, &foreign_key.columns, new)?
        .zip(columns(&foreign_key.parent, &foreign_key.parent_columns, &parent)?)
        .map(|(own, other)| {
            ForeignKey::new(ConstraintColumns(own), parent, ConstraintColumns(other))
        }))
}

/// The value `value` of column `name` of table `old` at version `from`, as
/// table `new` holds it at version `to`: under the column's name there, with
/// its references' tables and columns renamed. `schema`, that version's, says
/// which references it still has. None when the column is gone.
pub fn value(
    db: &StoreSql,
    schema: &Schema,
    from: u32,
    to: u32,
    old: &str,
    new: &str,
    name: String,
    mut value: ColumnValue<coven_format::value::Value>,
) -> Result<Option<(String, ColumnValue<coven_format::value::Value>)>, DbError> {
    let Some(name) = column(db, from, old, &name, to, new)? else {
        return Ok(None);
    };
    let declared = &schema.tables[&new.to_ascii_lowercase()];
    let mut parents = BTreeMap::new();
    for (key, mut parent) in value.parents {
        let Some(key) = foreign_key(db, from, to, old, new, &key)? else {
            continue;
        };
        parent.row.table.clone_from(&key.parent);
        if declared.foreign_keys.iter().any(|fk| schema.foreign_key(declared, fk) == key) {
            parents.insert(key, parent);
        }
    }
    value.parents = parents;
    Ok(Some((name, value)))
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_table_origins SELECT i,tab,1,tab FROM fixture;
         INSERT INTO _coven_column_origins SELECT i,tab,'column_' || i,1,tab,'column_' || i FROM fixture;
         INSERT INTO _coven_stopped_tables SELECT i,tab,1 FROM fixture;",
    )
    .unwrap();
}
