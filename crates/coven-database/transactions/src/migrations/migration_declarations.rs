//! The declarations each schema version has, from the app's migrations alone,
//! and whether a migration changes them (§18.1). No kind that they give reads
//! a database: a device that recorded the app's older declarations and one
//! with no record find the same (Lean `Kinds`, proofs/queue). Which tables
//! stay stopped does read one, the record of what its migrations stopped.

use crate::migrations::migration::{Migration, MigrationKind};
use coven_database_base::file_table;
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::schema::Schema;
use coven_database_base::source_names;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, SyncedTable};
use std::collections::BTreeSet;

/// The synced tables `version`'s schema declares (Lean `declarationsAt`): the
/// `starts_from` of the first breaking migration past it, or the app's newest
/// declarations, `newest`, after the last.
pub fn at<'a>(
    migrations: &'a [Migration],
    newest: &'a [SyncedTable],
    version: u32,
) -> &'a [SyncedTable] {
    migrations
        .iter()
        .find(|m| m.version > version && matches!(m.kind, MigrationKind::Breaking(_)))
        .map_or(newest, |m| &m.starts_from)
}

/// Whether a breaking migration that this database ran stopped syncing
/// `table`, by its name at the database's version `current`, and none that it
/// ran since starts it, by what the app's `migrations` and `newest`
/// declarations say now (Lean `stillStopped`). The database may have run that
/// start with a release that left the table out.
pub fn still_stopped(
    database: &StoreSql,
    migrations: &[Migration],
    newest: &[SyncedTable],
    current: u32,
    table: &str,
) -> Result<bool, DbError> {
    let Some(stop) = source_names::stopped(database, current, table)? else {
        return Ok(false);
    };
    let declares = |version| -> Result<bool, DbError> {
        let name = source_names::table(database, current, table, version)?;
        Ok(name.is_some_and(|name| {
            at(migrations, newest, version).iter().any(|t| t.name.eq_ignore_ascii_case(&name))
        }))
    };
    for migration in migrations.iter().filter(|m| {
        m.version > stop && m.version <= current && matches!(m.kind, MigrationKind::Breaking(_))
    }) {
        if !declares(migration.version - 1)? && declares(migration.version)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The tables that sync before a migration and those that sync after it, under
/// their names on both sides of its renames, lowercase (Lean `synced`).
pub fn synced(
    before: &[SyncedTable],
    after: &[SyncedTable],
    names: &MigrationMatch,
) -> BTreeSet<String> {
    let mut synced: BTreeSet<String> =
        before.iter().chain(after).map(|table| table.name.to_ascii_lowercase()).collect();
    for (old, new) in &names.tables {
        if after.iter().any(|table| table.name.eq_ignore_ascii_case(new)) {
            synced.insert(old.to_ascii_lowercase());
        }
    }
    synced
}

/// The name that the table which a run leaves as `table` had before it,
/// followed back through the names each of the run's migrations matched, or
/// none when one of them creates it (Lean `origin`).
pub fn origin<'a>(
    steps: impl DoubleEndedIterator<Item = &'a MigrationMatch>,
    table: &str,
) -> Option<String> {
    let mut name = table.to_owned();
    for names in steps.rev() {
        let (old, _) = names.tables.iter().find(|(_, new)| new.eq_ignore_ascii_case(&name))?;
        name = old.clone();
    }
    Some(name)
}

/// Whether a breaking migration of a run starts syncing the table that the run
/// leaves as `table`, when `syncs`, and whether one stops syncing it otherwise
/// (Lean `starts`, `stoppedAt`). `steps` are the run's migrations in order,
/// each with the names it matched, through which the table is followed back.
pub fn switches<'a>(
    migrations: &'a [Migration],
    newest: &'a [SyncedTable],
    steps: impl DoubleEndedIterator<Item = (&'a Migration, &'a MigrationMatch)>,
    table: &str,
    syncs: bool,
) -> bool {
    let declares = |version, name: &str| {
        at(migrations, newest, version).iter().any(|t| t.name.eq_ignore_ascii_case(name))
    };
    let mut name = table.to_owned();
    for (migration, names) in steps.rev() {
        let Some((old, _)) = names.tables.iter().find(|(_, new)| new.eq_ignore_ascii_case(&name))
        else {
            return false;
        };
        if matches!(migration.kind, MigrationKind::Breaking(_))
            && declares(migration.version - 1, old) != syncs
            && declares(migration.version, &name) == syncs
        {
            return true;
        }
        name = old.clone();
    }
    false
}

/// Whether a migration changes what the app declares of a table it keeps (Lean
/// `declarationChanged`): whether the table syncs, or the write permission or
/// the file columns of one that syncs before and after it, a new column
/// declared as a file reference among them. A column it drops changes none.
pub fn changed(
    before_schema: &Schema,
    before: &[SyncedTable],
    after_schema: &Schema,
    after: &[SyncedTable],
    names: &MigrationMatch,
) -> bool {
    let old_files = file_table::spelled(before_schema, before);
    let new_files = file_table::spelled(after_schema, after);
    names.tables.iter().any(|(old, new)| {
        let declaration = |tables: &[SyncedTable], name: &str| {
            tables.iter().find(|table| table.name.eq_ignore_ascii_case(name)).cloned()
        };
        let carried: BTreeSet<(&String, bool)> = old_files
            .iter()
            .filter(|(table, _, _)| table == old)
            .filter_map(|(table, column, once)| {
                Some((names.columns.get(&(table.clone(), column.clone()))?, *once))
            })
            .collect();
        let declared: BTreeSet<(&String, bool)> = new_files
            .iter()
            .filter(|(table, _, _)| table == new)
            .map(|(_, column, once)| (column, *once))
            .collect();
        match (declaration(before, old), declaration(after, new)) {
            (Some(was), Some(is)) => was.permission != is.permission || carried != declared,
            // A later app that no longer declares a table still finds, for
            // the migration before, the kind its earlier releases did.
            (was, is) => was.is_some() != is.is_some(),
        }
    })
}

#[cfg(test)]
#[path = "migration_declarations_tests.rs"]
mod tests;
