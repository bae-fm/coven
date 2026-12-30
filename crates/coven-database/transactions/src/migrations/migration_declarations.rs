//! The declarations each schema version has, from the app's migrations alone,
//! and whether a migration changes them (§18.1). Nothing here reads a
//! database: a device that recorded the app's older declarations and one with
//! no record find the same (Lean `Kinds`, proofs/queue).

use crate::migrations::migration::{Migration, MigrationKind};
use coven_database_base::file_table;
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::schema::Schema;
use coven_database_base::SyncedTable;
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
