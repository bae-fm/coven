//! This device's file references follow a migration's renames (§18): the
//! references of a renamed table, and of a renamed file column, take the new
//! names in the migration's own transaction, as the merge state does
//! (`migration_state.rs`). Files are keyed by their own ids, which no rename
//! changes.

use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;

/// Move the files' records to the names the migration gave.
pub fn carry(db: &StoreSql, names: &MigrationMatch) -> Result<(), DbError> {
    let columns: Vec<_> = names.columns.iter().filter(|((_, old), new)| old != *new).collect();
    // Stage names first, so a swap of two names can't collide on a key.
    for (index, ((table, old), _)) in columns.iter().enumerate() {
        coven_database_domains::merge::file_protection::rename_reference_column(
            db,
            table,
            old,
            &format!("coven_migration_column_{index}"),
        )?;
    }
    for (index, ((table, _), new)) in columns.iter().enumerate() {
        coven_database_domains::merge::file_protection::rename_reference_column(
            db,
            table,
            &format!("coven_migration_column_{index}"),
            new,
        )?;
    }
    let tables: Vec<_> = names.tables.iter().filter(|(old, new)| old != new).collect();
    for (index, (old, _)) in tables.iter().enumerate() {
        coven_database_domains::merge::file_protection::rename_reference_table(
            db,
            old,
            &format!("coven_migration_table_{index}"),
        )?;
    }
    for (index, (_, new)) in tables.iter().enumerate() {
        coven_database_domains::merge::file_protection::rename_reference_table(
            db,
            &format!("coven_migration_table_{index}"),
            new,
        )?;
    }
    Ok(())
}
