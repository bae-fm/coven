//! Derive received values from the migration's retained schema identities.

use crate::migrations::migration::MigrationKind;
use crate::Migration;
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::received_migration::ReceivedMigration;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_base::{SyncedTable, WritePermission};
use sqlive::rusqlite::params;
use std::collections::BTreeMap;

/// Keep the schemas of the breaking step to `version`, which late writes
/// convert through.
pub fn retain(
    db: &StoreSql,
    version: u32,
    before: &Schema,
    after: &Schema,
    names: &MigrationMatch,
) -> Result<(), DbError> {
    let tables = serde_json::to_vec(&names.tables).expect("string map");
    let columns =
        serde_json::to_vec(&names.columns.iter().collect::<Vec<_>>()).expect("string pairs");
    db.execute(
        "INSERT INTO _coven_conversion_schemas VALUES(?1,?2,?3,?4,?5)",
        params![version, before.encode(), after.encode(), tables, columns],
    )?;
    Ok(())
}

/// The kept breaking steps, each with its conversion.
pub fn read(
    db: &StoreSql,
    migrations: &[Migration],
) -> Result<BTreeMap<u32, ReceivedMigration>, DbError> {
    let steps = db.query(
        "SELECT version,before_schema,after_schema,tables,columns FROM _coven_conversion_schemas ORDER BY version",
        [], |r| {
            let decode = |index| -> sqlive::rusqlite::Result<serde_json::Value> {
                serde_json::from_slice(&r.get::<_, Vec<u8>>(index)?).map_err(|error|
                    coven_database_base::write_encoding::decode_failure(index, sqlive::rusqlite::types::Type::Blob, error))
            };
            let tables = serde_json::from_value(decode(3)?).map_err(|error|
                coven_database_base::write_encoding::decode_failure(3, sqlive::rusqlite::types::Type::Blob, error))?;
            let columns: Vec<((String, String), String)> = serde_json::from_value(decode(4)?).map_err(|error|
                coven_database_base::write_encoding::decode_failure(4, sqlive::rusqlite::types::Type::Blob, error))?;
            Ok((r.get::<_,u32>(0)?, Schema::decode(&r.get::<_,Vec<u8>>(1)?)?,
                Schema::decode(&r.get::<_,Vec<u8>>(2)?)?, MigrationMatch { tables, columns: columns.into_iter().collect() }))
        },
    )?;
    steps
        .into_iter()
        .map(|(version, before, after, names)| {
            let migration =
                migrations.iter().find(|m| m.version == version).ok_or(DbError::DamagedDatabase)?;
            let MigrationKind::Breaking(old_writes) = &migration.kind else {
                return Err(DbError::MigrationKindMismatch { version });
            };
            Ok((
                version,
                ReceivedMigration { before, after, names, old_writes: old_writes.clone() },
            ))
        })
        .collect()
}

/// For each `owner_only()` table of `tables` that had no owners before one of
/// the breaking steps, by its name in `tables`, the newest version that gave
/// it its owners: the step before which `starts_from` declares it without
/// `owner_only()`. A table absent there began to sync at that step or later,
/// and each of its rows was written with the owners it has.
pub fn owners_since(
    tables: &[SyncedTable],
    migrations: &[Migration],
    steps: &BTreeMap<u32, ReceivedMigration>,
) -> Result<BTreeMap<String, u32>, DbError> {
    let mut since = BTreeMap::new();
    for table in tables.iter().filter(|t| t.permission == WritePermission::Owner) {
        let mut name = table.name.clone();
        for (version, step) in steps.iter().rev() {
            let Some((before, _)) =
                step.names.tables.iter().find(|(_, after)| after.eq_ignore_ascii_case(&name))
            else {
                break;
            };
            let migration = migrations
                .iter()
                .find(|m| m.version == *version)
                .ok_or(DbError::DamagedDatabase)?;
            match migration
                .starts_from
                .iter()
                .find(|declared| declared.name.eq_ignore_ascii_case(before))
            {
                Some(declared) if declared.permission == WritePermission::Owner => {
                    name.clone_from(before);
                }
                Some(_) => {
                    since.insert(table.name.clone(), *version);
                    break;
                }
                None => break,
            }
        }
    }
    Ok(since)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_conversion_schemas SELECT i,x'00',x'00',x'00',x'00' FROM fixture;",
    )
    .unwrap();
}
