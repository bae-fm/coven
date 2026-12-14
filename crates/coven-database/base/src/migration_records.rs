//! The migration write's tables: its whole records, which wait while its
//! marker's slot is applied, and the losses its freezes keep (§18.4, §18.5).

use crate::sqlite::StoreSql;
use crate::DbError;

/// Keep the freezes the run made, which it listed in
/// `temp._coven_migration_frozen`, as the losses of the migration write
/// `migration`.
pub fn keep_frozen(db: &StoreSql, migration: coven_merge::WriteId) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_migration_losses(write_id,audience,record) SELECT ?1,audience,record FROM temp._coven_migration_frozen",[coven_format::merge_fields::encode_write_id(&migration)?])?;
    Ok(())
}

/// Keep a freeze of the counted state kept aside, which the migration write
/// `migration` puts where its own freezes don't replace it (§18.5).
pub fn keep_counted_loss(
    db: &StoreSql,
    migration: coven_merge::WriteId,
    loss: &coven_format::loss::Loss,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_migration_counted_losses(write_id,audience,record) VALUES(?1,?2,?3) ON CONFLICT DO NOTHING",
        sqlive::rusqlite::params![
            coven_format::merge_fields::encode_write_id(&migration)?,
            &loss.row.audience,
            coven_format::merge_fields::encode_loss(loss)?
        ],
    )?;
    Ok(())
}

/// Keep a freeze the breaking migration made, which the migration write
/// `migration` puts as its loss once it applies (§18.5).
pub fn keep_loss(
    db: &StoreSql,
    migration: coven_merge::WriteId,
    loss: &coven_format::loss::Loss,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_migration_losses(write_id,audience,record) VALUES(?1,?2,?3)",
        sqlive::rusqlite::params![
            coven_format::merge_fields::encode_write_id(&migration)?,
            &loss.row.audience,
            coven_format::merge_fields::encode_loss(loss)?
        ],
    )?;
    Ok(())
}

/// Forget the migration losses kept for `audience`, whose state a loaded
/// snapshot replaces.
pub fn forget_audience(db: &StoreSql, audience: &coven_merge::Audience) -> Result<(), DbError> {
    for table in ["_coven_migration_losses", "_coven_migration_counted_losses"] {
        db.execute(&format!("DELETE FROM {table} WHERE audience=?1"), [audience])?;
    }
    Ok(())
}

/// Keep this device's migration write's record whole, for its marker's slot
/// to apply: the marker carries no row changes (§18.4).
pub fn retain_record(
    database: &StoreSql,
    header: &coven_format::write::WriteHeader,
    record: coven_format::write::PartRecord<'_>,
    bytes: &[u8],
) -> Result<(), DbError> {
    let row = record.row();
    database.execute(
        "INSERT INTO _coven_migration_records VALUES(?1,?2,?3,?4,?5)",
        sqlive::rusqlite::params![
            coven_format::merge_fields::encode_write_id(&header.position)?,
            &row.audience,
            row.table,
            row.key,
            bytes
        ],
    )?;
    Ok(())
}

/// Forget one of this device's migration write's whole records, with its
/// kept record, once a loaded snapshot replaced it (§18.5).
pub fn forget_record(
    database: &StoreSql,
    write: &[u8],
    audience: &coven_merge::Audience,
    table: &str,
    key: &[u8],
) -> Result<(), DbError> {
    database.execute(
        "DELETE FROM _coven_migration_records WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4",
        sqlive::rusqlite::params![write, audience, table, key],
    )?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_migration_losses SELECT CAST(device || n AS BLOB),audience,key FROM fixture;
         INSERT INTO _coven_migration_counted_losses SELECT CAST(device || n AS BLOB),audience,key FROM fixture;
         INSERT INTO _coven_migration_records SELECT CAST(device || n AS BLOB),audience,tab,key,x'00' FROM fixture;",
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("migration_records.rs", "INSERT INTO _coven_migration_losses(write_id,audience,record) SELECT ?1,audience,record FROM temp._coven_migration_frozen", "temp._coven_migration_frozen") =>
    Some("the marker retains every loss frozen by this migration"),
        _ => None,
    }
}
