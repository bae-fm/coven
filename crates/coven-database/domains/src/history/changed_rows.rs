//! The last slot that could have changed each row of an audience since its
//! newest ordinary snapshot (§16.1).
//!
//! A row is a table's name with a key, as a record spells them. A past change
//! and a frozen loss keep the name that their write used, so a row change marks
//! its row under each name that its table has had
//! (`ChangedRows.names_marked`). A mark too many costs its key in one file.

use crate::staging::staged_rows::records_table;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::encoded;
use coven_database_base::{source_names, DbError};
use coven_format::{merge_fields, write::WriteHeader};
use coven_merge::{Audience, RowId, Slot};
use sqlive::rusqlite::params;

/// Mark each row that the staged records of `header`'s write name in
/// `audience`, whether or not its change is accepted. The write lands in
/// `slot`.
pub fn landed(
    db: &StoreSql,
    header: &WriteHeader,
    audience: &Audience,
    slot: Slot,
) -> Result<(), DbError> {
    let write = encoded(merge_fields::encode_write_id(&header.position))?;
    let records = records_table(header);
    let tables: Vec<String> = db.query(
        &format!("SELECT DISTINCT table_name FROM {records} WHERE write_id=?1 AND audience=?2"),
        params![write, audience],
        |r| r.get(0),
    )?;
    for table in tables {
        for name in source_names::names(db, header.schema_version, &table)? {
            db.execute(
                &format!(
                    "INSERT INTO _coven_changed_rows(audience,table_name,key,slot)
                     SELECT ?2,?4,key,?5 FROM {records} WHERE write_id=?1 AND audience=?2 AND table_name=?3
                     ON CONFLICT DO UPDATE SET slot=excluded.slot"
                ),
                params![write, audience, table, name, slot.get().to_be_bytes()],
            )?;
        }
    }
    Ok(())
}

/// Mark the row whose lost value a write in `slot` dismissed. The dismissal
/// names it as the loss does, and changes nothing under another name.
pub fn dismissed(db: &StoreSql, row: &RowId, slot: Slot) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_changed_rows(audience,table_name,key,slot) VALUES(?1,?2,?3,?4)
         ON CONFLICT DO UPDATE SET slot=excluded.slot",
        params![row.audience, row.table, row.key, slot.get().to_be_bytes()],
    )?;
    Ok(())
}

/// Mark a row whose record a loaded file that isn't whole gave, as the file
/// names it. `through` is where the file ends, at or after the row's last
/// change.
pub fn loaded(
    db: &StoreSql,
    audience: &Audience,
    table: &str,
    key: &[u8],
    through: u64,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_changed_rows(audience,table_name,key,slot) VALUES(?1,?2,?3,?4)",
        params![audience, table, key, through.to_be_bytes()],
    )?;
    Ok(())
}

/// Forget the marks of `audience` at or below `through`, the coverage of an
/// ordinary snapshot that a slot announced.
pub fn forget_through(db: &StoreSql, audience: &Audience, through: u64) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_changed_rows WHERE audience=?1 AND slot<=?2",
        params![audience, through.to_be_bytes()],
    )?;
    Ok(())
}

/// Forget the marks of `audience`, whose records a load replaces.
pub fn forget_audience(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_changed_rows WHERE audience=?1", [audience])?;
    Ok(())
}

/// Fill the table from the rows of the plan audit's `fixture` table, inside its
/// transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT OR IGNORE INTO _coven_changed_rows SELECT audience,tab,key,n FROM fixture;",
    )
    .unwrap();
}
