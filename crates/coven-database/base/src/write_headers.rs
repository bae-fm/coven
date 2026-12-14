//! Checked plaintext headers remain available after queued or received bodies leave.

use crate::sqlite::StoreSql;
use crate::DbError;
use coven_format::write_stream::WriteHeaderFrame;
use coven_merge::WriteId;
use sqlive::rusqlite::params;

/// Keep `header`, the header of a write this device may need again.
pub fn retain(db: &StoreSql, header: &WriteHeaderFrame) -> Result<(), DbError> {
    let bytes = header.encode()?;
    let id = header.header.position;
    let previous = read(db, id)?;
    if let Some(previous) = previous {
        if previous != *header {
            return Err(DbError::InvalidWrite {
                write: id,
                error: coven_merge::MergeError::DuplicateWrite(id),
            });
        }
        return Ok(());
    }
    db.execute(
        "INSERT INTO _coven_write_headers(device,number,header) VALUES(?1,?2,?3)",
        params![id.device, id.number.to_be_bytes(), bytes],
    )?;
    Ok(())
}

/// Delete `id`'s plaintext header, with its applied-write entry (§16.7).
pub fn forget(db: &StoreSql, id: WriteId) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_write_headers WHERE device=?1 AND number=?2",
        params![id.device, id.number.to_be_bytes()],
    )?;
    Ok(())
}

/// The kept header of the write `id`.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
pub fn read(db: &StoreSql, id: WriteId) -> Result<Option<WriteHeaderFrame>, DbError> {
    let bytes: Option<Vec<u8>> = db.query_row(
        "SELECT (SELECT header FROM _coven_write_headers WHERE device=?1 AND number=?2)",
        params![id.device, id.number.to_be_bytes()],
        |row| row.get(0),
    )?;
    bytes
        .map(|bytes| WriteHeaderFrame::decode(&bytes).map_err(|_| DbError::DamagedDatabase))
        .transpose()
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch("INSERT INTO _coven_write_headers SELECT device,n,x'00' FROM fixture;")
        .unwrap();
}
