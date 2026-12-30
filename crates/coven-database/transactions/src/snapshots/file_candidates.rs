//! What a snapshot load does to the stored files waiting to be deleted (§17.10).

use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;

/// Count every candidate from the applied slot `slot`, as though each lost
/// its protection there.
pub fn count_candidates_from(db: &StoreSql, slot: u64) -> Result<(), DbError> {
    db.execute("UPDATE _coven_file_candidates SET since=?1", [slot.to_be_bytes()])?;
    Ok(())
}
