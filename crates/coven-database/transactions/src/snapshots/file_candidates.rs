//! What a snapshot does to the stored files waiting to be deleted (§17.10).

use coven_database_domains::merge::file_protection::value as retain_value;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_foundation::id_source::{DeviceId, ObjectId};
use std::collections::BTreeSet;

/// Count every candidate from the applied slot `slot`, as though each lost
/// its protection there.
pub fn count_candidates_from(db: &StoreSql, slot: u64) -> Result<(), DbError> {
    db.execute("UPDATE _coven_file_candidates SET since=?1", [slot.to_be_bytes()])?;
    Ok(())
}

/// Stored files named by the records and losses of the audience snapshot
/// just read into this transaction. A location that won't decode is the
/// snapshot's own failure.
pub fn snapshot_references(
    db: &StoreSql,
    schema: &coven_database_base::write_schema::WriteSchema,
    audience: &coven_merge::Audience,
) -> Result<BTreeSet<(DeviceId, ObjectId)>, DbError> {
    let mut references = BTreeSet::new();
    crate::snapshots::snapshot_install::file_locations(db, schema, audience, |value| {
        retain_value(value, &mut references)
    })
    .and_then(|()| {
        coven_database_domains::merge::loss_record::visit(db, audience, |loss| {
            coven_database_domains::merge::file_protection::loss(&loss, &mut references);
            Ok::<_, DbError>(())
        })
    })
    .map_err(|error| match error {
        DbError::DamagedDatabase => {
            coven_database_base::snapshot_error::invalid("snapshot file location is invalid")
        }
        error => error,
    })?;
    Ok(references)
}
