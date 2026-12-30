//! Whether a source that a write names counts for it (§9.5), and the
//! reference that it wrote (§9.6): read from the rows and from the entries.

use super::{declares, reference, reference_at};
use crate::merge::merge_store::MergeStore;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, encoded};
use coven_database_base::write_metadata::StoredWrite;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{source_names, DbError};
use coven_format::merge_fields;
use coven_format::snapshot_rows::WrittenReference;
use coven_format::write::WriteHeader;
use coven_format::write_sources::{CellSource, ChangeId};
use coven_merge::{Audience, ForeignKey, RowId};
use sqlive::rusqlite::params;

/// Whether the write of `header` had not read the shared state of `audience`
/// through the end `ended` of an entry there. No write had read an end with no
/// slot.
fn unread(
    db: &StoreSql,
    header: &WriteHeader,
    audience: &Audience,
    ended: Option<Vec<u8>>,
) -> Result<bool, DbError> {
    let Some(slot) = ended.filter(|slot| !slot.is_empty()) else {
        return Ok(true);
    };
    let slot = counter(slot)?;
    // No write had read an audience's shared state past what its header says.
    if slot > header.read_through {
        return Ok(true);
    }
    let shared = crate::history::shared_reads::SharedReads::read(db)?;
    Ok(slot > shared.through(audience, header.position, header.read_through))
}

/// How a source that a write names stands for that write (§9.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    /// It holds something of its row, or ended where the write had not read.
    Counts,
    /// Its write landed, or waits in this device's queue, and it holds
    /// nothing and has no entry that the write had not read: it was refused,
    /// or the write claims to build on what its author had seen replaced.
    Dropped,
    /// Its write hasn't landed: the evidence is still unavailable.
    Unknown,
}

/// How `source`, whose write's stored row is `stored`, stands for the write of
/// `header`.
fn standing(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
    stored: Option<&StoredWrite>,
) -> Result<Standing, DbError> {
    let Some(stored) = stored else {
        return landed(db, header, source);
    };
    let row = &source.row;
    let entry = db
        .query(
            "SELECT ended FROM _coven_past_changes WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4",
            params![stored.ordinal, row.table, row.key, &row.audience],
            |r| r.get::<_, Option<Vec<u8>>>(0),
        )?
        .pop();
    if let Some(ended) = entry {
        return Ok(if unread(db, header, &row.audience, ended)? {
            Standing::Counts
        } else {
            Standing::Dropped
        });
    }
    if holds(db, call, stored, row)? {
        return Ok(Standing::Counts);
    }
    if stored.slot.is_none() {
        // This device's own write, waiting for its slot.
        return Ok(Standing::Dropped);
    }
    landed(db, header, source)
}

/// How a source stands that this device has nothing of: dropped once its write
/// landed, which its device's later writes show.
fn landed(db: &StoreSql, header: &WriteHeader, source: &ChangeId) -> Result<Standing, DbError> {
    Ok(if coven_database_base::write_metadata::landed_before(db, source.write, header.position)? {
        Standing::Dropped
    } else {
        Standing::Unknown
    })
}

/// Whether the write `stored` sets a cell of the row it named `row`, or
/// supplies its generation.
pub(crate) fn holds(
    db: &StoreSql,
    call: &StoreCall<'_>,
    stored: &StoredWrite,
    row: &RowId,
) -> Result<bool, DbError> {
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let Some(table) = source_names::table(db, stored.schema_version, &row.table, version)? else {
        return Ok(false);
    };
    Ok(db
        .query(
            "SELECT write_id=?4 OR EXISTS(SELECT 1 FROM _coven_cells c WHERE c.row_id=r.id AND c.write_id=?4)
             FROM _coven_rows r WHERE table_name=?1 AND key=?2 AND audience=?3 ORDER BY generation DESC LIMIT 1",
            params![table, row.key, &row.audience, stored.ordinal],
            |r| r.get(0),
        )?
        .pop()
        .unwrap_or(false))
}

/// Whether this device has `change` as accepted: it holds something of its row,
/// or has an entry. This holds for a change whose entry no device can have
/// forgotten yet.
pub fn accepted(db: &StoreSql, call: &StoreCall<'_>, change: &ChangeId) -> Result<bool, DbError> {
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, change.write)? else {
        return Ok(false);
    };
    let row = &change.row;
    let entry: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_past_changes WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4)",
        params![stored.ordinal, row.table, row.key, &row.audience],
        |r| r.get(0),
    )?;
    Ok(entry || holds(db, call, &stored, row)?)
}

/// Whether the row of `source`, which a change names for the row's generation
/// `generation`, can have it from there. A rebuild runs a migration over other
/// rows than its device had, so a migration write may have made no such generation
/// (§9.5): the row then lacks it, or has it from a later write. Any other write
/// makes on each device what it made on its own.
pub fn founds(
    db: &StoreSql,
    call: &StoreCall<'_>,
    source: &ChangeId,
    generation: u64,
) -> Result<bool, DbError> {
    if !crate::history::shared_reads::migration_write(db, source.write)? {
        return Ok(true);
    }
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, source.write)? else {
        // Nothing here tells of it, and `counts` finds that.
        return Ok(true);
    };
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let row = &source.row;
    let Some(table) = source_names::table(db, stored.schema_version, &row.table, version)? else {
        return Ok(false);
    };
    let made = db
        .query(
            "SELECT w.timestamp FROM _coven_rows r JOIN _coven_writes w ON w.id=r.write_id
             WHERE r.table_name=?1 AND r.key=?2 AND r.audience=?3 AND r.generation=?4",
            params![table, row.key, &row.audience, generation.to_be_bytes().as_slice()],
            |r| r.get::<_, Vec<u8>>(0),
        )?
        .pop();
    Ok(match made {
        Some(made) => decoded(merge_fields::decode_timestamp(&made))? <= stored.timestamp,
        None => false,
    })
}

/// Whether `source` counts for the write of `header`. One whose write hasn't
/// landed waits.
pub fn counts(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
) -> Result<bool, DbError> {
    let stored = coven_database_base::write_metadata::stored_write(db, source.write)?;
    counts_stored(db, call, header, source, stored.as_ref())
}

/// [`counts`] of `source`, whose write's stored row is `stored`.
pub(crate) fn counts_stored(
    db: &StoreSql,
    call: &StoreCall<'_>,
    header: &WriteHeader,
    source: &ChangeId,
    stored: Option<&StoredWrite>,
) -> Result<bool, DbError> {
    match standing(db, call, header, source, stored)? {
        Standing::Counts => Ok(true),
        Standing::Dropped => Ok(false),
        Standing::Unknown => Err(DbError::MissingWriteSources(vec![source.clone()])),
    }
}

/// The reference that `setter` wrote through `key`, which the write of
/// `header` names as version `header.schema_version` does, in the row's
/// incarnation `incarnation`: from the setter's entry when it has one that
/// the write had not read, and otherwise from the row's cell while the setter
/// sets it and the current schema has the key (§9.6). The entry comes first:
/// a cell whose foreign key a migration dropped has no parent for it.
pub fn written(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    store: &MergeStore<'_>,
    header: &WriteHeader,
    table: &str,
    setter: &CellSource,
    key: &ForeignKey,
    incarnation: u64,
) -> Result<Option<WrittenReference>, DbError> {
    let Some(stored) = coven_database_base::write_metadata::stored_write(db, setter.change.write)?
    else {
        return Ok(None);
    };
    let row = &setter.change.row;
    let (judged, from) = (header.schema_version, stored.schema_version);
    if let Some(named) = source_names::foreign_key(db, judged, from, table, &row.table, key)? {
        let entry = db
            .query(
                "SELECT incarnation,reference,ended FROM _coven_past_references
                 WHERE write_id=?1 AND table_name=?2 AND key=?3 AND audience=?4 AND column_name=?5 AND foreign_key=?6",
                params![
                    stored.ordinal,
                    row.table,
                    row.key,
                    &row.audience,
                    setter.column,
                    encoded(merge_fields::encode_foreign_key(&named))?
                ],
                |r| {
                    Ok((
                        counter(r.get(0)?)?,
                        decoded(merge_fields::decode_reference(&r.get::<_, Vec<u8>>(1)?))?,
                        r.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                },
            )?
            .pop();
        if let Some((set_in, written, ended)) = entry {
            if unread(db, header, &row.audience, ended)? {
                return if set_in == incarnation {
                    reference_at(db, from, judged, written).map(Some)
                } else {
                    Ok(None)
                };
            }
        }
    }
    let version = coven_database_base::transaction_constants::schema_version(db, call)?;
    let Some(current) = source_names::table(db, from, &row.table, version)? else {
        return Ok(None);
    };
    let state = store.row(&RowId { table: current.clone(), ..row.clone() })?.state;
    if state.generation() != incarnation {
        return Ok(None);
    }
    let Some(key) = source_names::foreign_key(db, judged, version, table, &current, key)? else {
        return Ok(None);
    };
    let Some(column) =
        source_names::column(db, from, &row.table, &setter.column, version, &current)?
    else {
        return Ok(None);
    };
    match state.cells().get(&column) {
        Some(cell) if cell.write == setter.change.write && declares(schema, &current, &key) => {
            reference_at(db, version, judged, reference(&cell.value, &key)).map(Some)
        }
        _ => Ok(None),
    }
}
