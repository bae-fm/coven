//! Persist exactly the row updates produced by coven-merge, with their record.
use crate::history::past_changes::End;
use crate::merge::merge_store::MergeStore;
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::encoded;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{
    merge_fields,
    value::Value,
    write::{RowChange, WriteRecord},
};
use coven_merge::{Audience, LostChange, RowId, RowUpdate, WriteId};
use sqlive::rusqlite::params;
use std::collections::BTreeMap;

/// Store a write and the row updates merging it produced. Returns each
/// present row's current generation, as `persist` does.
pub fn commit<'c>(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    record: &WriteRecord,
    accepted: impl IntoIterator<Item = &'c RowChange>,
    store: &MergeStore<'_>,
    updates: &BTreeMap<RowId, RowUpdate<Value>>,
    end: End,
) -> Result<BTreeMap<RowId, StoredGeneration>, DbError> {
    let write_id = retain_original(database, &record.header, None)?;
    crate::history::past_changes::merged(
        database,
        call,
        schema,
        store,
        &record.header,
        write_id,
        accepted,
        updates,
        end,
    )?;
    persist(
        database,
        call,
        updates,
        |row| store.row(row),
        |id| Ok(if id == record.header.position { write_id } else { store.write_ordinal(id) }),
    )
}

/// Keep the metadata of the applied write `write`.
pub fn retain_metadata(
    database: &StoreSql,
    write: &coven_format::snapshot_rows::AppliedWrite,
) -> Result<i64, DbError> {
    retain(
        database,
        write.id,
        write.timestamp,
        write.read_through,
        write.schema_version,
        Some(write.slot),
    )
}

/// Keep the header and slot of a write, and what a migration write tells of
/// its device's later ones (§18.5).
pub fn retain_original(
    database: &StoreSql,
    header: &coven_format::write::WriteHeader,
    slot: Option<coven_merge::Slot>,
) -> Result<i64, DbError> {
    crate::history::shared_reads::note(database, header)?;
    retain(
        database,
        header.position,
        header.timestamp,
        header.read_through,
        header.schema_version,
        slot,
    )
}

/// Refuse a landing write that read less than its device's earlier landed
/// writes (§7.1): a genuine device's applied slot never goes back, and
/// forgetting past changes relies on it (§16.7).
pub fn check_reads(
    database: &StoreSql,
    header: &coven_format::write::WriteHeader,
) -> Result<(), DbError> {
    let earlier = coven_database_base::write_metadata::landed_below(database, header.position)?;
    if earlier.is_some_and(|earlier| header.read_through < earlier.read_through) {
        return Err(DbError::InvalidWrite {
            write: header.position,
            error: coven_merge::MergeError::CausalClosure(header.position),
        });
    }
    Ok(())
}

/// Keep the write `id`'s timestamp, read position, schema version and slot.
pub fn retain(
    database: &StoreSql,
    id: WriteId,
    timestamp: coven_merge::Timestamp,
    read_through: u64,
    schema_version: u32,
    slot: Option<coven_merge::Slot>,
) -> Result<i64, DbError> {
    let stamp = encoded(merge_fields::encode_timestamp(&timestamp))?;
    if let Some(known) = coven_database_base::write_metadata::stored_write(database, id)? {
        if known.timestamp != timestamp
            || known.read_through != read_through
            || known.schema_version != schema_version
            || slot.zip(known.slot).is_some_and(|(slot, old)| slot != old)
        {
            return Err(DbError::InvalidWrite {
                write: id,
                error: coven_merge::MergeError::DuplicateWrite(id),
            });
        }
        if let Some(slot) = slot.filter(|_| known.slot.is_none()) {
            database.execute(
                "UPDATE _coven_writes SET slot=?1 WHERE id=?2",
                params![slot.get().to_be_bytes().as_slice(), known.ordinal],
            )?;
        }
        return Ok(known.ordinal);
    }
    // This device may have forgotten the write's entry: a later write of its
    // device that landed before this slot shows it landed already (§16.7).
    if let Some(slot) = slot {
        if coven_database_base::write_metadata::later_landed_before(database, id, slot)? {
            return Err(DbError::InvalidWrite {
                write: id,
                error: coven_merge::MergeError::DuplicateWrite(id),
            });
        }
    }
    Ok(database.query_row(
        "INSERT INTO _coven_writes(timestamp,number,read_through,slot,schema_version) VALUES(?1,?2,?3,?4,?5) RETURNING id",
        params![stamp, id.number.to_be_bytes().as_slice(), read_through.to_be_bytes().as_slice(), slot.map(|s|s.get().to_be_bytes().to_vec()), schema_version],
        |r| r.get(0))?)
}

/// Take the write `id` out of its slot, so that no snapshot lists it.
pub fn take_from_its_slot(database: &StoreSql, id: WriteId) -> Result<(), DbError> {
    if let Some(stored) = coven_database_base::write_metadata::stored_write(database, id)? {
        database.execute("UPDATE _coven_writes SET slot=NULL WHERE id=?1", [stored.ordinal])?;
    }
    Ok(())
}

/// Delete the applied-write entry `ordinal`, which no check reads any more
/// (§16.7). A merge row naming it would refuse the delete.
pub fn forget_entry(database: &StoreSql, ordinal: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_writes WHERE id=?1", [ordinal])?;
    Ok(())
}

/// Which stored rows [`forget`] deletes, with their cells, references, claims
/// and written values.
pub enum StoredRows<'a> {
    /// Every row an audience holds.
    InAudience(&'a Audience),
    /// Every generation of one row.
    Row(&'a RowId),
    /// Every row of a table, in every audience.
    InTable(&'a str),
    /// One stored generation.
    Generation(i64),
}

/// Remove the stored `rows` and their cells, references, claims and written
/// values.
pub fn forget(database: &StoreSql, rows: &StoredRows<'_>) -> Result<(), DbError> {
    delete_children(database, rows)?;
    match rows {
        StoredRows::InAudience(audience) => {
            database.execute("DELETE FROM _coven_rows WHERE audience=?1", [audience])
        }
        StoredRows::Row(row) => database.execute(
            "DELETE FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3",
            params![row.table, row.key, &row.audience],
        ),
        StoredRows::InTable(name) => {
            database.execute("DELETE FROM _coven_rows WHERE table_name=?1", [name])
        }
        StoredRows::Generation(id) => database.execute("DELETE FROM _coven_rows WHERE id=?1", [id]),
    }?;
    Ok(())
}

/// Remove the cells, references, claims and written values of `rows` in
/// `_coven_rows`. The rows themselves stay for the caller to remove or keep.
pub fn delete_children(database: &StoreSql, rows: &StoredRows<'_>) -> Result<(), DbError> {
    crate::merge::written_values::forget(database, rows)?;
    for table in ["_coven_references", "_coven_cells", "_coven_claims"] {
        match rows {
            StoredRows::InAudience(audience) => database.execute(
                &format!(
                    "DELETE FROM {table} WHERE row_id IN (SELECT id FROM _coven_rows WHERE audience=?1)"
                ),
                [audience],
            ),
            StoredRows::Row(row) => database.execute(
                &format!("DELETE FROM {table} WHERE row_id IN (SELECT id FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3)"),
                params![row.table, row.key, &row.audience],
            ),
            StoredRows::InTable(name) => database.execute(
                &format!(
                    "DELETE FROM {table} WHERE row_id IN (SELECT id FROM _coven_rows WHERE table_name=?1)"
                ),
                [name],
            ),
            StoredRows::Generation(id) => database
                .execute(&format!("DELETE FROM {table} WHERE row_id=?1"), [id]),
        }?;
    }
    Ok(())
}

/// A present row's current generation as `persist` stored it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredGeneration {
    /// The generation's `_coven_rows` id.
    pub ordinal: i64,
    /// Whether `persist` inserted the generation's `_coven_rows` row, rather
    /// than finding it already stored. Nothing deletes a `_coven_rows` row
    /// without its cells, written values and claims (`forget`), so an inserted
    /// row has none until the transaction stores them.
    pub fresh: bool,
}

/// Store each row's update over its prior record. Returns each present row's
/// current generation.
pub fn persist(
    database: &StoreSql,
    call: &StoreCall<'_>,
    updates: &BTreeMap<RowId, RowUpdate<Value>>,
    prior: impl Fn(&RowId) -> Result<crate::merge::merge_store::StoredRow, DbError>,
    ordinal: impl Fn(WriteId) -> Result<i64, DbError>,
) -> Result<BTreeMap<RowId, StoredGeneration>, DbError> {
    let mut present = BTreeMap::new();
    let mut olds = Vec::with_capacity(updates.len());
    let mut cells = crate::merge::write_commit_store::StoredCells::default();
    let mut stores = Vec::new();
    for (row, update) in updates {
        let old = prior(row)?;
        for (generation, writer) in update.state.generations() {
            if old.state.generations().get(generation) != Some(writer) {
                stores.push(crate::merge::write_commit_store::Generation {
                    row,
                    generation: *generation,
                    writer: ordinal(*writer)?,
                    columns: if *generation == update.state.generation() {
                        crate::merge::write_commit_store::set_of(
                            &mut cells,
                            database,
                            call,
                            &update.state,
                        )?
                    } else {
                        None
                    },
                });
            }
        }
        olds.push(old);
    }
    let mut generations = crate::merge::write_commit_store::store_generations(database, &stores)?;
    let mut all_references = Vec::new();
    for ((row, update), old) in updates.iter().zip(olds) {
        let audience = &row.audience;
        // The row's current generation, when this write stores it.
        let current = generations.remove(&(row, update.state.generation()));
        let advanced = old.state.generation() != update.state.generation();
        if advanced {
            if let Some(ordinal) = old.ordinal {
                delete_children(database, &StoredRows::Generation(ordinal))?;
                if old.state.present() {
                    database
                        .execute("UPDATE _coven_rows SET columns_id=NULL WHERE id=?1", [ordinal])?;
                }
            }
            if let Some(loss) = old.loss {
                crate::merge::loss_record::delete(database, loss)?;
            }
        }
        if update.state.present() {
            let set_stored = current.is_some();
            let stored = match current {
                Some(stored) => stored,
                None => StoredGeneration {
                    ordinal: database.query_row("SELECT id FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4",params![row.table,row.key,audience,update.state.generation().to_be_bytes().as_slice()],|r| r.get(0))?,
                    fresh: false,
                },
            };
            let row_ordinal = stored.ordinal;
            present.insert(row.clone(), stored);
            crate::merge::write_commit_store::take_row(
                &mut cells,
                database,
                call,
                stored,
                set_stored,
                &old.state,
                &update.state,
                &ordinal,
            )?;
            for (name, cell) in update.state.cells() {
                if !advanced && old.state.cells().get(name) == Some(cell) {
                    continue;
                }
                let column = coven_database_base::transaction_constants::column_id(
                    database, call, &row.table, name,
                )?;
                let previous = old.state.cells().get(name).map(|c| &c.value.parents);
                if !advanced {
                    if let Some(previous) = previous {
                        for key in
                            previous.keys().filter(|key| !cell.value.parents.contains_key(*key))
                        {
                            let key = coven_database_base::row_queries::foreign_key(
                                database, call, &row.table, key,
                            )?;
                            database.execute("DELETE FROM _coven_references WHERE row_id=?1 AND column_id=?2 AND foreign_key_id=?3",params![row_ordinal,column,key])?;
                        }
                    }
                }
                for (key, parent) in &cell.value.parents {
                    if !advanced && previous.and_then(|p| p.get(key)) == Some(parent) {
                        continue;
                    }
                    let key = coven_database_base::row_queries::foreign_key(
                        database, call, &row.table, key,
                    )?;
                    all_references.push((row_ordinal, column, key, parent));
                }
            }
        }
        for change in &update.lost_changes {
            match change {
                LostChange::Remove(key) => {
                    crate::merge::loss_record::delete(database, old.lost_ids[key])?
                }
                LostChange::Put(key, value) => crate::merge::loss_record::put_write_loss(
                    database,
                    call,
                    row,
                    key,
                    value,
                    old.lost_ids.get(key).copied(),
                )?,
            }
        }
    }
    crate::merge::write_commit_store::store_cells(database, cells)?;
    crate::merge::write_commit_store::store_references(database, &all_references)?;
    Ok(present)
}

/// Replace the unique-constraint claims of the stored generation `row`,
/// which holds `audience`'s row, with `claims`, each a constraint's id and
/// the value the row claims. Unchanged claims are left alone. A `fresh`
/// generation (see [`StoredGeneration`]) has none to read.
pub fn store_claims(
    database: &StoreSql,
    row: i64,
    fresh: bool,
    audience: &Audience,
    claims: &BTreeMap<i64, Vec<u8>>,
) -> Result<(), DbError> {
    let previous: BTreeMap<i64, Vec<u8>> = if fresh {
        BTreeMap::new()
    } else {
        database
            .query("SELECT constraint_id,value FROM _coven_claims WHERE row_id=?1", [row], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .into_iter()
            .collect()
    };
    for constraint in previous.keys().filter(|c| !claims.contains_key(c)) {
        database.execute(
            "DELETE FROM _coven_claims WHERE row_id=?1 AND constraint_id=?2",
            params![row, constraint],
        )?;
    }
    for (constraint, value) in claims {
        if previous.get(constraint) != Some(value) {
            database.execute("INSERT INTO _coven_claims(row_id,constraint_id,audience,value) VALUES(?1,?2,?3,?4) ON CONFLICT(row_id,constraint_id) DO UPDATE SET value=excluded.value", params![row,constraint,audience,value])?;
        }
    }
    Ok(())
}

/// Table `old`'s stored rows take the name `new`.
pub fn rename_table(database: &StoreSql, old: &str, new: &str) -> Result<(), DbError> {
    database
        .execute("UPDATE _coven_rows SET table_name=?2 WHERE table_name=?1", params![old, new])?;
    Ok(())
}

/// Delete the cells, references and written values of column `id`, which a
/// migration dropped, and take it out of each column set.
pub fn forget_column(database: &StoreSql, id: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_references WHERE column_id=?1", [id])?;
    database.execute("DELETE FROM _coven_cells WHERE column_id=?1", [id])?;
    crate::merge::write_commit_store::forget_set_column(database, id)?;
    crate::merge::written_values::forget_column(database, id)
}

/// The cells, references and written values of column `old` move to column
/// `new`, which replaces it in each column set.
pub fn move_column(database: &StoreSql, old: i64, new: i64) -> Result<(), DbError> {
    crate::merge::written_values::move_column(database, old, new)?;
    for table in ["_coven_cells", "_coven_column_sets"] {
        database.execute(
            &format!("UPDATE {table} SET column_id=?2 WHERE column_id=?1"),
            params![old, new],
        )?;
    }
    database.execute(
        "UPDATE _coven_references SET column_id=?2 WHERE column_id=?1",
        params![old, new],
    )?;
    Ok(())
}

/// Delete the references through foreign key `id`, which a migration dropped.
pub fn forget_foreign_key(database: &StoreSql, id: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_references WHERE foreign_key_id=?1", [id])?;
    Ok(())
}

/// The references through foreign key `id` name their parent table `parent`.
pub fn repoint_references(database: &StoreSql, id: i64, parent: &str) -> Result<(), DbError> {
    database.execute(
        "UPDATE _coven_references SET parent_table=?2 WHERE foreign_key_id=?1 AND parent_table<>?2",
        params![id, parent],
    )?;
    Ok(())
}

/// The merge store's row id of the write `id`.
pub(crate) fn ordinal(database: &StoreSql, id: WriteId) -> Result<i64, DbError> {
    Ok(database.query_row(
        &format!("SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number=?2"),
        params![id.device, id.number.to_be_bytes().as_slice()],
        |r| r.get(0),
    )?)
}

/// Delete the claims on unique constraint `id`, which a migration dropped.
pub fn forget_constraint(database: &StoreSql, id: i64) -> Result<(), DbError> {
    database.execute("DELETE FROM _coven_claims WHERE constraint_id=?1", [id])?;
    Ok(())
}

/// Take `row`, which a second generation deleted, back to its first: the
/// second generation's record goes, and the first holds exactly `cells`,
/// each a column's id and the id of the write that set it.
#[cfg(any(test, feature = "test-utils"))]
pub fn restore_first_generation(
    db: &StoreSql,
    row: &coven_merge::RowId,
    cells: &[(i64, i64)],
) -> Result<(), coven_database_base::DbError> {
    let audience = &row.audience;
    db.execute(
        "DELETE FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4",
        coven_database_base::params![row.table, row.key, audience, 2u64.to_be_bytes().as_slice()],
    )?;
    let (id, writer): (i64, i64) = db.query_row(
        "SELECT id,write_id FROM _coven_rows WHERE table_name=?1 AND key=?2 AND audience=?3 AND generation=?4",
        coven_database_base::params![row.table, row.key, audience, 1u64.to_be_bytes().as_slice()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut own: Vec<i64> =
        cells.iter().filter(|(_, write)| *write == writer).map(|(column, _)| *column).collect();
    own.sort_unstable();
    let set = if own.is_empty() {
        None
    } else {
        Some(crate::merge::write_commit_store::column_set(db, &own)?)
    };
    db.execute(
        "UPDATE _coven_rows SET columns_id=?2 WHERE id=?1",
        coven_database_base::params![id, set],
    )?;
    db.execute("DELETE FROM _coven_cells WHERE row_id=?1", [id])?;
    for (column, write) in cells.iter().filter(|(_, write)| *write != writer) {
        db.execute(
            "INSERT INTO _coven_cells(column_id,row_id,write_id) VALUES(?1,?2,?3)",
            coven_database_base::params![column, id, write],
        )?;
    }
    Ok(())
}

/// Damage: take every merge record of `table`'s rows away, leaving the rows.
#[cfg(any(test, feature = "test-utils"))]
pub fn plant_unrecorded_rows(
    db: &StoreSql,
    table: &str,
) -> Result<(), coven_database_base::DbError> {
    db.execute(
        "DELETE FROM _coven_cells WHERE row_id IN (SELECT id FROM _coven_rows WHERE table_name=?1)",
        [table],
    )?;
    db.execute("DELETE FROM _coven_rows WHERE table_name=?1", [table])?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_writes
           SELECT i,CAST(n || device AS BLOB),n,counter(0),n,1 FROM fixture;
         INSERT INTO _coven_rows SELECT i,tab,key,audience,counter(1),i,i FROM fixture;
         INSERT INTO _coven_column_sets SELECT i,i FROM fixture;
         INSERT INTO _coven_cells
           SELECT (i-1)%1024+1+offset,i,i FROM fixture
           CROSS JOIN (SELECT 0 AS offset UNION ALL SELECT 1024 UNION ALL SELECT 2048);
         INSERT INTO _coven_references SELECT i,(i-1)%1024+1,i,tab,key,audience,counter(1) FROM fixture;
         INSERT INTO _coven_claims SELECT i,i,audience,key FROM fixture;",
    )
    .unwrap();
}

/// Record a write made at schema version 1 as coven-merge's commit would, with
/// only its counters: its timestamp, its number, the slot it read through and
/// the slot it landed in, if it has.
#[cfg(any(test, feature = "test-utils"))]
pub fn record_write(
    db: &StoreSql,
    timestamp: &[u8],
    number: u64,
    read_through: u64,
    slot: Option<u64>,
) {
    db.execute(
        "INSERT INTO _coven_writes(timestamp,number,read_through,slot,schema_version) VALUES(?1,?2,?3,?4,1)",
        coven_database_base::params![
            timestamp,
            number.to_be_bytes(),
            read_through.to_be_bytes(),
            slot.map(u64::to_be_bytes)
        ],
    )
    .unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (
            "write_commit.rs",
            "DELETE FROM _coven_cells WHERE column_id=?1"
            | "UPDATE {table} SET column_id=?2 WHERE column_id=?1",
            "_coven_cells",
        ) => Some("once per migration: move/drop a column and check its cell references"),
        _ => None,
    }
}

/// Damage every write's timestamp.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_timestamps(db: &StoreSql) {
    db.batch(
        "PRAGMA ignore_check_constraints=ON; UPDATE _coven_writes SET timestamp=x'00';
         PRAGMA ignore_check_constraints=OFF;",
    )
    .unwrap()
}

#[cfg(test)]
#[path = "write_commit_tests.rs"]
mod tests;
