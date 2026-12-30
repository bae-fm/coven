//! The slot at which each kept change stopped being current, and forgetting
//! the records no write still to be judged can name (§16.7).
//!
//! A change is current while it supplies its row's generation or sets one of
//! its present cells. A change that stopped never becomes current again, so a
//! genuine write names it only if it read less than the slot where it
//! stopped; once every device that can still write has written past that
//! slot, and this device's queued writes read past it, its record goes.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, encoded};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::merge_fields;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, RowId, RowState, Slot, WriteId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// The devices that can still write: every device not gone for good (§14.1),
/// this one among them, each with the slot whose entry added it, when known.
/// Kept records wait for each of them (§16.7), and stored files for each of
/// them [`besides`](Self::besides) this one (§17.10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Writers(BTreeMap<DeviceId, Option<u64>>);

impl Writers {
    /// The devices, each with the slot that added it, when known.
    pub fn new(devices: BTreeMap<DeviceId, Option<u64>>) -> Self {
        Self(devices)
    }

    /// These devices without `device`.
    pub fn besides(mut self, device: DeviceId) -> Self {
        self.0.remove(&device);
        self
    }

    /// The devices.
    pub fn devices(&self) -> impl Iterator<Item = DeviceId> + '_ {
        self.0.keys().copied()
    }

    /// The greatest slot every one of these devices has seen: each has landed
    /// a write that read through it, or was added after it, so writes nothing
    /// that read less. `reads` holds the `read_through` of each device's last
    /// landed write, for those that landed one. With no device, every slot.
    pub fn through(&self, reads: &BTreeMap<DeviceId, u64>) -> u64 {
        self.0
            .iter()
            .map(|(device, added)| {
                // A device added at slot `a` writes nothing that read less
                // than `a`; one that landed nothing and whose adding slot
                // isn't known has seen nothing.
                let seen = added.map(|added| added.saturating_sub(1));
                reads.get(device).copied().max(seen).unwrap_or(0)
            })
            .min()
            .unwrap_or(u64::MAX)
    }
}

/// The writes current in a row's merge state: the one that supplied its
/// generation, and each one setting a present cell.
pub fn current(state: &RowState<coven_format::value::Value>) -> BTreeSet<WriteId> {
    state
        .generations()
        .get(&state.generation())
        .copied()
        .into_iter()
        .chain(state.cells().values().map(|cell| cell.write))
        .collect()
}

/// `write`, landing in `slot`, moved `before` to `after`: every other write
/// current before and not after stopped being current at `slot`, and its
/// kept record says so.
pub fn stopped(
    db: &StoreSql,
    call: &StoreCall<'_>,
    write: WriteId,
    before: &RowState<coven_format::value::Value>,
    after: &RowState<coven_format::value::Value>,
    slot: Slot,
) -> Result<(), DbError> {
    let after = current(after);
    for writer in current(before) {
        if writer != write && !after.contains(&writer) {
            stop(db, call, writer, before.row(), slot)?;
        }
    }
    Ok(())
}

/// Record that `writer`'s change at `row`, named as the row is now, stopped
/// being current at `slot`.
pub fn stop(
    db: &StoreSql,
    call: &StoreCall<'_>,
    writer: WriteId,
    row: &RowId,
    slot: Slot,
) -> Result<(), DbError> {
    let Some((_, table)) = crate::history::write_sources::kept_part(db, call, writer, row)? else {
        // A migration write another raise replaced, or one a loaded
        // snapshot covers without its part: no history holds its changes,
        // so there is no record to mark (§9.5).
        tracing::debug!(?writer, ?row, "a write stopped being current with no record held");
        return Ok(());
    };
    stopped_at(db, writer, &row.audience, &table, &row.key, slot)
}

/// Whether `write` is current in a row it just changed, as `updates` leave
/// the rows.
pub fn applied<'a>(
    write: WriteId,
    mut updates: impl Iterator<Item = &'a RowState<coven_format::value::Value>>,
) -> bool {
    updates.any(|state| current(state).contains(&write))
}

/// `write`'s change at `table` and `key` in `audience`, as its write named
/// them, stopped being current at `slot`, unless it had already stopped.
pub fn stopped_at(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    table: &str,
    key: &[u8],
    slot: Slot,
) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_authored_changes SET stop=?5 WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4 AND stop IS NULL",
        params![
            encoded(merge_fields::encode_write_id(&write))?,
            audience,
            table,
            key,
            slot.get().to_be_bytes().as_slice()
        ],
    )?;
    Ok(())
}

/// `write` landed in `slot` and was consumed in `audiences` without being
/// staged, as a write the cut-off refuses: none of its changes there ever
/// became current, so each stops at its own slot.
pub fn none_current(
    db: &StoreSql,
    write: WriteId,
    audiences: &[Audience],
    slot: Slot,
) -> Result<(), DbError> {
    let id = encoded(merge_fields::encode_write_id(&write))?;
    for audience in audiences {
        db.execute(
            "UPDATE _coven_authored_changes SET stop=?3 WHERE write_id=?1 AND audience=?2 AND stop IS NULL",
            params![id, audience, slot.get().to_be_bytes().as_slice()],
        )?;
    }
    Ok(())
}

/// Forget every kept record no write still to be judged here can name: those
/// that stopped being current at or below the slot every device that can
/// still write has seen, and this device's queued writes have read (§16.7).
/// The queue counts apart from this device, which keeps and shows it once
/// it is gone for good and in `writers` no more. Then forget the
/// applied-write entries no check reads any more (`forget_entries`). Run in
/// the transaction that applies a slot, after its writes are judged; it
/// deletes only what nothing can name, so no state is wrong before it runs.
pub fn forget(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    writers: &Writers,
) -> Result<(), DbError> {
    let mut reads = BTreeMap::new();
    for device in writers.devices() {
        if let Some(read) = coven_database_base::write_metadata::last_landed_read(db, device)? {
            reads.insert(device, read);
        }
    }
    let own = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    // No record stopped after the slot this device has applied, so looking
    // past it would mark slots forgotten through before they come.
    let seen = writers.through(&reads).min(coven_database_base::sequence::applied(db)?);
    let through = match coven_database_base::write_metadata::queued_read(db, own)? {
        Some(queued) => seen.min(queued),
        None => seen,
    };
    let (from, newest) = forgotten_through(db)?;
    if through <= from {
        return crate::history::forget_entries::forget(db, through, newest);
    }
    let candidates = db.query(
        "SELECT write_id,audience,table_name,key FROM _coven_authored_changes WHERE stop>?1 AND stop<=?2 ORDER BY write_id,audience",
        params![from.to_be_bytes().as_slice(), through.to_be_bytes().as_slice()],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                coven_database_base::write_encoding::audience(r, 1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Vec<u8>>(3)?,
            ))
        },
    )?;
    let mut parts = BTreeMap::<(Vec<u8>, Audience), Vec<(String, Vec<u8>)>>::new();
    for (write, audience, table, key) in candidates {
        parts.entry((write, audience)).or_default().push((table, key));
    }
    for ((write, audience), records) in parts {
        forget_in_part(db, call, schema, &write, &audience, records, through)?;
    }
    let newest = crate::history::forget_entries::passed(db, from, through, newest)?;
    db.execute(
        "INSERT INTO _coven_forgotten(singleton,through,newest) VALUES(1,?1,?2)
         ON CONFLICT(singleton) DO UPDATE SET through=excluded.through,newest=excluded.newest",
        params![through.to_be_bytes().as_slice(), newest],
    )?;
    crate::history::forget_entries::forget(db, through, newest)
}

/// Forget the `candidates` of one part that may go once every write still to
/// be judged has read `through`. A listed creation of a row in a table with
/// owners proves who made the row in this device's snapshots (format D7.5),
/// so it stays; a part received whole opens its leaves by their place among
/// all its records, so its records go together, with its leaf hashes, or stay.
pub fn forget_in_part(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    write: &[u8],
    audience: &Audience,
    candidates: Vec<(String, Vec<u8>)>,
    through: u64,
) -> Result<(), DbError> {
    let id = decoded(merge_fields::decode_write_id(write))?;
    let header =
        coven_database_base::transaction_constants::authored_part(db, call, write, audience)?
            .ok_or(DbError::DamagedDatabase)?;
    let version = merge_fields::decode_write_header(&header)?.schema_version;
    let protected = |table: &str, key: &[u8]| -> Result<bool, DbError> {
        let Some(table) = coven_database_base::source_names::table(
            db,
            version,
            table,
            coven_database_base::transaction_constants::schema_version(db, call)?,
        )?
        else {
            return Ok(false);
        };
        if !crate::store::ownership::owner_table(schema, &table) {
            return Ok(false);
        }
        let row = RowId { table, key: key.to_vec(), audience: audience.clone() };
        Ok(crate::store::ownership::creation(db, &row)?
            .is_some_and(|creation| creation.write == id))
    };
    let leaves = crate::history::authorship::holds_leaves(db, id, audience)?;
    let records = if leaves {
        let mut records = Vec::new();
        for (table, key, stop) in db.query(
            "SELECT table_name,key,stop FROM _coven_authored_changes WHERE write_id=?1 AND audience=?2",
            params![write, audience],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, Option<Vec<u8>>>(2)?.map(counter).transpose()?,
                ))
            },
        )? {
            if stop.is_none_or(|stop| stop > through) || protected(&table, &key)? {
                return Ok(());
            }
            records.push((table, key));
        }
        records
    } else {
        let mut records = Vec::new();
        for (table, key) in candidates {
            if !protected(&table, &key)? {
                records.push((table, key));
            }
        }
        records
    };
    for (table, key) in records {
        db.execute(
            "DELETE FROM _coven_authored_changes WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4",
            params![write, audience, table, key],
        )?;
    }
    let emptied = db.execute(
        "DELETE FROM _coven_authored_parts WHERE write_id=?1 AND audience=?2
         AND NOT EXISTS(SELECT 1 FROM _coven_authored_changes c WHERE c.write_id=?1 AND c.audience=?2)",
        params![write, audience],
    )?;
    if emptied > 0 {
        call.forget_authored_part(write, audience);
        crate::history::authorship::forget_part(db, id, audience)?;
    }
    Ok(())
}

/// The slot through which this device has looked at every stopped record
/// and every applied-write entry, zero before it looked at any, and the
/// latest stamped entry at or below it.
pub fn forgotten_through(db: &StoreSql) -> Result<(u64, Option<i64>), DbError> {
    let forgotten = db
        .query("SELECT through,newest FROM _coven_forgotten WHERE singleton=1", [], |r| {
            Ok((counter(r.get(0)?)?, r.get::<_, Option<i64>>(1)?))
        })?
        .pop();
    Ok(forgotten.unwrap_or((0, None)))
}

/// Fill the forgetting tables for the plan audit, inside its transaction
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_forgotten VALUES(1,counter(1),1);
         INSERT INTO _coven_unnamed_writes SELECT i FROM fixture;",
    )
    .unwrap();
}

/// The full scans the forgetting statements' plans may contain, each with
/// its reason, as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (_, _, "_coven_forgotten") => Some("the table holds at most one row"),
        (
            "forget_entries.rs",
            "SELECT write_id FROM _coven_unnamed_writes" | "DELETE FROM _coven_unnamed_writes",
            "_coven_unnamed_writes",
        ) => Some(
            "each applied slot looks once at every write something stopped naming since the last",
        ),
        ("forget_entries.rs", template, "_coven_published_writes")
            if template.contains("FROM _coven_published_writes WHERE true") =>
        {
            Some("letting the whole counted state go looks again at every write it named")
        }
        _ => None,
    }
}
