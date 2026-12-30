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
use coven_database_base::write_encoding::{counter, decoded, encoded, slot_counter};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::merge_fields;
use coven_format::snapshot_rows::Stop;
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

/// The stop a record keeps in `column`: none while its change is current.
pub fn read_stop(
    r: &sqlive::rusqlite::Row<'_>,
    column: usize,
) -> sqlive::rusqlite::Result<Option<Stop>> {
    let Some(stop) = r.get::<_, Option<Vec<u8>>>(column)? else {
        return Ok(None);
    };
    Ok(Some(if stop.is_empty() { Stop::Pending } else { Stop::At(slot_counter(stop)?) }))
}

/// `stop` as a record keeps it.
pub fn stop_bytes(stop: Stop) -> Vec<u8> {
    match stop {
        Stop::At(slot) => slot.get().to_be_bytes().to_vec(),
        Stop::Pending => Vec::new(),
    }
}

/// When a change that a write landing in `slot` replaces in `audience` stops
/// being current. In this device's own state the stop has no slot. In a slot
/// below a raise whose snapshot this device loaded and didn't include it, the
/// change stopped for every device at the raise, whose state the write had
/// not changed before (§18.5).
pub fn landing(db: &StoreSql, audience: &Audience, slot: Slot) -> Result<Stop, DbError> {
    if crate::history::own_states::holds(db, audience)? {
        return Ok(Stop::Pending);
    }
    let raise: Option<Vec<u8>> = db.query_row(
        "SELECT max(slot) FROM _coven_boundaries WHERE slot>?1 AND kind='schema' AND audience=?2 AND included<?1",
        params![slot.get().to_be_bytes().as_slice(), audience],
        |r| r.get(0),
    )?;
    Ok(Stop::At(raise.map(slot_counter).transpose()?.unwrap_or(slot)))
}

/// `write`, landing, moved `before` to `after`: every other write current
/// before and not after stopped being current at `stop`, and its kept record
/// says so.
pub fn stopped(
    db: &StoreSql,
    call: &StoreCall<'_>,
    write: WriteId,
    before: &RowState<coven_format::value::Value>,
    after: &RowState<coven_format::value::Value>,
    at: Stop,
) -> Result<(), DbError> {
    let after = current(after);
    for writer in current(before) {
        if writer != write && !after.contains(&writer) {
            stop(db, call, writer, before.row(), at)?;
        }
    }
    Ok(())
}

/// Record that a migration ended `writer`'s change at `row`, named as version
/// `named_at` named it: the stop has no slot until a raise lands (§18.5).
pub fn stop_in_own_state(
    db: &StoreSql,
    call: &StoreCall<'_>,
    writer: WriteId,
    row: &RowId,
    named_at: u32,
) -> Result<(), DbError> {
    let id = coven_format::merge_fields::encode_write_id(&writer)?;
    let Some(header) =
        coven_database_base::transaction_constants::authored_part(db, call, &id, &row.audience)?
    else {
        // As in `stop`, a migration write whose changes no history has.
        tracing::debug!(?writer, ?row, "a migration ended a change with no record held");
        return Ok(());
    };
    let version = coven_format::merge_fields::decode_write_header(&header)?.schema_version;
    let table = coven_database_base::source_names::table(db, named_at, &row.table, version)?
        .ok_or(DbError::DamagedDatabase)?;
    stopped_at(db, writer, &row.audience, &table, &row.key, Stop::Pending)
}

/// Record that `writer`'s change at `row`, named as the row is now, stopped
/// being current at `at`.
pub fn stop(
    db: &StoreSql,
    call: &StoreCall<'_>,
    writer: WriteId,
    row: &RowId,
    at: Stop,
) -> Result<(), DbError> {
    let Some((_, table)) = crate::history::write_sources::kept_part(db, call, writer, row)? else {
        // A migration write another raise replaced, or one a loaded
        // snapshot covers without its part: no history holds its changes,
        // so there is no record to mark (§9.5).
        tracing::debug!(?writer, ?row, "a write stopped being current with no record held");
        return Ok(());
    };
    stopped_at(db, writer, &row.audience, &table, &row.key, at)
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
/// them, stopped being current at `at`, unless it had already stopped.
pub fn stopped_at(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    table: &str,
    key: &[u8],
    at: Stop,
) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_authored_changes SET stop=?5 WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4 AND stop IS NULL",
        params![
            encoded(merge_fields::encode_write_id(&write))?,
            audience,
            table,
            key,
            stop_bytes(at)
        ],
    )?;
    Ok(())
}

/// `write` landed in `slot` and was consumed in `audiences` without being
/// staged, as a write the cut-off refuses, or one this device queued in a
/// circle deleted before it landed: none of its changes there ever became
/// current, so each stops as it lands.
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
            params![id, audience, stop_bytes(landing(db, audience, slot)?)],
        )?;
    }
    Ok(())
}

/// Forget every kept record no write still to be judged here can name: those
/// that stopped being current at or below the slot through which every device
/// that can still write has read the shared state of their audience, and this
/// device's queued writes have (§16.7, §18.5). The queue counts apart from
/// this device, which keeps and shows it once it is gone for good and in
/// `writers` no more. Nobody else writes in a deleted circle, so its records
/// wait for the queue alone. Then forget the applied-write entries no check
/// reads any more (`forget_entries`). Run in the transaction that applies a
/// slot, after its writes are judged; it deletes only what nothing can name,
/// so no state is wrong before it runs.
pub fn forget(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    writers: &Writers,
) -> Result<(), DbError> {
    let mut landed = BTreeMap::new();
    for device in writers.devices() {
        if let Some(last) = coven_database_base::write_metadata::last_landed(db, device)? {
            landed.insert(device, last);
        }
    }
    let own = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    let queued = coven_database_base::write_metadata::first_queued(db, own)?;
    // No record stopped after the slot this device has applied, so looking
    // past it would mark slots forgotten through before they come.
    let applied = coven_database_base::sequence::applied(db)?;
    let shared = crate::history::shared_reads::SharedReads::read(db)?;
    let deleted = crate::store::store_state_tables::deleted_circles(db)?;
    let circles = db.query("SELECT circle FROM _coven_circles", [], |r| {
        crate::store::store_state_tables::circle(r, 0)
    })?;
    let circles: BTreeSet<_> = circles.into_iter().chain(deleted.keys().copied()).collect();
    for audience in
        std::iter::once(Audience::Store).chain(circles.into_iter().map(Audience::Circle))
    {
        let read = |(write, read)| shared.through(&audience, write, read);
        let waiting = queued.map_or(applied, read).min(applied);
        let through = match &audience {
            Audience::Circle(circle) if deleted.contains_key(circle) => waiting,
            _ => writers
                .through(&landed.iter().map(|(device, last)| (*device, read(*last))).collect())
                .min(waiting),
        };
        forget_in_audience(db, call, schema, &audience, through)?;
    }
    // An entry is read by the write's own claim of what it had read, not by
    // what it had read of one audience's shared state.
    let through = writers
        .through(&landed.iter().map(|(device, (_, read))| (*device, *read)).collect())
        .min(queued.map_or(applied, |(_, read)| read))
        .min(applied);
    let (from, newest) = entries_forgotten_through(db)?;
    if through <= from {
        return crate::history::forget_entries::forget(db, through, newest);
    }
    let newest = crate::history::forget_entries::passed(db, from, through, newest)?;
    db.execute(
        "INSERT INTO _coven_forgotten_entries(singleton,through,newest) VALUES(1,?1,?2)
         ON CONFLICT(singleton) DO UPDATE SET through=excluded.through,newest=excluded.newest",
        params![through.to_be_bytes().as_slice(), newest],
    )?;
    crate::history::forget_entries::forget(db, through, newest)
}

/// Forget the records of `audience` that every write still to be judged has
/// read past, having read its shared state through `through`.
fn forget_in_audience(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    through: u64,
) -> Result<(), DbError> {
    let from = db
        .query("SELECT through FROM _coven_forgotten WHERE audience=?1", [audience], |r| {
            counter(r.get(0)?)
        })?
        .pop()
        .unwrap_or(0);
    if through <= from {
        return Ok(());
    }
    // A stop with no slot sorts below every slot, so it is in no range.
    let candidates = db.query(
        "SELECT write_id,table_name,key FROM _coven_authored_changes WHERE audience=?1 AND stop>?2 AND stop<=?3 ORDER BY write_id",
        params![audience, from.to_be_bytes().as_slice(), through.to_be_bytes().as_slice()],
        |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?)),
    )?;
    let mut parts = BTreeMap::<Vec<u8>, Vec<(String, Vec<u8>)>>::new();
    for (write, table, key) in candidates {
        parts.entry(write).or_default().push((table, key));
    }
    for (write, records) in parts {
        forget_in_part(db, call, schema, &write, audience, records, through)?;
    }
    db.execute(
        "INSERT INTO _coven_forgotten(audience,through) VALUES(?1,?2)
         ON CONFLICT(audience) DO UPDATE SET through=excluded.through",
        params![audience, through.to_be_bytes().as_slice()],
    )?;
    Ok(())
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
                    read_stop(r, 2)?,
                ))
            },
        )? {
            let passed = matches!(stop, Some(Stop::At(stop)) if stop.get() <= through);
            if !passed || protected(&table, &key)? {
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

/// The slot through which this device has looked at every applied-write entry,
/// zero before it looked at any, and the latest stamped entry at or below it.
pub fn entries_forgotten_through(db: &StoreSql) -> Result<(u64, Option<i64>), DbError> {
    let forgotten = db
        .query("SELECT through,newest FROM _coven_forgotten_entries WHERE singleton=1", [], |r| {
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
        "INSERT INTO _coven_forgotten SELECT 'audience_' || i,n FROM fixture;
         INSERT INTO _coven_forgotten_entries VALUES(1,counter(1),1);
         INSERT INTO _coven_unnamed_writes SELECT i FROM fixture;",
    )
    .unwrap();
}

/// The full scans the forgetting statements' plans may contain, each with
/// its reason, as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        (_, _, "_coven_forgotten_entries") => Some("the table holds at most one row"),
        ("forget_records.rs", "SELECT circle FROM _coven_circles", "_coven_circles") => {
            Some("each applied slot looks at the records of every circle")
        }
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
