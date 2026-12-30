//! The slot at which a change ends, and forgetting the entries of past
//! changes that no write still to be judged can name (§16.7).
//!
//! A change is current while it supplies its row's generation or sets one of
//! its present cells. A change that ended never becomes current again, so a
//! genuine write names it only if it read less than the slot where it ended;
//! once every device that can still write has written past that slot, and this
//! device's queued writes read past it, its entry goes.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, slot_counter};
use coven_database_base::DbError;
use coven_format::snapshot_rows::Stop;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, RowState, Slot, WriteId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// The devices that can still write: every device not gone for good (§14.1),
/// this one among them, each with the slot whose entry added it, when known.
/// The entries of past changes wait for each of them (§16.7), and stored
/// files for each of them [`besides`](Self::besides) this one (§17.10).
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

/// The end that [`stop_bytes`] made `stop` of.
pub fn decode_stop(stop: Vec<u8>) -> sqlive::rusqlite::Result<Stop> {
    Ok(if stop.is_empty() { Stop::Pending } else { Stop::At(slot_counter(stop)?) })
}

/// `stop` as an entry keeps it.
pub fn stop_bytes(stop: Stop) -> Vec<u8> {
    match stop {
        Stop::At(slot) => slot.get().to_be_bytes().to_vec(),
        Stop::Pending => Vec::new(),
    }
}

/// When a change that a write landing in `slot` replaces in `audience` ends.
/// In this device's own state the end has no slot. In a slot
/// below a raise whose snapshot this device loaded and didn't include it, the
/// change ended for every device at the raise, whose state the write had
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

/// Forget every past change no write still to be judged here can name: those
/// that ended at or below the slot through which every device
/// that can still write has read the shared state of their audience, and this
/// device's queued writes have (§16.7, §18.5). The queue counts apart from
/// this device, which keeps and shows it once it is gone for good and in
/// `writers` no more. Nobody else writes in a deleted circle, so its entries
/// wait for the queue alone. Then forget the applied-write entries no check
/// reads any more (`forget_entries`). Run in the transaction that applies a
/// slot, after its writes are judged; it deletes only what nothing can name,
/// so no state is wrong before it runs.
pub fn forget(db: &StoreSql, call: &StoreCall<'_>, writers: &Writers) -> Result<(), DbError> {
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
    // Looking past the slot this device has applied would mark slots looked
    // through before they come.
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
        crate::history::past_changes::forget(db, &audience, through)?;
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
        "INSERT INTO _coven_forgotten_entries VALUES(1,counter(1),1);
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
