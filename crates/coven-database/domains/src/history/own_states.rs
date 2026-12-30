//! Which audiences this device holds in its own state, and what each
//! migration of one had read of the device's queue (coven.md §18.5).
//!
//! From this device's breaking migration until it loads a shared state of an
//! audience, the audience's rows are ones no slot gave: a change that stops
//! in them has no stop slot, and a queued write the migration read counts as
//! the migration read it.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::DbError;
use coven_format::write::{WriteDisposition, WriteHeader};
use coven_merge::{Audience, WriteId};
use sqlive::rusqlite::params;

/// What a migration had read of this device's queue.
#[derive(Clone, Copy, Debug)]
pub struct QueueRead {
    /// The last write it read.
    pub through: u64,
    /// The breaking version that the audience's rows had then.
    pub version: u32,
}

/// How an audience's own state holds one of this device's writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Captured {
    /// The state is made of this migration write's changes.
    Migration,
    /// A migration read the write in rows of this breaking version.
    Read(u32),
}

/// Put `audience` in this device's own state, or extend the own state it is in.
/// This device's migration writes from `marker` on belong to the state. `read`
/// is what the migration had read of the queue, absent for a rebuild, which
/// reads none of it (§18.3).
pub fn migrated(
    db: &StoreSql,
    audience: &Audience,
    marker: WriteId,
    read: Option<QueueRead>,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_own_states(audience,marker) VALUES(?1,?2) ON CONFLICT(audience) DO NOTHING",
        params![audience, marker.number.to_be_bytes().as_slice()],
    )?;
    if let Some(QueueRead { through, version }) = read {
        db.execute(
            "INSERT INTO _coven_own_reads(audience,through,version) VALUES(?1,?2,?3)",
            params![audience, through.to_be_bytes().as_slice(), version],
        )?;
    }
    Ok(())
}

/// Whether `audience` is in this device's own state.
pub fn holds(db: &StoreSql, audience: &Audience) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_own_states WHERE audience=?1)",
        [audience],
        |r| r.get(0),
    )?)
}

/// How `audience`'s own state holds the write `header` heads, if the state is
/// this device's own and the write one of those that made it.
pub fn captured(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    header: &WriteHeader,
) -> Result<Option<Captured>, DbError> {
    let WriteId { device, number } = header.position;
    if call.local_device() != Some(device) {
        return Ok(None);
    }
    let number = number.to_be_bytes();
    if header.disposition == WriteDisposition::Migration {
        let made: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_own_states WHERE audience=?1 AND marker<=?2)",
            params![audience, number.as_slice()],
            |r| r.get(0),
        )?;
        return Ok(made.then_some(Captured::Migration));
    }
    Ok(db
        .query(
            "SELECT version FROM _coven_own_reads WHERE audience=?1 AND through>=?2 ORDER BY through LIMIT 1",
            params![audience, number.as_slice()],
            |r| r.get(0).map(Captured::Read),
        )?
        .pop())
}

/// A load gave `audience` a shared state in place of whatever state this
/// device had of it.
pub fn end(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_own_reads WHERE audience=?1", [audience])?;
    db.execute("DELETE FROM _coven_own_states WHERE audience=?1", [audience])?;
    Ok(())
}

/// Fill the own states' tables, and those of the migration writes, for the
/// plan audit, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_own_states SELECT 'audience_' || i,n FROM fixture;
         INSERT INTO _coven_own_reads SELECT 'audience_' || i,n,2 FROM fixture;
         INSERT INTO _coven_migration_writes SELECT device,n,n,2 FROM fixture;",
    )
    .unwrap();
}
