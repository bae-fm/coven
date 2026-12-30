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
use coven_format::write_sources::ChangeId;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, RowId, WriteId};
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

/// Put `circle`, which this device made, in this device's own state. The circle
/// had no rows at breaking version `made`, which its app had when the circle's
/// entry applied. The device's writes from `next` on can be migration writes of
/// it.
pub fn made(db: &StoreSql, circle: &Audience, next: u64, made: u32) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_own_states(audience,marker,made) VALUES(?1,?2,?3)",
        params![circle, next.to_be_bytes().as_slice(), made],
    )?;
    Ok(())
}

/// An own state's first possible migration write, and, for a circle that this
/// device made, the breaking version its app had then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnState {
    /// The number of the first of this device's writes that can be a migration
    /// write of the state.
    pub marker: u64,
    /// The breaking version at which the circle had no rows.
    pub made: Option<u32>,
}

/// `audience`'s own state, if it is in one.
pub fn state(db: &StoreSql, audience: &Audience) -> Result<Option<OwnState>, DbError> {
    Ok(db
        .query("SELECT marker,made FROM _coven_own_states WHERE audience=?1", [audience], |r| {
            Ok(OwnState {
                marker: coven_database_base::write_encoding::counter(r.get(0)?)?,
                made: r.get(1)?,
            })
        })?
        .pop())
}

/// Before a breaking migration of this device runs: keep the verdict of each
/// change in its queue as the migration sees it. A change captured before has
/// the verdict it has now, except in an audience that waits for its rebuild,
/// where the app still reads the rows from before the verdict turned.
pub fn see_queue(db: &StoreSql, call: &StoreCall<'_>, device: DeviceId) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_captured_changes SET saw=refused
         WHERE NOT EXISTS(SELECT 1 FROM _coven_data_reloads r WHERE r.audience=_coven_captured_changes.audience)",
        [],
    )?;
    for write in crate::sending::upload::unsent(db, device)? {
        let written = coven_database_base::write_metadata::stored_write(db, write)?
            .ok_or(DbError::DamagedDatabase)?
            .schema_version;
        for row in crate::sending::upload::changed(db, write)? {
            let change = ChangeId { write, row };
            let refused = !crate::history::past_changes::standing::accepted(db, call, &change)?;
            db.execute(
                "INSERT INTO _coven_captured_changes(number,table_name,key,audience,saw,refused,schema_version)
                 VALUES(?1,?2,?3,?4,?5,?5,?6) ON CONFLICT DO NOTHING",
                params![
                    write.number.to_be_bytes().as_slice(),
                    change.row.table,
                    change.row.key,
                    &change.row.audience,
                    refused,
                    written
                ],
            )?;
        }
    }
    Ok(())
}

/// This device's write `number` had its change of `row` judged.
pub fn judged(db: &StoreSql, number: u64, row: &RowId, accepted: bool) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_captured_changes SET refused=?5 WHERE number=?1 AND table_name=?2 AND key=?3 AND audience=?4",
        params![
            number.to_be_bytes().as_slice(),
            row.table,
            row.key,
            &row.audience,
            !accepted
        ],
    )?;
    Ok(())
}

/// This device's write `number` landed after its cut-off: each of its changes is
/// refused.
pub fn judged_refused(db: &StoreSql, number: u64) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_captured_changes SET refused=1 WHERE number=?1",
        [number.to_be_bytes().as_slice()],
    )?;
    Ok(())
}

/// A load gave `audience` other rows: each captured change there that has
/// landed counts as those rows say. A change of a table that a migration
/// stopped after it was made has no verdict (§18.3).
pub fn judge_landed(
    db: &StoreSql,
    call: &StoreCall<'_>,
    device: DeviceId,
    audience: &Audience,
) -> Result<(), DbError> {
    let current = coven_database_base::transaction_constants::schema_version(db, call)?;
    for (change, written) in captured_changes(db, device, audience, false)? {
        if coven_database_base::write_metadata::landed(db, change.write)?
            && !coven_database_base::source_names::changed_before_stop(
                db,
                written,
                &change.row.table,
                current,
            )?
        {
            let accepted = crate::history::past_changes::standing::accepted(db, call, &change)?;
            judged(db, change.write.number, &change.row, accepted)?;
        }
    }
    Ok(())
}

/// The changes of `audience` that a migration captured, or those of them that are
/// refused now with `refused`, each with its write's schema version.
fn captured_changes(
    db: &StoreSql,
    device: DeviceId,
    audience: &Audience,
    refused: bool,
) -> Result<Vec<(ChangeId, u32)>, DbError> {
    Ok(db.query(
        "SELECT number,table_name,key,audience,schema_version FROM _coven_captured_changes WHERE audience=?1 AND refused>=?2 ORDER BY number",
        params![audience, refused],
        |r| {
            let change = ChangeId {
                write: WriteId {
                    device,
                    number: coven_database_base::write_encoding::counter(r.get(0)?)?,
                },
                row: RowId {
                    table: r.get(1)?,
                    key: r.get(2)?,
                    audience: coven_database_base::write_encoding::audience(r, 3)?,
                },
            };
            Ok((change, r.get(4)?))
        },
    )?)
}

/// The captured changes of the store that are refused now: a circle's rebuild
/// leaves them out of the store's rows (§18.3).
pub fn refused_in_store(db: &StoreSql, device: DeviceId) -> Result<Vec<ChangeId>, DbError> {
    let changes = captured_changes(db, device, &Audience::Store, true)?;
    Ok(changes.into_iter().map(|(change, _)| change).collect())
}

/// Whether a migration captured a change of the store, whose verdict is final
/// once the store is in its shared state (§18.3).
pub fn captured_in_store(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_captured_changes WHERE audience=?1)",
        [&Audience::Store],
        |r| r.get(0),
    )?)
}

/// The audiences in this device's own state, and not waiting for a reload,
/// whose migrations saw a change otherwise than it counts now: one of their
/// own, or one of the store, whose rows a migration may have read (§18.5).
pub fn turned(db: &StoreSql) -> Result<Vec<Audience>, DbError> {
    Ok(db.query(
        "SELECT o.audience FROM _coven_own_states o
         WHERE NOT EXISTS(SELECT 1 FROM _coven_data_reloads r WHERE r.audience=o.audience)
           AND EXISTS(SELECT 1 FROM _coven_captured_changes c
             WHERE c.audience IN (o.audience,?1) AND c.saw<>c.refused
               AND EXISTS(SELECT 1 FROM _coven_own_reads m WHERE m.audience=o.audience AND m.through>=c.number))
         ORDER BY o.audience",
        [&Audience::Store],
        |r| coven_database_base::write_encoding::audience(r, 0),
    )?)
}

/// Whether this device's migration write `number` can be one that made an own
/// state it has: a state holds those from its marker on.
pub fn made_by(db: &StoreSql, number: u64) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_own_states WHERE marker<=?1)",
        [number.to_be_bytes().as_slice()],
        |r| r.get(0),
    )?)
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

/// Delete the captured changes at the end of a transaction that leaves no audience
/// in this device's own state (§18.5). A load that installs a rebuilt audience ends
/// its own state and puts it back, so the end of the transaction decides.
pub fn forget_captured(db: &StoreSql) -> Result<(), DbError> {
    let left: bool =
        db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_own_states)", [], |r| r.get(0))?;
    if !left {
        db.execute("DELETE FROM _coven_captured_changes", [])?;
    }
    Ok(())
}

/// Fill the own states' tables, and those of the migration writes, for the
/// plan audit, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_own_states SELECT 'audience_' || i,n,NULL FROM fixture;
         INSERT INTO _coven_captured_changes SELECT n,tab,key,audience,0,0,1 FROM fixture;
         INSERT INTO _coven_own_reads SELECT 'audience_' || i,n,2 FROM fixture;
         INSERT INTO _coven_migration_writes SELECT device,n,n,2 FROM fixture;",
    )
    .unwrap();
}

/// The full scans these statements' plans may contain, each with its reason,
/// as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        ("own_states.rs", _, "_coven_own_states" | "o")
        | ("forget_entries.rs", _, "_coven_own_states") => {
            Some("the table has one row for each audience in this device's own state")
        }
        ("forget_entries.rs", _, "_coven_data_reloads") => {
            Some("the table has one row for each audience that waits for its rows")
        }
        ("own_states.rs", _, "_coven_captured_changes") if template.contains("SET saw=refused") => {
            Some("a migration sees each change that the ones before it captured")
        }
        _ => None,
    }
}
