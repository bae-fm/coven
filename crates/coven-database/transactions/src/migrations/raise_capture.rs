//! The original queue prefix captured for an unpublished breaking raise.
//!
//! A capture fixes eligibility through its marker. Snapshot bytes are made from
//! the counted base only after that prefix has acquired slots; later local
//! originals remain outside it.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{audience, counter};
use coven_database_base::write_schema::breaking_version;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::own_states;
use coven_format::admin::SnapshotFileId;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, WriteId};
use sqlive::rusqlite::params;

/// A breaking raise's fixed original prefix and current counted coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaiseCapture {
    /// Audience raised by this capture.
    pub audience: Audience,
    /// Schema version to announce.
    pub version: u32,
    /// Last captured original, including the migration marker.
    pub through: WriteId,
    /// Applied slot when this capture was prepared.
    pub covers: u64,
}

/// Capture the rows the migration write `marker` changes at `version`, of
/// each audience this device reads: each is in its own state, those with no
/// write yet among them (§18.5).
pub fn capture(
    db: &StoreSql,
    _schema: &WriteSchema,
    marker: WriteId,
    version: u32,
) -> Result<bool, DbError> {
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    db.execute("DELETE FROM _coven_raise_captures", [])?;
    let Some(member) = state
        .store
        .as_ref()
        .and_then(|_| state.devices.get(&marker.device))
        .map(|device| device.member)
    else {
        return Ok(false);
    };
    // An audience awaiting its rebuild that this device never held at any
    // version is captured when the rebuild installs. One in this device's own
    // state keeps its capture through the wait, so that no write behind the
    // marker goes out before the raise (§18.5).
    let rebuilding = coven_database_base::reload_gate::rebuilding(db)?;
    for selected in state.readable_audiences(&member) {
        if rebuilding.contains_key(&selected) {
            if !own_states::holds(db, &selected)? {
                continue;
            }
        } else {
            own_states::migrated(db, &selected, marker, None)?;
        }
        db.execute("INSERT INTO _coven_raise_captures(audience,version,through,covers) VALUES(?1,?2,?3,?4)",params![&selected,version,marker.number.to_be_bytes(),coven_database_base::sequence::applied(db)?.to_be_bytes()])?;
    }
    Ok(true)
}

/// The creator's raise, as the store it created comes into being. A breaking
/// migration that ran before the store existed captured nothing, as there
/// was no shared version to raise; the store's history records the version
/// its creating app runs only once this device raises it, through the marker
/// that migration queued (§18.3).
pub fn capture_created(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
) -> Result<(), DbError> {
    if breaking_version(db)? == 0 || !provisional(db)?.is_empty() {
        return Ok(());
    }
    let device = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    let queued = db.query(
        "SELECT number FROM _coven_uploads WHERE device=?1 ORDER BY number DESC",
        [device],
        |r| counter(r.get::<_, Vec<u8>>(0)?),
    )?;
    for number in queued {
        let marker = WriteId { device, number };
        let header = coven_database_domains::sending::upload::queued(db, marker)?
            .ok_or(DbError::Invariant { what: "a queued write has its header" })?
            .header;
        if header.disposition == coven_format::write::WriteDisposition::Migration {
            capture(
                db,
                schema,
                marker,
                coven_database_base::transaction_constants::schema_version(db, call)?,
            )?;
            return Ok(());
        }
    }
    Ok(())
}

/// Raise a circle this device's member just made, when its base
/// (`StoreCircle::base`) is below this installation's newest breaking
/// migration: it was prepared before that migration and applies after it,
/// before the store's raise to that version, so the migration's capture didn't
/// include it. The circle has no rows yet, so this device holds
/// its state at its own version, and its later writes wait for the raise as
/// a migration's do. A device that starts reading a circle with history holds
/// none of it at the circle's version, and waits for a device that held it
/// (§15.5, §18.3).
pub fn capture_made(
    db: &StoreSql,
    call: &StoreCall<'_>,
    circle: coven_foundation::id_source::CircleId,
    state: &coven_database_base::StoreState,
    operation: Option<&crate::migrations::migration::MigrationOperation>,
) -> Result<(), DbError> {
    let audience = Audience::Circle(circle);
    let device = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    let made = state
        .devices
        .get(&device)
        .is_some_and(|local| local.active() && state.reads_circle(circle, &local.member));
    if !made || state.reached(&audience) >= breaking_version(db)? {
        return Ok(());
    }
    // Every capture holds the same prefix; with none, the prefix is every
    // write this device has made so far.
    let through = match captured_through(db)? {
        Some(through) => through,
        None => coven_database_base::write_metadata::newest_number(db, device)?.unwrap_or(0),
    };
    own_states::made(db, &audience, through + 1, breaking_version(db)?)?;
    capture_circle(db, call, &audience, WriteId { device, number: through }, operation)
}

/// Capture `audience`, in this device's own state, through the device's write
/// `through` at the device's version, and open the journal through which
/// passes publish the capture if the migration's has finished.
fn capture_circle(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    through: WriteId,
    operation: Option<&crate::migrations::migration::MigrationOperation>,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_raise_captures(audience,version,through,covers) VALUES(?1,?2,?3,?4)",
        params![
            audience,
            coven_database_base::transaction_constants::schema_version(db, call)?,
            through.number.to_be_bytes(),
            coven_database_base::sequence::applied(db)?.to_be_bytes()
        ],
    )?;
    // The migration's journal may have finished with its own raises; passes
    // publish captures while one is open.
    if let Some(operation) = operation {
        if coven_database_domains::sending::operation::of_kind(
            db,
            coven_database_base::operation_kind::SCHEMA_RAISE,
        )?
        .is_empty()
        {
            journal(
                db,
                operation,
                coven_database_base::transaction_constants::schema_version(db, call)?,
            )?;
        }
    }
    Ok(())
}

/// The capture of an audience this device rebuilt, installed in the commit that
/// loads it: the audience is in the device's own state, made by its markers from
/// `marker` on, and the device's writes after its newest marker wait for the
/// raise (§18.3, §18.4). `made` is what the own state before the rebuild said of a
/// circle that this device made.
pub fn capture_rebuilt(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    marker: WriteId,
    made: Option<u32>,
    operation: Option<&crate::migrations::migration::MigrationOperation>,
) -> Result<(), DbError> {
    match made {
        Some(made) => own_states::made(db, audience, marker.number, made)?,
        None => own_states::migrated(db, audience, marker, None)?,
    }
    let newest =
        coven_database_domains::history::shared_reads::markers(db, marker.device, marker.number)?
            .last()
            .map(|(number, _, _)| *number)
            .ok_or(DbError::Invariant { what: "a rebuild's marker is a migration write" })?;
    supersede(db, audience)?;
    capture_circle(db, call, audience, WriteId { device: marker.device, number: newest }, operation)
}

/// Journal the operation through which passes publish this installation's
/// raise captures at `version`, at its first step.
pub fn journal(
    db: &StoreSql,
    operation: &crate::migrations::migration::MigrationOperation,
    version: u32,
) -> Result<(), DbError> {
    let new = operation(version)?;
    let id = coven_database_domains::sending::operation::insert(db, &new)?;
    coven_database_domains::sending::operation::advance(
        db,
        &coven_database_domains::OperationUpdate { id, previous: 0, last_step: 1, data: new.data },
    )
}

/// Require schema version `version` of every audience this device writes.
pub fn raise_to(
    db: &StoreSql,
    _tables: &[coven_database_base::SyncedTable],
    device: DeviceId,
    version: u32,
) -> Result<bool, DbError> {
    if captures(db, device)?.is_empty() {
        return Ok(false);
    }
    // A capture is made through one of this device's writes, which stays.
    let newest = coven_database_base::write_metadata::newest_number(db, device)?
        .ok_or(DbError::Invariant { what: "a raise capture's device has a write" })?;
    db.execute(
        "UPDATE _coven_raise_captures SET version=?1,through=?2,covers=?3",
        params![
            version,
            newest.to_be_bytes(),
            coven_database_base::sequence::applied(db)?.to_be_bytes()
        ],
    )?;
    Ok(true)
}

/// A marker queued behind the writes a waiting raise captured: the raise's
/// prefix now runs through it, so no raise goes out ahead of it (§18.4).
pub fn follow(db: &StoreSql, marker: WriteId) -> Result<(), DbError> {
    for capture in captures(db, marker.device)? {
        db.execute(
            "UPDATE _coven_raise_captures SET through=?1 WHERE audience=?2 AND version=?3",
            params![marker.number.to_be_bytes(), capture.audience, capture.version],
        )?;
    }
    Ok(())
}

/// Whether a raise of `audience` waits: the audience for its rebuild, or a circle
/// for the store's shared state, since a migration may have filled the circle's rows
/// from what the store still judges (§18.3).
pub fn waits(db: &StoreSql, audience: &Audience) -> Result<bool, DbError> {
    use coven_database_base::reload_gate::reloading;
    let store = Audience::Store;
    Ok(reloading(db, audience)?
        || (*audience != store
            && (reloading(db, &store)?
                || coven_database_domains::history::own_states::holds(db, &store)?)))
}

/// The snapshot to take of `selected` for a raise to `version`. None while the
/// raise waits, and when a later migration replaced the capture.
pub fn prepare(
    db: &StoreSql,
    _schema: &WriteSchema,
    device: DeviceId,
    selected: &Audience,
    version: u32,
) -> Result<Option<RaiseCapture>, DbError> {
    if waits(db, selected)? {
        return Ok(None);
    }
    db.execute(
        "UPDATE _coven_raise_captures SET covers=?1 WHERE audience=?2 AND version=?3",
        params![coven_database_base::sequence::applied(db)?.to_be_bytes(), selected, version],
    )?;
    Ok(captures(db, device)?
        .into_iter()
        .find(|capture| capture.audience == *selected && capture.version == version))
}

/// The newest slot a raise capture covers.
pub fn captured_through(db: &StoreSql) -> Result<Option<u64>, DbError> {
    Ok(db.query_row("SELECT max(through) FROM _coven_raise_captures", [], |r| {
        r.get::<_, Option<Vec<u8>>>(0)?.map(counter).transpose()
    })?)
}

/// Each raise capture whose snapshot is not yet loaded.
pub fn provisional(db: &StoreSql) -> Result<Vec<(Audience, u32, u64)>, DbError> {
    Ok(db.query(
        "SELECT audience,version,covers FROM _coven_raise_captures ORDER BY audience",
        [],
        |r| Ok((audience(r, 0)?, r.get(1)?, counter(r.get(2)?)?)),
    )?)
}

/// The raise captures of `device`, the store's first: its raise goes before the
/// circles' (§18.3).
pub fn captures(db: &StoreSql, device: DeviceId) -> Result<Vec<RaiseCapture>, DbError> {
    let mut captures = db.query(
        "SELECT audience,version,through,covers FROM _coven_raise_captures ORDER BY audience",
        [],
        |r| {
            Ok(RaiseCapture {
                audience: audience(r, 0)?,
                version: r.get(1)?,
                through: WriteId { device, number: counter(r.get(2)?)? },
                covers: counter(r.get(3)?)?,
            })
        },
    )?;
    captures.sort_by(|a, b| a.audience.cmp(&b.audience));
    Ok(captures)
}

/// Refuse the raise snapshot of `id`'s audience at `version` unless its
/// capture still covers the applied slot and the capture's last write's claim
/// settled.
pub fn check(db: &StoreSql, id: &SnapshotFileId, version: u32) -> Result<(), DbError> {
    let capture = captures(db, id.device)?
        .into_iter()
        .find(|capture| capture.audience == id.audience && capture.version == version)
        .ok_or(DbError::DamagedDatabase)?;
    if coven_database_domains::sending::upload::unconfirmed(db, capture.through)?.is_some() {
        return Err(DbError::ClaimUnsettled);
    }
    if capture.covers != coven_database_base::sequence::applied(db)? {
        return Err(DbError::CaptureChanged);
    }
    Ok(())
}

/// Read received writes from schema version `minimum` on, the version a
/// breaking migration requires (§18.5).
pub fn require(db: &StoreSql, minimum: u32) -> Result<(), DbError> {
    db.execute("UPDATE _coven_snapshot_schema SET minimum=?1 WHERE singleton=1", [minimum])?;
    Ok(())
}

/// A snapshot of `audience` loaded at schema `version` covers every capture
/// of it at that version or before.
pub fn loaded(db: &StoreSql, audience: &Audience, version: u32) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_raise_captures WHERE audience=?1 AND version<=?2",
        params![audience, version],
    )?;
    Ok(())
}

/// Every capture of `audience`: a rebuild of it replaces them.
pub fn supersede(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_raise_captures WHERE audience=?1", [audience])?;
    Ok(())
}

/// Delete the capture of `audience` at `version`.
pub fn discard(db: &StoreSql, audience: &Audience, version: u32) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_raise_captures WHERE audience=?1 AND version=?2",
        params![audience, version],
    )?;
    Ok(())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_raise_captures SELECT 'audience_' || i,2,n,n FROM fixture;",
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
            "raise_capture.rs",
            "SELECT audience,version,through,covers FROM _coven_raise_captures ORDER BY audience",
            "_coven_raise_captures",
        ) => Some("one capture per readable audience; scheduling lists them all"),
        (
            "raise_capture.rs",
            "UPDATE _coven_raise_captures SET version=?1,through=?2,covers=?3",
            "_coven_raise_captures",
        ) => Some("the new migration prefix replaces every audience capture"),
        ("raise_capture.rs", "SELECT max(through) FROM _coven_raise_captures", "database") => {
            Some("the eligible queue prefix includes every captured audience")
        }
        (
            "raise_capture.rs",
            "SELECT audience,version,covers FROM _coven_raise_captures ORDER BY audience",
            "_coven_raise_captures",
        ) => Some("judgement reads every audience's unpublished raise"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "raise_capture_tests.rs"]
mod tests;
