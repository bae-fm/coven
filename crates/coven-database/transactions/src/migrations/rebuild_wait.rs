//! An audience awaiting its rebuild: it is below this device's breaking
//! version, and the device never held its rows at the audience's version
//! (§18.3). Its parts pass unread and writes into it are refused until the
//! rebuild commits. The wait runs under a migration write, the marker, once the
//! device is registered.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, PendingValue, StoreState};
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;
use std::collections::BTreeSet;
use std::time::SystemTime;

/// End the wait of each circle in `waiting` that `state` no longer lets this device
/// read, or deleted: there is nothing to rebuild or load.
pub fn release(
    db: &StoreSql,
    call: &StoreCall<'_>,
    state: &StoreState,
    waiting: BTreeSet<Audience>,
) -> Result<(), DbError> {
    let circles: BTreeSet<_> = waiting
        .into_iter()
        .filter_map(|audience| match audience {
            Audience::Circle(circle) => Some(circle),
            Audience::Store => None,
        })
        .collect();
    if circles.is_empty() {
        return Ok(());
    }
    let member = member(db, device(call)?)?;
    for circle in circles {
        let audience = Audience::Circle(circle);
        if !state.reads_circle(circle, &member) || state.deleted(&audience) {
            coven_database_base::reload_gate::clear_reload(db, &audience)?;
        }
    }
    Ok(())
}

/// Start the waits that a commit leaves, once its state is applied (§18.3).
///
/// A registered device waits for the audiences `below`, which the commit made
/// readable below its breaking version, under one migration write, an empty
/// marker read through the slot just applied. The audiences that waited for the
/// registration, which the commit applied, run under the same one. Queuing it
/// moves every waiting raise capture's prefix to it (§18.4).
///
/// A device that isn't registered queues none: each audience its member reads
/// below its breaking version waits with no marker.
pub fn begin<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
    below: &[Audience],
) -> Result<(), DbError> {
    let device = device(call)?;
    if coven_database_domains::store::store_state_tables::device_member(db, device)?.is_none() {
        return unregistered::<P>(db, call, device);
    }
    let mut waits: BTreeSet<Audience> = below.iter().cloned().collect();
    waits.extend(
        coven_database_base::reload_gate::rebuilding(db)?
            .into_iter()
            .filter(|(_, marker)| marker.is_none())
            .map(|(audience, _)| audience),
    );
    if waits.is_empty() {
        return Ok(());
    }
    let marker = queue_marker(db, call, schema, now)?;
    for audience in waits {
        start::<P>(db, call, &audience, Some(marker.header.position))?;
    }
    Ok(())
}

/// Let each audience that the member of this installation, whose device
/// `device` isn't registered, reads below its breaking version wait with no
/// marker (§18.3).
pub fn unregistered<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    device: DeviceId,
) -> Result<(), DbError> {
    let breaking = coven_database_base::write_schema::breaking_version(db)?;
    let state = coven_database_domains::store::store_state_tables::read(db)?;
    if breaking == 0 || state.store.is_none() {
        return Ok(());
    }
    let member = member(db, device)?;
    let waiting = coven_database_base::reload_gate::rebuilding(db)?;
    for audience in state.readable_audiences(&member) {
        if state.rebuilt_by(&audience, breaking) && !waiting.contains_key(&audience) {
            start::<P>(db, call, &audience, None)?;
        }
    }
    Ok(())
}

/// Gate `audience` for its rebuild under `marker`.
fn start<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    audience: &Audience,
    marker: Option<coven_merge::WriteId>,
) -> Result<(), DbError> {
    coven_database_base::reload_gate::require_rebuild::<P>(db, call, audience, marker)?;
    // A holder's capture of the audience, made before the slot that replaces
    // it, is superseded: the rebuild installs its own.
    crate::migrations::raise_capture::supersede(db, audience)
}

/// The member that the installation of `device` is for.
fn member(
    db: &StoreSql,
    device: DeviceId,
) -> Result<coven_foundation::id_source::MemberId, DbError> {
    coven_database_domains::store::store_state_tables::installation_member(db, device)?
        .ok_or(DbError::Invariant { what: "an installation with applied slots records its member" })
}

fn device(call: &StoreCall<'_>) -> Result<DeviceId, DbError> {
    call.local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })
}

/// Run every waiting rebuild under a new marker, read through the slot applied
/// now, for rebuilds whose history at their marker's slot is gone (§18.3).
/// The old marker counts as an empty write.
pub fn restart(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
) -> Result<(), DbError> {
    let marker = queue_marker(db, call, schema, now)?;
    coven_database_base::reload_gate::follow(db, marker.header.position)
}

/// The write that marks a rebuild in the queue.
pub fn queue_marker(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
) -> Result<coven_format::write::WriteRecord, DbError> {
    let marker = crate::local::write_record::rebuild_marker(db, call, device(call)?, now)?;
    coven_database_domains::merge::write_commit::retain_original(db, &marker.header, None)?;
    crate::local::queue_write::queue(db, call, schema, &marker, Default::default())?;
    crate::migrations::raise_capture::follow(db, marker.header.position)?;
    Ok(marker)
}

#[cfg(test)]
#[path = "rebuild_wait_tests.rs"]
mod tests;
