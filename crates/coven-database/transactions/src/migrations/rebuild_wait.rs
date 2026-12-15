//! A circle awaiting its rebuild: it became readable below this device's
//! breaking version, so the device never held its rows at the circle's version
//! (§18.3). Its parts pass unread and writes into it are refused until the
//! rebuild commits.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, PendingValue, StoreState};
use coven_merge::Audience;
use std::time::SystemTime;

/// End the wait of every circle `state` no longer lets this device read, or
/// deleted: there is nothing to rebuild.
pub fn release(db: &StoreSql, call: &StoreCall<'_>, state: &StoreState) -> Result<(), DbError> {
    let device = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    let member = state.devices.get(&device).map(|device| device.member);
    for audience in coven_database_base::reload_gate::rebuilding(db)?.into_keys() {
        let readable = match &audience {
            Audience::Circle(circle) => {
                member.is_some_and(|member| state.reads_circle(*circle, &member))
                    && !state.deleted(&audience)
            }
            Audience::Store => true,
        };
        if !readable {
            coven_database_base::reload_gate::clear_reload(db, &audience)?;
        }
    }
    Ok(())
}

/// Start the wait of `circles` in the commit that applies the slot making
/// them readable: queue the migration write their rebuild runs under, an
/// empty marker read through the slot just applied, and gate each circle with
/// a record naming it. Queuing it moves every waiting raise capture's prefix
/// to it (§18.4).
pub fn begin<P: PendingValue>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    now: SystemTime,
    circles: &[Audience],
) -> Result<(), DbError> {
    let marker = queue_marker(db, call, schema, now)?;
    for circle in circles {
        coven_database_base::reload_gate::require_rebuild::<P>(
            db,
            call,
            circle,
            marker.header.position,
        )?;
        // A holder's capture of the audience, made before the slot that
        // replaces it, is superseded: the rebuild installs its own.
        crate::migrations::raise_capture::supersede(db, circle)?;
    }
    Ok(())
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
    let device = call
        .local_device()
        .ok_or(DbError::Invariant { what: "a writer connection observes this device" })?;
    let marker = crate::local::write_record::rebuild_marker(db, call, device, now)?;
    coven_database_domains::merge::write_commit::retain_original(db, &marker.header, None)?;
    crate::local::queue_write::queue(db, call, schema, &marker, Default::default())?;
    crate::migrations::raise_capture::follow(db, marker.header.position)?;
    Ok(marker)
}

#[cfg(test)]
#[path = "rebuild_wait_tests.rs"]
mod tests;
