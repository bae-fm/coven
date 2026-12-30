//! A local write: the app's SQL recorded one row operation at a time, then
//! coven's capture, merge and queueing in the same transaction (§4, §9.6).

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::DbError;
use coven_foundation::id_source::{CircleId, DeviceId};
use coven_merge::Slot;
use sqlive::Operation;
use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;

/// Run `run` as one local write, and commit its rows, record and merge
/// metadata.
pub fn local_write<F, R, E>(
    sql: &mut StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    device: DeviceId,
    now: SystemTime,
    files: &crate::local::file_write::WriteFiles<'_>,
    app: F,
) -> Result<R, E>
where
    E: coven_database_base::WriteFailure,
    F: FnOnce(&crate::local::file_write::FileWrite<'_>) -> Result<R, E>,
{
    sql.with_profile(|db| {
        db.write_with(
            |database, operations| hosted(|| app_phase(database, call, operations, files, app)),
            |database, operations, applied| {
                hosted(|| {
                    host_phase(database, call, operations, applied, schema, device, now, files)
                })
            },
        )
        .map_err(Hosted::into_inner)
    })
}

/// A streamed transaction on `sql`, as `stream_transaction` runs one, in
/// which `run` applies what may register this device or end a wait, and says
/// whether it applied it. When it did and `registering`'s write is due, the
/// write follows in the same transaction, as a local write made right after
/// `run` (§13.2): both commit, or neither. Otherwise `stream_registering`
/// runs `run` as `stream_transaction` does. Either way the app's
/// before-commit function runs last (§9.4).
pub fn stream_registering<T>(
    sql: &mut StoreSql,
    call: &StoreCall<'_>,
    files: &crate::local::file_write::WriteFiles<'_>,
    registering: Option<crate::local::joining_write::Registering<'_>>,
    run: impl FnOnce(&StoreSql) -> Result<(T, bool), DbError>,
) -> Result<T, DbError> {
    let Some(registering) = registering else {
        return sql.stream_transaction(|db| {
            let (result, _) = run(db)?;
            crate::local::file_write::FileWrite::new(db, call, files).app_before_commit()?;
            Ok(result)
        });
    };
    // The joining write's host phase runs the function when the write
    // follows; otherwise the stream is the transaction's last step.
    let run = |db: &StoreSql| {
        let (result, applied) = run(db)?;
        let due = applied && crate::local::joining_write::due(db, &registering)?;
        if !due {
            crate::local::file_write::FileWrite::new(db, call, files).app_before_commit()?;
        }
        Ok((result, due))
    };
    registering.make(|schema, device, now, files, app| {
        sql.stream_then_write(
            run,
            |database, operations| app_phase(database, call, operations, files, app),
            |database, operations, applied| {
                host_phase(database, call, operations, applied, schema, device, now, files)
            },
        )
    })
}

/// Each deleted circle with the slot its deletion landed in.
pub type DeletedCircles = BTreeMap<CircleId, Slot>;

/// A local write's app phase: coven runs the app's SQL and records each of
/// its row operations (§9.6). Returns the app's result and the circles
/// deleted before it.
pub fn app_phase<F, R, E>(
    database: &StoreSql,
    call: &StoreCall<'_>,
    operations: &dyn Fn() -> Vec<Operation>,
    files: &crate::local::file_write::WriteFiles<'_>,
    sql: F,
) -> Result<(R, DeletedCircles), E>
where
    E: coven_database_base::WriteFailure,
    F: FnOnce(&crate::local::file_write::FileWrite<'_>) -> Result<R, E>,
{
    // A write runs no migration and no DDL.
    let _constants = coven_database_base::transaction_constants::keep_constants(database, call);
    let files = &crate::local::file_write::FileWrite::new(database, call, files);
    let deleted_circles =
        coven_database_domains::store::store_state_tables::deleted_circles(database)?;
    let _scope = database.write_scope();
    let result = sql(files)?;
    // SQLite ending the transaction says more than the
    // statement that ended it.
    database.require_transaction().map_err(DbError::from)?;
    files.check_parts()?;
    files.finish_app(operations)?;
    Ok((result, deleted_circles))
}

/// A local write's host phase: coven's capture, merge, record, materializing
/// and queueing of the app phase's operations.
pub fn host_phase<R, E: coven_database_base::WriteFailure>(
    database: &StoreSql,
    call: &StoreCall<'_>,
    events: &[Operation],
    (result, deleted_circles): (R, DeletedCircles),
    schema: &coven_database_base::write_schema::WriteSchema,
    device: DeviceId,
    now: SystemTime,
    files: &crate::local::file_write::WriteFiles<'_>,
) -> Result<R, E> {
    let _constants = coven_database_base::transaction_constants::keep_constants(database, call);
    let files = &crate::local::file_write::FileWrite::new(database, call, files);
    let captured = coven_database_base::write_capture::capture(schema, events)?;
    let before = coven_database_base::write_rows::AppView::before(database, schema, &captured)?;
    let after = coven_database_base::write_rows::AppView::after(database, schema)
        .with_rows_read(files.take_rows_read());
    let store =
        coven_database_domains::merge::merge_store::MergeStore::new(database, call, &before);
    // Capturing and building the record write no app row, so coven reads a
    // parent that many rows name only once.
    let parents = (before.remembering_parents(), after.remembering_parents());
    let mut steps = coven_database_domains::apply::execution_capture::capture(
        database, schema, &store, &before, &after, events,
    )?;
    let changed = before.changes(&after, captured.keys().cloned())?;
    // The write's own moves already named their shown rows' new
    // files; only a taken-out row's insert names one (§17.2).
    let mut changes = crate::local::write_record::changes(
        database,
        call,
        schema,
        &before,
        &after,
        &store,
        &changed,
        &files.taken_out_copies(),
    )?;
    drop(parents);
    // The write's dismissals follow the app's changes (§8.4).
    let acknowledgements = coven_database_domains::apply::dismissal::merge(
        database,
        call,
        schema,
        &store,
        device,
        &files.take_dismissals(),
        &mut changes,
        &mut steps,
    )?;
    let record = files.delete_unreferenced(&store, changes, steps, |changes, steps| {
        coven_database_domains::apply::dismissal::recorded(
            crate::local::write_record::record(
                database, call, device, now, changes, steps, &store,
            )?,
            &acknowledgements,
            || crate::local::write_record::changed(database, call, device, now, BTreeMap::new()),
        )
    })?;
    if record.is_some()
        && coven_database_domains::store::store_state_tables::awaiting_registration(
            database, device,
        )?
    {
        return Err(DbError::NotRegistered.into());
    }
    // Read the paths that the record's updates move off before the write
    // applies.
    let replaced = match &record {
        Some(record) => coven_database_domains::merge::file_protection::replaced(&store, record)?,
        None => BTreeSet::new(),
    };
    let applied = coven_database_domains::apply::write_apply::WriteApply::local(
        database,
        call,
        schema,
        &store,
        &before,
        &after,
        &deleted_circles,
    )
    .apply_merged(record.as_ref(), BTreeSet::new())
    .map_err(|error| match error {
        // This device authored the record; rejecting it means our own
        // authoring or removal machinery broke its invariants.
        DbError::InvalidWrite { write, error } => {
            panic!("locally authored write {write:?} violates merge invariant: {error}")
        }
        error => error,
    })?;
    // A record this write takes off this device's bytes can come back
    // until no reset can undo the write (§17.11).
    call.set_reset_change(record.as_ref().map(|record| {
        coven_database_base::store_call::ResetChange::Write(record.header.position.number)
    }));
    files.retain_rows(applied.affected, &applied.merged, applied.dismissed)?;
    if let Some(record) = &record {
        // The write completing a bound upload frees the write it
        // holds, which a self-replacement waits to send (§17.4).
        let completes_bound = files.completes_bound();
        if !completes_bound {
            coven_database_domains::sending::operation::check_write_pause(database)?;
        }
        crate::local::queue_write::queue(
            database,
            call,
            schema,
            record,
            completes_bound,
            replaced,
        )?;
    }
    files.queue_uploads(now, record.map(|record| record.header.position.number))?;
    files.before_commit()?;
    files.app_before_commit()?;
    Ok(result)
}

#[cfg(test)]
#[path = "local_write_tests.rs"]
mod tests;
