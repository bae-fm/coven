//! A device's stop at its own removal, or its member's, that a reload found
//! in history past the slots this device applied (§14.1, §16.5).

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::{DbError, StoreState};

/// Install `state`, what this device keeps at the removal, over its own rows,
/// and end what its app journaled, in one transaction. The reload installs
/// none of the snapshots or slots it read: the device keeps its copy, and
/// its applied slot stays the last one it applied. The rows of each circle
/// `state` deletes are taken out, as at any slot that deletes a circle.
pub fn stop(
    db: &mut StoreSql,
    call: &StoreCall<'_>,
    before: &StoreSql,
    before_call: &StoreCall<'_>,
    schema: &WriteSchema,
    state: &StoreState,
    files: &crate::local::file_write::WriteFiles<'_>,
) -> Result<(), DbError> {
    crate::local::local_write::stream_registering(db, call, files, None, |db| {
        let files = &crate::local::file_write::FileWrite::new(db, call, files);
        // The stop runs no migration and no DDL.
        let _constants = coven_database_base::transaction_constants::keep_constants(db, call);
        coven_database_domains::staging::staged_rows::begin(db)?;
        // The state changes how every queued write applies: every kept row
        // is put back and the whole queue folds again, as at an admin slot.
        let waiting = coven_database_base::reload_gate::reloading_audiences(db)?;
        let mut touched =
            coven_database_domains::history::published::restore(db, call, schema, &waiting)?;
        let old = coven_database_domains::store::store_state_tables::deleted_circles(db)?;
        coven_database_domains::store::store_state_tables::replace(db, state)?;
        touched.extend(crate::slots::sequence_apply::newly_deleted_rows(db, &old, state)?);
        crate::slots::queued_writes::overlay(
            db,
            call,
            before,
            before_call,
            schema,
            &mut touched,
            crate::slots::queued_writes::Refold::Whole,
            crate::slots::download_stage::Judging::Changed,
        )?;
        let deleted = coven_database_domains::store::store_state_tables::deleted_circles(db)?;
        crate::slots::download_stage::materialize(
            db,
            call,
            before,
            before_call,
            schema,
            &deleted,
            touched,
            files,
        )?;
        files.before_commit()?;
        coven_database_domains::sending::operation::end_on_stop(db)?;
        Ok(((), false))
    })
}
