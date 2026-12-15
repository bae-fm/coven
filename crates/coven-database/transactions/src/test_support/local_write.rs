//! A local write of a test's store, with no owner around it.

use crate::local::file_write::{FileWrite, WriteFiles};
use coven_database_base::WriteFailure;
use coven_database_domains::test_support::AppStore;
use coven_foundation::id_source::SequentialIds;
use std::time::UNIX_EPOCH;

/// Run `app` as one local write of `store`, as the store's `write` runs it:
/// the app's SQL recorded one row operation at a time, then coven's capture,
/// merge and queueing in the same transaction. The device is the store's,
/// and the clock reads the epoch.
pub fn local_write<R, E>(
    store: &AppStore,
    app: impl FnOnce(&FileWrite<'_>) -> Result<R, E>,
) -> Result<R, E>
where
    E: WriteFailure,
{
    let ids = SequentialIds::new();
    let files = WriteFiles::new(
        &store.schema,
        store.device,
        &ids,
        &store.reservations,
        &store.facts,
        &store.before_commit,
    );
    store.on_writer(|writer, call| {
        crate::local::local_write::local_write(
            writer,
            call,
            &store.schema,
            store.device,
            UNIX_EPOCH,
            &files,
            app,
        )
    })
}
