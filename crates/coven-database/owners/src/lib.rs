//! coven-database owners

mod cache_progress;
mod database;
mod live_results;
#[cfg(feature = "test-utils")]
pub mod measurements;
mod read;
mod sql_write;
/// Fixtures and hooks the tests of the whole store use.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
#[cfg(test)]
#[path = "lib_tests.rs"]
pub(crate) mod tests;
mod write;
pub use cache_progress::PinProgress;
pub use database::file_database::{
    CacheReservation, CopyReservation, FileDatabase, LocalEvidence, PreparedDeviceOnly,
};
pub use database::file_retention::FileCandidate;
#[cfg(any(test, feature = "test-utils"))]
pub use database::input_database::StagedDamage;
pub use database::input_database::{
    FileEvidence, InputBudget, RetainedBytes, RetainedInput, RetainedRange, SnapshotStaging,
    StagedDigest, UnprovenFiles,
};
pub use database::local_bytes::{CacheBytes, LocalBytes, NamespaceBytes};
pub use database::{
    closed_sync_facts, discarded_operations, discarded_store_name, read_device_id_in_use,
    read_store_name, DatabaseBuilder, ExportStopped, Mode, ReadOnly, RebuildDatabase, RebuildError,
    StoreDatabase, Writer,
};
pub use live_results::{next_result, LiveResult};
pub use read::{PendingRead, SqlReadContext};
pub use sql_write::SqlWrite;
pub use write::{BulkSqlContext, SqlContext};
