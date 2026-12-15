//! Snapshot requests and schema raises, the floor's capture and upload,
//! retention of slots, snapshots and files, and what gone devices left in
//! storage.

mod pass_steps;
mod retention_facet;
mod sequence_files;
mod sequence_gone_storage;
mod sequence_raises;
mod sequence_retention;
mod sequence_snapshots;
mod snapshot_file_scan;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;

pub use retention_facet::Retention;
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_retention::is_live_body;

// BEGIN CROSS-PART
// END CROSS-PART
