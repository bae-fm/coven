//! Snapshot requests and schema raises, the floor's capture and upload,
//! retention of slots, snapshots and files, and what gone devices left in
//! storage.

mod retention_facet;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use retention_facet::test_support;

#[cfg(any(test, feature = "test-utils"))]
pub use retention_facet::sequence_retention::is_live_body;
pub use retention_facet::Retention;
