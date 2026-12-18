//! The sequence of one installation: the owner the app's code keeps, which
//! opens and reconnects the history and its facets, runs the pass in its order,
//! and runs the sync loop.

mod sequence_sync;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use sequence_sync::test_support;

pub use sequence_sync::sync_loop::SyncLoop;
pub use sequence_sync::SequenceSync;
