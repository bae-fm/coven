//! coven-database transactions

pub mod local;
pub mod migrations;
pub mod slots;
pub mod snapshots;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;
pub use local::file_write::{DeviceOnlyCopy, Journal, MoveFile};
pub use local::joining_write::{Joining, JoiningWrite};
pub use local::staged_files::StagedFiles;
pub use migrations::migration::{
    newest_breaking_version, Migration, MigrationContext, MigrationOutcome,
};
pub use migrations::raise_capture::RaiseCapture;
pub use migrations::rebuild_wait::{RebuildPlan, RebuildStep};
pub use slots::download_stream::{DownloadedPartStream, DownloadedWriteStream, WriteAuthorship};
pub use slots::sequence_apply::{AdminEffect, IncomingSlot, SlotContent};
pub use slots::write_boundary::BoundaryCoverage;
pub use snapshots::snapshot_reload::{
    RoleChange, SnapshotInput, SnapshotReload, SnapshotSource, Unloaded,
};
pub use snapshots::snapshot_write::{SnapshotWriteError, Written};
