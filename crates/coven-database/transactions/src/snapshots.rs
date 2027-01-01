//! The snapshots group of coven-database's transactions part.

pub mod file_candidates;
pub mod snapshot_conflicts;
pub mod snapshot_files;
pub(crate) mod snapshot_fills;
pub mod snapshot_install;
pub mod snapshot_judging;
pub mod snapshot_load;
pub mod snapshot_materialize;
pub mod snapshot_preparation;
pub mod snapshot_reload;
pub mod snapshot_write;
pub mod snapshot_writes;
