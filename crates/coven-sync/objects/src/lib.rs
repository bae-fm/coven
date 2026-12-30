//! The objects the sequence's history is made of: slots, snapshots, floors
//! and the history that admits them.

pub mod chunk_reader;
pub mod floor_object;
pub mod history;
pub mod history_rebuild;
pub mod own_removal;
mod shared_reads;
pub mod slot_object;
pub mod snapshot_authorship;
pub mod snapshot_object;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_support;
