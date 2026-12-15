//! The operation journal of one installation and the steps of each kind of
//! operation: changes, admissions with their copies, key preparation, snapshot
//! capture and upload, and owed copies.

mod access_key_wait;
mod admin_journal;
mod creation;
mod key_preparation;
mod operations_facet;
mod pass_steps;
mod sequence_copies;
mod sequence_operations;
mod sequence_own_membership;
mod snapshot_capture;
mod snapshot_metadata;
mod snapshot_upload;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;

pub use creation::decide_creation;
#[cfg(any(test, feature = "test-utils"))]
pub use creation::creation_operation;
pub use operations_facet::Operations;
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_operations::change_operation;
pub use sequence_own_membership::{registration_journaled, removal_journaled};

// BEGIN CROSS-PART
pub use admin_journal::{
    changes, journal_change, journal_circle, journal_member_keys_replacement, registered,
};
pub use key_preparation::KeyPreparation;
pub use sequence_copies::ApprovedAdmission;
pub use sequence_operations::{OperationProgress, OperationStep, Request, SequenceOperation};
pub use snapshot_capture::SnapshotRequest;
// END CROSS-PART
