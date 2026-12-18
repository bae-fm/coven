//! The operation journal of one installation and the steps of each kind of
//! operation: changes, admissions with their copies, key preparation, snapshot
//! capture and upload, and owed copies.

mod admin_journal;
mod creation;
mod operations_facet;
mod sequence_copies;
mod sequence_own_membership;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use operations_facet::test_support;

pub use creation::creation_operation;
#[cfg(any(test, feature = "test-utils"))]
pub use operations_facet::sequence_operations::change_operation;
pub use operations_facet::Operations;
pub use sequence_own_membership::{registration_journaled, removal_journaled};

// BEGIN CROSS-PART
pub use admin_journal::{
    changes, journal_change, journal_circle, journal_member_keys_replacement, registered,
};
pub use operations_facet::key_preparation::KeyPreparation;
pub use operations_facet::sequence_operations::{
    OperationProgress, OperationStep, Request, SequenceOperation,
};
pub use operations_facet::snapshot_capture::SnapshotRequest;
pub use sequence_copies::ApprovedAdmission;
// END CROSS-PART
