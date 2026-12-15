//! The shared store sequence and its durable operations.

mod creation;
mod credential_custody;
mod operation_steps;
mod restore_codes;
mod saved_code;
mod sequence_sync;
mod sign_in;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;

pub use creation::{decide_creation, Creation, NewCircle};
pub use credential_custody::{commit_credentials, CredentialKeychains, CredentialRollback};
pub use operation_steps::OperationSteps;
pub use restore_codes::{
    location_code, read_connection, read_location, RestoreCodes, StorageCommit, StorageRollback,
};
pub use saved_code::{
    follow_name, read_saved_code, replacement_code, SavedName, UnreadableSavedCode,
};
pub use sequence_sync::sequence_invites::expiry::InviteExpiry;
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_sync::sequence_invites::{
    invite_operation, RecordedInvite, RecordedInviteStage, RecordedJoiner,
};
pub use sequence_sync::sequence_invites::{Invite, NewInvite};
pub use sequence_sync::sequence_join::{ApprovalWaits, JoinOutcome, JoinPoll};
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_sync::sequence_operations::change_operation;
pub use sequence_sync::sequence_pairings::{pairing_status, pairings_opened};
pub use sequence_sync::sync_loop::SyncLoop;
pub use sequence_sync::{
    registration_journaled, removal_journaled, Invites, Keys, Operations, Retention, Sequence,
    SequenceSync,
};
pub use sign_in::{DeviceCredentials, SessionSignIn};
