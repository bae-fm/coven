//! The shared store sequence, durable operations, snapshots and file transfers.

mod account_change;
mod chunk_reader;
mod circle_effects;
mod creation;
pub use creation::{decide_creation, Creation, NewCircle};
mod effects;
mod error;
mod failure_log;
mod floor_object;
mod history;
mod history_rebuild;
mod identity;
mod joiner;
mod joining_identity;
mod last_pass;
mod object_input;
mod operation_outcome;
mod operation_steps;
pub use operation_steps::OperationSteps;
mod operation_types;
mod pairing_ask;
pub use pairing_ask::{PairingAsk, PairingCheck};
mod pairing_types;
mod pending;
mod pending_encoding;
mod recorded_upload;
mod refusal;
mod request_at;
mod restore_codes;
mod saved_code;
mod sealed_stream;
mod sequence_sync;
mod setup_journal;
pub use setup_journal::SetupJournal;
mod detection_record;
pub use detection_record::DetectionRecord;
mod dropbox_folder_journal;
pub use dropbox_folder_journal::{DropboxFolderJournal, DropboxFolderStep};
mod sign_in;
mod slot_object;
mod snapshot_authorship;
mod snapshot_object;
mod stream_input;
mod write_object;
mod write_seal;
pub use sequence_sync::sync_loop::SyncLoop;
mod codes;
mod connection_retry;
pub use connection_retry::{connection_failure, ConnectionRetry};
mod credential_custody;
mod files;
mod network_follow;
pub use network_follow::NetworkFollow;
mod parks;
pub use parks::Parks;
mod retry_waits;
mod sequence_state;
mod sync_often;
mod sync_status;
mod upload_phase;
pub use files::{
    ConnectionComing, DeviceOnlyError, DeviceOnlyStep, DrainOutcome, FileRangeStream,
    FileReadError, FileStatus, FileStream, Files, FilesMode, PinProgress, QueuedUpload,
    ReadProgress, TransferLimits, UploadPhase, UploadProgress, UploadQueue, UploadSettings,
    UploadWait,
};
pub use retry_waits::{
    NetworkOwner, PassRequests, RetryAnswer, RetryEffect, RetryOutcome, RetryWaits,
};
pub use sync_often::{HeldIntervals, SyncOften, SyncOftenGuard};

pub use codes::{
    decode_code_info, decode_invite_info, decode_pairing_info, decode_restore_info,
    read_invite_code, read_pairing_code, read_restore_code, restore_sign_in, CodeError, CodeInfo,
    CodeKind, CodeMetadata, InviteInfo, PairingInfo,
};
pub use coven_database::WriteCutoff;
pub use coven_database::{
    ChangeOutcome, DeviceStop, EntryTarget, FreshChangeOutcome, InviteOutcome, ListedOutcome,
    OperationRejection, Removal, StorageSetupOutcome, UndoCause,
};
pub use coven_format::codes::InviteAdmits;
pub use credential_custody::{commit_credentials, CredentialKeychains, CredentialRollback};
pub use error::{CutOffRefusal, DamagedObject, SyncError, SyncFailure};
pub use identity::DeviceIdEvidence;
pub use joiner::Joiner;
#[cfg(any(test, feature = "test-utils"))]
pub use joining_identity::{admitting, test_joining_circle};
pub use joining_identity::{
    ended_for, record_ending, sealed_join_request, CircleTerms, JoiningIdentity,
};
pub use last_pass::{LastPass, PassFailure, StatusFailure};
pub use operation_types::*;
pub use pairing_types::{AddDevice, AddDeviceEnd, AddDeviceId, AddDeviceRequest, AddDeviceStatus};
pub use pending::{
    FileMissingReason, FileSourceFailure, KeyHolder, LocalFailure, NamedDevice, PendingReason,
    PendingRecord, PendingSubject, Prerequisite, ProviderAccessAction, ReplacingDevice,
    RequiredUpdate, Retry,
};
pub use refusal::Refusal;
pub use restore_codes::{location_code, read_connection, read_location, RestoreCodes};
pub use saved_code::{
    follow_name, read_saved_code, replacement_code, SavedName, UnreadableSavedCode,
};
pub use sequence_state::{ProviderCheckPermit, SequenceState, SequenceStatus};
pub use sequence_sync::sequence_invites::expiry::InviteExpiry;
pub use sequence_sync::sequence_invites::NewInvite;
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_sync::sequence_invites::{
    invite_operation, RecordedInvite, RecordedInviteStage, RecordedJoiner,
};
pub use sequence_sync::sequence_join::{ApprovalWaits, JoinOutcome, JoinPoll};
#[cfg(any(test, feature = "test-utils"))]
pub use sequence_sync::sequence_operations::change_operation;
pub use sequence_sync::sequence_pairings::{pairing_status, pairings_opened};
pub use sequence_sync::{registration_journaled, removal_journaled, SequenceSync};
pub use sign_in::{DeviceCredentials, SessionSignIn};
#[cfg(any(test, feature = "test-utils"))]
pub use sync_status::record_connected_outside_store;
pub use sync_status::{
    record_location, record_read_only_location, sync_status, ResetReason, SyncActivity, SyncCause,
    SyncState, SyncStatus, SyncWait,
};
pub use upload_phase::sync_functions;

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;

/// This build of coven, which the store opens with and every pending record
/// names (§19.1). Drawn at random each time this crate compiles. Every refusal
/// is made here, from checks in this crate and in the crates it depends on, so
/// a change to any of that code, or to a dependency, compiles this crate again
/// and draws another. A version number would not do: development never moves
/// it, so a refusal a since-fixed bug made would never be rechecked.
// crates/coven-sync/build.rs fails the build when CONST_RANDOM_SEED fixes this draw.
pub const BUILD: coven_database::BuildId =
    coven_database::BuildId(const_random::const_random!(u128));

/// Compensation retained until setup has committed its keys and applied origin.
pub type StorageRollback = Box<dyn FnOnce() -> Result<(), SyncError> + Send>;
/// Credential and settings commit performed after remote setup has succeeded.
pub type StorageCommit = Box<dyn FnOnce() -> Result<StorageRollback, SyncError> + Send>;
