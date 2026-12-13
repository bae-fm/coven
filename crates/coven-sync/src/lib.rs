//! The shared store sequence, durable operations, snapshots and file transfers.

#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync_base::{admitting, record_connected_outside_store, test_joining_circle};
pub use coven_sync_base::{
    connection_failure, decode_code_info, decode_invite_info, decode_pairing_info,
    decode_restore_info, ended_for, read_invite_code, read_pairing_code, read_restore_code,
    record_ending, record_location, record_read_only_location, restore_sign_in,
    sealed_join_request, sync_functions, sync_status, AddDevice, AddDeviceEnd, AddDeviceId,
    AddDeviceRequest, AddDeviceStatus, ChangeOutcome, Circle, CircleMemberInfo, CircleTerms,
    CodeError, CodeInfo, CodeKind, CodeMetadata, ConnectionRetry, CutOffRefusal, DamagedObject,
    DetectionRecord, DeviceIdEvidence, DeviceInfo, DeviceState, DeviceStop, DropboxFolderJournal,
    DropboxFolderStep, EntryTarget, FileMissingReason, FileSourceFailure, FreshChangeOutcome,
    HeldIntervals, InviteAccess, InviteAdmits, InviteInfo, InviteLifetime, InviteOutcome,
    InviteStage, JoinRequest, Joiner, JoiningIdentity, KeyHolder, LastPass, ListedOutcome,
    LocalFailure, MemberInfo, NamedDevice, NetworkFollow, NetworkOwner, OperationError,
    OperationId, OperationKind, OperationRejection, PairingAsk, PairingCheck, PairingInfo, Parks,
    PassFailure, PassRequests, PendingReason, PendingRecord, PendingSubject, Prerequisite,
    ProviderAccessAction, ProviderCheckPermit, Refusal, Removal, ReplacingDevice, RequiredUpdate,
    ResetReason, Retry, RetryAnswer, RetryEffect, RetryOutcome, RetryWaits, SequenceState,
    SequenceStatus, SetupJournal, StatusFailure, StorageSetupOutcome, SyncActivity, SyncCause,
    SyncError, SyncFailure, SyncOften, SyncOftenGuard, SyncState, SyncStatus, SyncWait, UndoCause,
    UploadPhase, UploadWait, WriteCutoff,
};
pub use coven_sync_files::{
    ConnectionComing, DeviceOnlyError, DeviceOnlyStep, DrainOutcome, FileRangeStream,
    FileReadError, FileStatus, FileStream, Files, FilesMode, PinProgress, QueuedUpload,
    ReadProgress, TransferLimits, UploadProgress, UploadQueue, UploadSettings,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync_sequence::{
    change_operation, invite_operation, RecordedInvite, RecordedInviteStage, RecordedJoiner,
};
pub use coven_sync_sequence::{
    commit_credentials, decide_creation, follow_name, location_code, pairing_status,
    pairings_opened, read_connection, read_location, read_saved_code, registration_journaled,
    removal_journaled, replacement_code, ApprovalWaits, Creation, CredentialKeychains,
    CredentialRollback, DeviceCredentials, Invite, InviteExpiry, JoinOutcome, JoinPoll, NewCircle,
    NewInvite, OperationSteps, RestoreCodes, SavedName, SequenceSync, SessionSignIn, StorageCommit,
    StorageRollback, SyncLoop, UnreadableSavedCode,
};

/// This build of coven, which the store opens with and every pending record
/// names (§19.1). Drawn at random each time this crate compiles. Every refusal
/// is made here, from checks in this crate and in the crates it depends on, so
/// a change to any of that code, or to a dependency, compiles this crate again
/// and draws another. A version number would not do: development never moves
/// it, so a refusal a since-fixed bug made would never be rechecked.
// crates/coven-sync/build.rs fails the build when CONST_RANDOM_SEED fixes this draw.
pub const BUILD: coven_database::BuildId =
    coven_database::BuildId(const_random::const_random!(u128));
