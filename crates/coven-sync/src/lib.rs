//! The shared store sequence, durable operations, snapshots and file
//! transfers, and the build of coven that runs them (§19.1).

mod build_identity;

pub use build_identity::{this_build, BuildIdentityError};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync_base::{admitting, record_connected_outside_store, test_joining_circle};
pub use coven_sync_base::{
    connection_failure, decode_code_info, decode_invite_info, decode_pairing_info,
    decode_restore_info, ended_for, read_invite_code, read_pairing_code, read_restore_code,
    record_ending, record_location, record_read_only_location, restore_sign_in,
    sealed_join_request, sync_functions, sync_status, AddDevice, AddDeviceEnd, AddDeviceId,
    AddDeviceRequest, AddDeviceStatus, ChangeOutcome, Circle, CircleMemberInfo, CircleTerms,
    CodeError, CodeInfo, CodeKind, CodeMetadata, ConnectionRetry, CopyProblem, CutOffRefusal,
    DamagedObject, DetectionRecord, DeviceIdEvidence, DeviceInfo, DeviceState, DeviceStop,
    DropboxFolderJournal, DropboxFolderStep, EntryTarget, FileMissingReason, FileSourceFailure,
    FreshChangeOutcome, HeldIntervals, InviteAccess, InviteAdmits, InviteInfo, InviteLifetime,
    InviteOutcome, InviteStage, JoinRequest, Joiner, JoiningIdentity, KeyHolder, LastPass,
    ListedOutcome, LocalFailure, MemberInfo, NamedDevice, NetworkFollow, NetworkOwner,
    OperationError, OperationId, OperationKind, OperationRejection, PairingAsk, PairingCheck,
    PairingInfo, Parks, PassFailure, PassRequests, PendingReason, PendingRecord, PendingSubject,
    Prerequisite, ProviderAccessAction, ProviderCheckPermit, Refusal, Removal, ReplacingDevice,
    RequiredUpdate, ResetReason, Retry, RetryAnswer, RetryEffect, RetryOutcome, RetryWaits,
    SequenceState, SequenceStatus, SetupJournal, StatusFailure, StorageSetupOutcome, SyncActivity,
    SyncCause, SyncError, SyncFailure, SyncOften, SyncOftenGuard, SyncState, SyncStatus, SyncWait,
    TransferWait, UndoCause, UploadPhase, WriteCutoff,
};
pub use coven_sync_files::{
    read_upload_queue, ConnectionComing, DownloadEnd, DownloadEnded, DownloadEnds, DrainOutcome,
    FileRangeStream, FileReadError, FileStatus, FileStream, Files, FilesMode, OriginalProblemWatch,
    PinProgress, QueuedUpload, ReadProgress, TransferLimits, UnavailableOriginal, UploadProgress,
    UploadQueue, UploadSettings,
};
pub use coven_sync_history::{
    decide_creation, follow_addresses, follow_name, read_saved_code, replacement_code,
    saved_addresses, AppliedHistory, Creation, NewCircle, SavedName, UnreadableSavedCode,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync_invites::{
    invite_operation, RecordedInvite, RecordedInviteStage, RecordedJoiner,
};
pub use coven_sync_invites::{
    pairing_status, pairings_opened, ApprovalWaits, Invite, InviteExpiry, Invitee, Invites,
    JoinOutcome, JoinPoll, NewInvite, OperationSteps,
};
pub use coven_sync_keys::{
    commit_credentials, location_code, read_connection, read_location, with_heard_addresses,
    CredentialKeychains, CredentialRollback, DeviceCredentials, Keys, RestoreCodes,
    SessionIntroduction, SessionSignIn, StorageCommit, StorageRollback, StoreIntroduction,
};
pub use coven_sync_loop::{SequenceSync, SyncLoop};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync_operations::change_operation;
pub use coven_sync_operations::{
    creation_operation, registration_journaled, removal_journaled, Operations,
};
pub use coven_sync_retention::Retention;
pub use coven_sync_sequence::Sequence;

/// Each part's test support, as one set of fixtures.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support {
    pub use coven_sync_history::test_support as history;
    pub use coven_sync_invites::test_support as invites;
    pub use coven_sync_keys::test_support as keys;
    pub use coven_sync_loop::test_support::{app_updates, around_migrations, group, group_invites};
    pub use coven_sync_operations::test_support as operations;
    pub use coven_sync_retention::test_support as retention;
    pub use coven_sync_sequence::test_support as sequence;
}
