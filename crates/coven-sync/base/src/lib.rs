//! The parts of sync that hold no connection to the store's sequence of
//! their own: its errors, codes, pending records, status, retry waits and
//! the values the other parts of coven-sync share.

pub mod account_change;
mod beside;
pub mod circle_effects;
mod codes;
mod connection_retry;
mod detection_record;
mod dropbox_folder_journal;
pub mod effects;
mod error;
pub mod failure_log;
mod grace;
pub mod identity;
mod joiner;
pub mod joining_identity;
mod last_pass;
mod network_follow;
pub mod object_input;
pub mod operation_outcome;
mod operation_types;
mod pairing_ask;
mod pairing_types;
mod parks;
mod pass_owed;
pub mod pending;
pub mod pending_encoding;
mod refusal;
mod request_at;
pub mod retry_waits;
pub mod sealed_stream;
mod sequence_state;
mod setup_journal;
pub mod stream_input;
mod sync_often;
pub mod sync_status;
pub mod upload_phase;
pub mod write_object;
pub mod write_seal;

pub use beside::beside;
pub use codes::{
    decode_code_info, decode_invite_info, decode_pairing_info, decode_restore_info,
    read_invite_code, read_pairing_code, read_restore_code, restore_sign_in, CodeError, CodeInfo,
    CodeKind, CodeMetadata, InviteInfo, PairingInfo,
};
pub use connection_retry::{connection_failure, ConnectionRetry};
pub use coven_database::WriteCutoff;
pub use coven_database::{
    ChangeOutcome, DeviceStop, EntryTarget, FreshChangeOutcome, InviteOutcome, ListedOutcome,
    OperationRejection, Removal, StorageSetupOutcome, ToldStop, UndoCause,
};
pub use coven_format::codes::InviteAdmits;
pub use detection_record::DetectionRecord;
pub use dropbox_folder_journal::{DropboxFolderJournal, DropboxFolderStep};
pub use error::{CutOffRefusal, DamagedObject, SyncError, SyncFailure};
pub use grace::{published_before, GRACE, WHOLE_FILE_LIFE};
pub use identity::DeviceIdEvidence;
pub use joiner::Joiner;
#[cfg(any(test, feature = "test-utils"))]
pub use joining_identity::{admitting, test_joining_circle};
pub use joining_identity::{
    ended_for, record_ending, sealed_join_request, CircleTerms, JoiningIdentity,
};
pub use last_pass::{LastPass, PassFailure, StatusFailure};
pub use network_follow::NetworkFollow;
pub use operation_types::*;
pub use pairing_ask::{PairingAsk, PairingCheck};
pub use pairing_types::{AddDevice, AddDeviceEnd, AddDeviceId, AddDeviceRequest, AddDeviceStatus};
pub use parks::Parks;
pub use pass_owed::{LoopPlan, PassOwes};
pub use pending::{
    CopyProblem, FileMissingReason, FileSourceFailure, KeyHolder, LocalFailure, NamedDevice,
    PendingReason, PendingRecord, PendingSubject, Prerequisite, ProviderAccessAction,
    ReplacingDevice, RequiredUpdate, Retry,
};
pub use refusal::Refusal;
pub use retry_waits::{
    NetworkOwner, PassRequests, RetryAnswer, RetryEffect, RetryOutcome, RetryWaits,
};
pub use sequence_state::{told_stop, ProviderCheckPermit, SequenceState, SequenceStatus};
pub use setup_journal::SetupJournal;
pub use sync_often::{HeldIntervals, SyncOften, SyncOftenGuard};
#[cfg(any(test, feature = "test-utils"))]
pub use sync_status::record_connected_outside_store;
pub use sync_status::{
    record_location, record_read_only_location, sync_status, ResetReason, SyncActivity, SyncCause,
    SyncState, SyncStatus, SyncWait,
};
pub use upload_phase::{sync_functions, TransferWait, UploadPhase};

#[cfg(any(test, feature = "test-utils"))]
pub mod test_support;
