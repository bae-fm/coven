//! coven-database domains

pub mod apply;
pub mod files;
pub mod history;
pub mod judging;
pub mod merge;
pub mod sending;
pub mod sql;
pub mod staging;
pub mod store;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support;
pub use files::file_downloads::{
    Download, DownloadFailure, DownloadKind, DownloadLeft, DownloadState, DownloadWork,
};
pub use files::file_pins::PinRequest;
pub use files::file_queue::{
    FileUpload, UnsentWork, UploadCompletion, UploadProgress, UploadQueueState,
};
pub use files::file_ref::{FilePlace, FileRef, LocalFileError, LocalFileStream, Located};
pub use files::folder_copies::{FolderCopy, MadeCopy, PlacedCopy};
pub use files::prepared_pin::PreparedPin;
pub use history::authorship::HeaderEvidence;
pub use history::forget_records::Writers;
pub use history::shared_reads::PublishedRead;
pub use history::snapshot_evidence::{AttestingRaise, Authorship};
pub use merge::snapshot_file_names::SnapshotFileNames;
pub use sending::claim::{
    Claim, ClaimAttempt, ClaimBytes, ClaimRead, ClaimSettlement, ClaimUpload, ClaimWork,
};
pub use sending::operation::{NewOperation, OperationRecord, OperationUpdate};
pub use sending::provider_access::{
    ProviderAccess, ProviderAccessChange, ProviderAccessRequest, REQUEST_FIXED_STEP,
};
#[cfg(any(test, feature = "test-utils"))]
pub use sending::upload::UploadReadError;
pub use sending::upload::{
    PreparedUploads, UploadBytes, UploadParts, UploadPlaintext, WaitingUpload,
};
pub use sql::before_commit::CommitSql;
#[cfg(any(test, feature = "test-utils"))]
pub use sql::fills::FillCheckError;
pub use sql::sql_functions::{Determinism, FunctionArguments, SqlFunctions};
pub use sql::sql_read::SqlRead;
pub use sql::sync_facts::{
    DownloadPhaseFacts, QueueFacts, SyncFacts, TransferHolds, UploadFacts, UploadPhaseFacts,
    UploadRecords,
};
pub use sql::sync_functions::{DownloadPhaseRow, SyncFunctions, SyncStateRow, UploadPhaseRow};
pub use store::members::{Circle, CircleMemberInfo, DeviceInfo, MemberInfo};
pub use store::prerequisite_rows::PrerequisiteRows;
