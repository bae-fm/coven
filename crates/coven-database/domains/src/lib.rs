//! coven-database domains

pub mod apply;
pub mod files;
pub mod history;
pub mod judging;
pub mod local;
pub mod merge;
pub mod migrations;
pub mod sending;
pub mod slots;
pub mod snapshots;
pub mod sql;
pub mod staging;
pub mod store;
pub use history::authorship::{Authorship, HeaderEvidence};
pub use sql::before_commit::CommitSql;
pub use sending::claim::{
    Claim, ClaimAttempt, ClaimBytes, ClaimRead, ClaimSettlement, ClaimUpload, ClaimWork,
};
pub use slots::download_stream::{DownloadedPartStream, DownloadedWriteStream, WriteAuthorship};
pub use files::file_pins::PinRequest;
pub use files::file_queue::{FileUpload, UnsentWork, UploadCompletion, UploadProgress, UploadQueueState};
pub use files::file_ref::{FilePlace, FileRef, LocalFileError, LocalFileStream, Located};
pub use local::file_write::{DeviceOnlyCopy, Journal, MoveFile};
pub use files::folder_copies::{CopyDownload, FolderCopy};
pub use history::forget_records::Writers;
pub use local::joining_write::{Joining, JoiningWrite};
pub use store::members::{Circle, CircleMemberInfo, DeviceInfo, MemberInfo};
pub use migrations::migration::{newest_breaking_version, Migration, MigrationContext, MigrationOutcome};
pub use sending::operation::{NewOperation, OperationRecord, OperationUpdate};
pub use files::prepared_pin::PreparedPin;
pub use store::prerequisite_rows::PrerequisiteRows;
pub use sending::provider_access::{
    ProviderAccess, ProviderAccessChange, ProviderAccessRequest, REQUEST_FIXED_STEP,
};
pub use migrations::raise_capture::RaiseCapture;
pub use slots::sequence_apply::{AdminEffect, IncomingSlot, SlotContent};
pub use snapshots::snapshot_reload::{LoadedSnapshot, SnapshotReload, SnapshotSource};
pub use snapshots::snapshot_write::SnapshotWriteError;
pub use sql::sql_functions::{Determinism, FunctionArguments, SqlFunctions};
pub use sql::sql_read::SqlRead;
pub use local::staged_files::StagedFiles;
pub use sql::sync_facts::{
    QueueFacts, SyncFacts, TransferHolds, UploadFacts, UploadPhaseFacts, UploadRecords,
};
pub use sql::sync_functions::{SyncFunctions, SyncStateRow, UploadPhaseRow};
#[cfg(any(test, feature = "test-utils"))]
pub use sending::upload::UploadReadError;
pub use sending::upload::{PreparedUploads, UploadBytes, UploadParts, UploadPlaintext, WaitingUpload};
pub use slots::write_boundary::BoundaryCoverage;
