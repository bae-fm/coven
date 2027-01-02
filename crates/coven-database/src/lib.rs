//! The store's SQLite database, protected internal tables and app migrations.
//!
//! [`DatabaseBuilder`] opens a store with one locked writer and read-only
//! connections, or with read-only connections alone. App SQL runs inside the
//! borrowed [`MigrationContext`] or [`SqlContext`]; no raw connection leaves its
//! owner. A local write commits its app rows, unsigned record and merge metadata
//! together on the writer connection.

#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_base::LiveQueryRuns;
#[doc(hidden)]
pub use coven_database_base::{bound, unbound};
pub use coven_database_base::{
    in_commit_scope, prepare_user_file, set_temporary_directory, slot_json, sqlite_error_is_disk,
    stored_time, unix_seconds_and_nanos, AnalysisLimit, ApplyOutcome, AttemptCommits, AutoVacuum,
    Binding, Both, Boundary, BuildId, CacheSize, CacheSpill, ChangeOp, ChangeOutcome, ChangeSource,
    CheckpointMode, ColumnChange, CommitScope, CompiledSchema, CompiledStatement, CovenRead,
    CovenSchemaError, DatabaseChanges, DbError, DeviceState, DeviceStop, DownloadId, EntryTarget,
    FileColumn, FileHasher, FileHashes, FileLocation, FileLocationKey, FileSource,
    FreshChangeOutcome, HostTableRows, InFlight, IncrementalVacuum, InviteOutcome, Joined,
    JournalSizeLimit, KeptAudience, ListedOutcome, LiveQuery, LiveQueryCause, LiveQueryClosed,
    LiveQueryRequests, LiveQueryRevision, LiveReads, LoadStep, Lost, LostCell, LostValue, Maybe,
    MigrationChange, MigrationError, MoveId, Namespace, ObjectRemoval, OldWrites, OpenError,
    OpenStep, OperationId, OperationRejection, PageSize, PassMove, PassProgress, PassProgressWatch,
    PendingValue, Place, PreparedUserFile, Provenance, QueryMark, ReadAs, ReaderWaits,
    ReconfigurableLiveQuery, ReconfigurableLiveQueryEvent, RecordedLocation, Removal, RemovalRule,
    Replacement, RetryState, RetrySubject, RetrySync, RetryWait, RowAuthorizationFailure,
    RowChange, RowIdentity, RowKey, SchemaDiffers, SchemaError, SecureDelete, Slot, SlotMeter,
    SnapshotError, SqliteSettings, SqliteSettingsInEffect, StagedDigest, StorageSetupOutcome,
    StoreCircle, StoreDevice, StoreIdentity, StoreMember, StoreState, StoreVersion, StoredLocation,
    SyncStatusRow, SyncedTable, TempStore, TemporaryDirectoryError, ToldStop, TransferChange,
    TransferEnd, TransferMeter, TransferProgress, TransferWatch, Transferring,
    UndecodableFootprint, UndoCause, UnseenChanges, UnusableFingerprint, UserFile, Values,
    WaitedCount, Waiting, WalAutocheckpoint, WalCheckpoint, WriteBatch, WriteCutoff, WriteFailure,
    WriteId, WritePermission, WriteWait, BOUND_FILE_LIMIT,
};
pub use coven_database_base::{Fill, FillProblem};
pub use coven_database_domains::{
    AttestingRaise, Authorship, Circle, CircleMemberInfo, Claim, ClaimAttempt, ClaimBytes,
    ClaimRead, ClaimSettlement, ClaimUpload, ClaimWork, CommitSql, Determinism, DeviceInfo,
    Download, DownloadFailure, DownloadKind, DownloadLeft, DownloadPhaseFacts, DownloadPhaseRow,
    DownloadState, DownloadWork, FilePlace, FileRef, FileUpload, FolderCopy, FunctionArguments,
    HeaderEvidence, LocalFileError, LocalFileStream, Located, MadeCopy, MemberInfo, NewOperation,
    OperationRecord, OperationUpdate, PinRequest, PlacedCopy, PreparedPin, PreparedUploads,
    PrerequisiteRows, ProviderAccess, ProviderAccessChange, ProviderAccessRequest, PublishedRead,
    QueueFacts, SnapshotFileNames, SqlFunctions, SqlRead, SyncFacts, SyncFunctions, SyncStateRow,
    TransferHolds, UnsentWork, UploadBytes, UploadCompletion, UploadFacts, UploadParts,
    UploadPhaseFacts, UploadPhaseRow, UploadPlaintext, UploadProgress, UploadQueueState,
    UploadRecords, WaitingUpload, Writers, REQUEST_FIXED_STEP,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_domains::{FillCheckError, UploadReadError};
pub use coven_database_owners::{
    closed_sync_facts, discarded_operations, discarded_store_name, next_result,
    read_device_id_in_use, read_store_name, BulkSqlContext, CacheBytes, CacheReservation,
    CopiesWriting, DatabaseBuilder, DownloadHolds, ExportStopped, FileCandidate, FileDatabase,
    FileEvidence, InputBudget, LiveResult, LoadStagings, LocalBytes, LocalEvidence, Mode,
    NamespaceBytes, PendingRead, PinProgress, ReadOnly, RebuildDatabase, RebuildError,
    RetainedBytes, RetainedInput, RetainedRange, SnapshotStaging, SqlContext, SqlReadContext,
    SqlWrite, StoreDatabase, Writer,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_owners::{AttachRefusal, StagedDamage};
pub use coven_database_transactions::{
    newest_breaking_version, AdminEffect, BoundaryCoverage, DownloadedPartStream,
    DownloadedWriteStream, IncomingSlot, Joining, JoiningWrite, Journal, Migration,
    MigrationContext, MigrationOutcome, MoveFile, RaiseCapture, RebuildPlan, RebuildStep,
    RoleChange, SlotContent, SnapshotInput, SnapshotReload, SnapshotSource, SnapshotWriteError,
    StagedFiles, Unloaded, WriteAuthorship, Written,
};
// SQL values, parameters and callback results are public. Connections remain private.
pub use coven_database_base::{
    named_params, params, types, Params, Row, SqliteError, SqliteResult, ToSql,
};

#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_base::sequence::damage_applied;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_base::sqlite_error_is_interrupted;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database_owners::test_utils;

pub use coven_database_base::operation_kind;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use coven_database_owners::test_support;
