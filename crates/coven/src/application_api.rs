//! The application surface re-exported at the crate root. Owner-only operations
//! stay in their defining crates.

#[cfg(feature = "dev-tools")]
pub use coven_base::empty_s3_bucket;
pub use coven_base::CovenReadHandle;
pub use coven_base::CovenWrite;
pub use coven_base::GuidedAccessKey;
pub use coven_base::MemberWrite;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_base::{
    finish_operation, make_readable_objects, record_change, record_connected_storage,
    record_invite, record_last_pass, record_pending, refuse_invite,
};
pub use coven_base::{
    AccessKeyUsed, ConnectedStorage, SetupCancellation, StorageSetup, StorageSetupStep,
    StoreKeyState,
};
pub use coven_base::{CovenError, CovenResult};
pub use coven_base::{
    ReadOnlyOpenError, ServingError, StorageSetupError, StoreCreationError, StoreDeletionError,
    StoreKeyUnlockError, UseAccessKeyError,
};
pub use coven_builder::CovenBuilder;
pub use coven_builder::{
    join_with_invite, join_with_pairing, restore_from_code, restore_from_saved_code,
    BootstrapError, BootstrapStatus, JoinControl,
};
pub use coven_builder::{
    ClosedSyncStatus, Coven, ListedStore, StoreInfo, StoreListError, Unfinished,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_builder::{
    InstallationCopy, InstallationCopyError, TestStoreCreation, TestStoreError, TestStoreTemplate,
};
pub use coven_builder::{SavedRestoreCode, SavedRestoreEntry};
pub use coven_crypto::custody::{
    Custody, CustodyChoice, IdentityError, KeyError, KeyMaterial, KeychainError, Passphrase,
};
pub use coven_crypto::{
    CircleKey, ComputerKey, ConfirmationNumber, CryptoError, MaterialError, MemberIdentity,
    MemberKeys, MemberPublicKeys, SealingKey, SecretBytes, SecretText, SigningKey, StoreKey,
    StoreKeyring,
};
pub use coven_database::stored_time;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database::test_utils::{
    record_user_file, FootprintSize, StatementLog, WorkCounter, WorkCounts, WriteWork,
};
pub use coven_database::{
    named_params, params, prepare_user_file, sqlite_error_is_disk, types, unix_seconds_and_nanos,
    Binding, Both, BulkSqlContext, ChangeOp, ChangeSource, ColumnChange, CommitSql,
    CompiledStatement, CovenRead, CovenSchemaError, DbError, Determinism, FileColumn, FileLocation,
    FilePlace, FileRef, FileSource, FunctionArguments, HostTableRows, Joining, JoiningWrite,
    LiveQuery, LiveQueryCause, LiveQueryClosed, LiveQueryRequests, LiveQueryRevision, LiveReads,
    LoadStep, Lost, LostCell, LostValue, Maybe, Migration, MigrationContext, MigrationError, Mode,
    MoveFile, MoveId, Namespace, OldWrites, OpenStep, Params, PassProgress, PassProgressWatch,
    PendingRead, Place, PreparedDeviceOnly, PreparedPin, PreparedUserFile, Provenance, QueryMark,
    ReadAs, ReadOnly, ReaderWaits, ReconfigurableLiveQuery, ReconfigurableLiveQueryEvent,
    RemovalRule, Replacement, Row, RowAuthorizationFailure, RowChange, RowIdentity, RowKey,
    SchemaError, SnapshotError, SqlRead, SqlReadContext, SqlWrite, SqliteError, SqliteResult,
    StagedFiles, SyncedTable, TemporaryDirectoryError, ToSql, TransferChange, TransferEnd,
    TransferProgress, TransferWatch, UnsentWork, UserFile, WaitedCount, Waiting, WriteBatch,
    WriteFailure, WriteId, WritePermission, WriteWait, Writer, BOUND_FILE_LIMIT,
};
pub use coven_database::{
    CompiledSchema, SchemaDiffers, UndecodableFootprint, UnusableFingerprint,
};
pub use coven_database::{Fill, FillProblem};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_database::{FillCheckError, LiveQueryRuns};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_format::admin::StoreChange;
pub use coven_handle::{Circles, CovenHandle, IfUnsent};
pub use coven_schema::{readable_objects_sql, SqlFunction, SQL_FUNCTIONS};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_sync::{RecordedInvite, RecordedInviteStage, RecordedJoiner};
/// Compiled statements, coven's way to query (§4, E4): the macros an app
/// writes its reads and writes with, the traits of what its build compiles of
/// them, and the module that compiled code names.
#[doc(hidden)]
pub use sqlive_compose::generated;
/// The check that no read's work grows faster than what it reads, and no
/// write's faster than what it changes.
#[cfg(any(test, feature = "test-utils"))]
pub use sqlive_compose::growth;
pub use sqlive_compose::{
    choice, fragment, read, records, write, Read, Returning, Statement, Write, WriteReturning,
};

#[cfg(any(test, feature = "test-utils"))]
pub use crate::growth_runs::{run_reads, run_writes};
pub use coven_database::{
    AnalysisLimit, AutoVacuum, CacheSize, CacheSpill, CheckpointMode, IncrementalVacuum,
    JournalSizeLimit, PageSize, SecureDelete, SqliteSettings, SqliteSettingsInEffect, TempStore,
    WalAutocheckpoint, WalCheckpoint,
};
pub use coven_database::{LocalBytes, NamespaceBytes};
pub use coven_format::admin::{MemberRole, SnapshotFileId};
pub use coven_format::chunks::CHUNK_SIZE;
pub use coven_format::value::StorageTime;
pub use coven_format::{BothAccesses, MemberAccess};
pub use coven_foundation::clock::{Clock, ClockRef, SystemClock, WallTimerError};
pub use coven_foundation::column_names::UnknownName;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_foundation::files::FileBudgetWatch;
#[cfg(target_vendor = "apple")]
pub use coven_foundation::files::FileProtection;
#[cfg(all(target_vendor = "apple", any(test, feature = "test-utils")))]
pub use coven_foundation::files::ProtectionSupport;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_foundation::files::{
    assert_no_open_files_under, copy_tree, files_under, open_files_under,
};
pub use coven_foundation::files::{
    path_bytes, path_from_bytes, path_text, write_atomic, BootstrapDirectoryError, CopyPathError,
    DeletionStep, DeviceReset, DirectoryCreationError, FileBudget, FileError, FileLease, FileLock,
    FileName, FileNameError, LeasePlace, LeaseTooLarge, LeasedFile, LockMode, OriginalProblem,
    PathBytesError, RelativePath, RelativePathError, ReplacedBy, SettingsError, StoreDir,
    StoreLockError,
};
pub use coven_foundation::id_source::MemberId;
pub use coven_foundation::id_source::{
    CircleId, DeviceId, FileId, IdSource, IdSourceRef, InviteId, KeyId, ObjectId, StoreId, UuidIds,
};
pub use coven_foundation::network_watch::NetworkWatchError;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_foundation::network_watch::TestNetwork;
pub use coven_foundation::progress::Progress;
pub use coven_foundation::sharing::SharingRefusal;
pub use coven_foundation::uuid_text::UuidText;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_foundation::{
    clock::{FixedClock, PollingClock},
    id_source::SequentialIds,
};
pub use coven_merge::{Audience, MergeError, Slot};
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub use coven_storage::providers::DesktopOAuthPresenter;
#[cfg(any(test, feature = "test-utils"))]
pub use coven_storage::providers::{
    AccountWatch, DropboxName, DropboxShare, DropboxShareJob, DropboxSharedFolder, StorageConnector,
};
pub use coven_storage::providers::{
    DropboxClients, OAuthClients, OAuthError, OAuthPresenter, OAuthRedirectError, ProviderResponse,
    StorageFolder,
};
#[cfg(feature = "dev-tools")]
pub use coven_storage::providers::{EmptiedS3Bucket, EmptyS3BucketError};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_storage::test_utils::{
    BodyFailure, Faults, MemoryLocations, MemoryLocationsCopy, MemoryProvider, MemoryRequest,
    MemoryStorage, MemoryStorageBuilder,
};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_storage::Storage;
pub use coven_storage::{
    AddressList, Attestation, ComputerAddress, ComputerFinder, ComputerRoute, ComputerStop,
    ComputerStopKind, FoundAddresses, InvalidAddress, InvalidPhoneId, InvalidRelayName, LentKey,
    NotServing, PhoneId, PhonePlatform, Relay, RelayLimit, RelayName, RelayServing, RelayVouch,
    Serving, ServingAddress, ServingOptions, VouchingKey, VouchingKeyError, VouchingKeyState,
    VouchingRefusal,
};
pub use coven_storage::{
    ByteRange, ChecksumValue, CloudProvider, DropboxAccess, DropboxLocation, FolderLabel,
    OAuthAccess, ObjectChecksum, ObjectPath, ObjectPrefix, PathError, S3BucketVersioning,
    S3Checksums, S3CopyCondition, S3CopyPublication, S3Credentials, S3Detection, S3Listing,
    S3MultipartTimestamp, S3Probe, S3ProbeResult, S3Profile, S3ProfileName, S3ResponseHeaders,
    S3Revision, S3Settings, S3Signing, S3SinglePut, StorageConfig, StorageError, StorageFailure,
    StoredObject,
};
pub use coven_storage::{ProviderSignOut, RetainedAccess, RetainedAccessReason};
#[cfg(any(test, feature = "test-utils"))]
pub use coven_storage::{RelayAnswers, TestKey, TestKeyAnswers, TestRelay};
pub use coven_storage::{StorageCheck, StorageCheckError};
pub use coven_sync::BuildIdentityError;
pub use coven_sync::{
    decode_code_info, decode_invite_info, decode_pairing_info, restore_sign_in, CodeError,
    CodeInfo, CodeKind, CodeMetadata, InviteAdmits, InviteInfo, Joiner, PairingInfo,
    UnreadableSavedCode,
};
pub use coven_sync::{AddDevice, AddDeviceEnd, AddDeviceId, AddDeviceRequest, AddDeviceStatus};
pub use coven_sync::{
    ChangeOutcome, FreshChangeOutcome, InviteOutcome, ListedOutcome, StorageSetupOutcome,
};
pub use coven_sync::{
    Circle, CircleMemberInfo, CutOffRefusal, DamagedObject, DeviceIdEvidence, DeviceInfo,
    DeviceState, DeviceStop, EntryTarget, FileMissingReason, FileSourceFailure, Invite,
    InviteAccess, InviteLifetime, InviteStage, Invitee, JoinRequest, LastPass, LocalFailure,
    MemberInfo, NamedDevice, OperationError, OperationId, OperationKind, OperationRejection,
    PassFailure, PendingReason, PendingRecord, PendingSubject, Prerequisite, ProviderAccessAction,
    Refusal, Removal, ReplacingDevice, RequiredUpdate, ResetReason, Retry, RetryAnswer,
    RetryEffect, RetryOutcome, StatusFailure, SyncActivity, SyncCause, SyncError, SyncFailure,
    SyncOftenGuard, SyncState, SyncStatus, SyncWait, UndoCause, WriteCutoff,
};
pub use coven_sync::{
    DeviceOnlyError, DeviceOnlyStep, DrainOutcome, FileRangeStream, FileReadError, FileStatus,
    FileStream, FilesMode, OriginalProblemWatch, PinProgress, QueuedUpload, ReadProgress,
    TransferLimits, UnavailableOriginal, UploadPhase, UploadProgress, UploadQueue, UploadSettings,
    UploadWait,
};

#[cfg(any(test, doctest))]
#[path = "application_api_tests.rs"]
mod tests;
