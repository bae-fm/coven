//! The store's SQLite database, protected internal tables and app migrations.
//!
//! [`DatabaseBuilder`] opens a store with one locked writer and read-only
//! connections, or with read-only connections alone. App SQL runs inside the
//! borrowed [`MigrationContext`] or [`SqlContext`]; no raw connection leaves its
//! owner. A local write commits its app rows, unsigned record and merge metadata
//! together on the writer connection.

mod app_host_tables;
pub use app_host_tables::HostTableRows;
mod app_policy;
mod audience_database;
mod author_judgement;
mod authorship;
mod before_commit;
mod cache_records;
mod connection_setup;
mod coven_functions;
mod file_candidates;
mod folder_copies;
mod judgement;
mod migration_capture;
mod operation_id;
mod prepared_pin;
mod received_migration;
mod sql_functions;
mod sql_versions;
mod staged_files;
#[cfg(any(test, feature = "test-utils"))]
mod work_counts;
pub use sql_functions::{Determinism, FunctionArguments, SqlFunctions};
mod database;
mod declaration;
mod device_reset;
mod dismissal;
mod download;
mod download_checks;
mod download_stage;
mod download_stream;
mod error;
mod execution_capture;
mod file_hashes;
mod file_location;
mod file_moves;
mod file_pins;
mod file_queue;
mod file_ref;
mod file_removals;
mod file_table;
mod file_write;
mod insert_rows;
mod internal_schema;
mod interpretation;
mod joining_write;
mod judge;
mod judge_view;
mod live_reads;
mod live_results;
mod load_step;
mod local_write;
mod loss_record;
mod lost;
mod members;
mod merge_store;
mod migration;
mod migration_change;
mod migration_files;
mod migration_hidden;
mod migration_names;
mod migration_receive;
mod migration_records;
mod migration_references;
mod migration_run;
mod migration_snapshot;
mod migration_state;
mod reported_engine_errors;
pub use load_step::LoadStep;
mod open_error;
mod open_step;
mod ownership;
mod permission;
pub use open_step::OpenStep;
mod object_removals;
mod pending;
mod provider_access;
mod raise_capture;
mod reset_bytes;
mod row_cache;
pub use object_removals::ObjectRemoval;
pub use provider_access::{
    ProviderAccess, ProviderAccessChange, ProviderAccessRequest, REQUEST_FIXED_STEP,
};
pub use raise_capture::RaiseCapture;
mod cache_progress;
mod read;
pub use cache_progress::PinProgress;
mod inserted_rows;
mod removal;
mod removal_schema;
mod removal_sql;
mod removal_view;
mod reserved_names;
mod retry;
mod stored_millis;
pub use internal_schema::retry_effect::{RetryState, RetrySync};
pub use internal_schema::sync_status::{PassMove, RecordedLocation, StoredLocation, SyncStatusRow};
pub use retry::{RetrySubject, RetryWait};
pub use stored_millis::stored_time;
mod row_key;
mod row_queries;
mod schema;
mod schema_error;
mod schema_local_children;
mod schema_preparation;
mod schema_source;
mod schema_sql;
mod snapshot_conflicts;
mod snapshot_coverage;
mod snapshot_error;
mod snapshot_files;
mod snapshot_install;
mod snapshot_layout;
mod snapshot_load;
mod snapshot_materialize;
mod snapshot_metadata;
mod snapshot_preparation;
mod snapshot_reload;
mod snapshot_state;
mod snapshot_write;
mod snapshot_writes;
mod sql_read;
mod sql_write;
mod sqlite;
mod staged_rows;
mod store_call;
mod sync_facts;
mod sync_functions;
mod sync_run_facts;
mod transaction_constants;
pub use sqlive::{set_temporary_directory, CompiledStatement, TemporaryDirectoryError};
pub use sqlive::{
    AnalysisLimit, AutoVacuum, CacheSize, CacheSpill, CheckpointMode, IncrementalVacuum,
    JournalSizeLimit, PageSize, SecureDelete, SqliteSettings, SqliteSettingsInEffect, TempStore,
    WalAutocheckpoint, WalCheckpoint,
};
pub use sqlive::{SchemaDiffers, UndecodableFootprint, UnusableFingerprint};
pub use sync_facts::{
    QueueFacts, SyncFacts, TransferHolds, UploadFacts, UploadPhaseFacts, UploadRecords,
};
pub use sync_functions::{SyncFunctions, SyncStateRow, UploadPhaseRow};
mod written_values;
pub use file_hashes::{FileHasher, FileHashes};
pub use file_moves::MoveId;
pub use file_pins::PinRequest;
pub use file_write::{DeviceOnlyCopy, Journal, MoveFile};
pub use pending::{BuildId, FileWork, PendingValue};
mod file_protection;
mod memory_facts;
mod network_facts;
mod source_names;
mod transfer_watch;
mod transfers_in_flight;
mod upload;
pub use transfer_watch::{TransferChange, TransferEnd, TransferWatch};
pub use transfers_in_flight::{InFlight, TransferMeter, TransferProgress, Transferring};
mod user_file;
mod write;
mod write_apply;
mod write_batch;
mod write_boundary;
mod write_capture;
mod write_commit;
mod write_commit_store;
mod write_encoding;
mod write_failure;
mod write_headers;
mod write_record;
mod write_rows;
mod write_schema;
mod write_sources;

pub use authorship::{Authorship, HeaderEvidence};
pub use coven_merge::Slot;
pub use coven_merge::WriteId;
pub use database::file_database::{
    CacheReservation, CopyReservation, FileDatabase, LocalEvidence, PreparedDeviceOnly,
};
pub use database::file_retention::FileCandidate;
#[cfg(any(test, feature = "test-utils"))]
pub use database::input_database::StagedDamage;
pub use database::input_database::{
    FileEvidence, InputBudget, RetainedBytes, RetainedInput, RetainedRange, SnapshotStaging,
    StagedDigest, UnprovenFiles,
};
pub use database::local_bytes::{CacheBytes, LocalBytes, NamespaceBytes};
pub use database::{
    closed_sync_facts, discarded_operations, discarded_store_name, read_device_id_in_use,
    read_store_name, DatabaseBuilder, ExportStopped, Mode, ReadOnly, RebuildDatabase, RebuildError,
    StoreDatabase, Writer,
};
pub use declaration::{
    Binding, FileColumn, Namespace, Provenance, RowIdentity, SyncedTable, WritePermission,
    BOUND_FILE_LIMIT,
};
pub use download::{ApplyOutcome, WriteWait};
#[cfg(test)]
use download::{DownloadedPart, DownloadedWrite};
pub use download_stream::{DownloadedPartStream, DownloadedWriteStream, WriteAuthorship};
pub use error::{sqlite_error_is_disk, DbError};
pub use file_location::{FileLocation, FileLocationKey};
pub use file_queue::{FileUpload, UnsentWork, UploadCompletion, UploadProgress, UploadQueueState};
pub use file_ref::{FilePlace, FileRef, LocalFileError, LocalFileStream, Located};
pub use folder_copies::{CopyDownload, FolderCopy};
#[doc(hidden)]
pub use live_reads::{bound, unbound};
pub use live_reads::{Both, CovenRead, LiveReads, Maybe, ReadAs};
pub use live_results::{next_result, LiveResult};
pub use lost::{
    ChangeSource, Lost, LostCell, LostValue, RemovalRule, Replacement, RowAuthorizationFailure,
};
pub use members::{Circle, CircleMemberInfo, DeviceInfo, MemberInfo};
pub use migration::{newest_breaking_version, Migration, MigrationContext, MigrationOutcome};
pub use migration_change::{ChangeOp, ColumnChange, OldWrites, RowChange};
pub use open_error::{CovenSchemaError, MigrationError, OpenError};
pub use prepared_pin::PreparedPin;
pub use read::{PendingRead, SqlReadContext};
pub use row_key::RowKey;
pub use schema::MigrationChange;
pub use schema_error::SchemaError;
pub use snapshot_error::SnapshotError;
pub use snapshot_reload::{LoadedSnapshot, SnapshotReload, SnapshotSource};
pub use snapshot_write::SnapshotWriteError;
pub use sql_read::SqlRead;
pub use sql_write::SqlWrite;
#[cfg(any(test, feature = "test-utils"))]
pub use sqlive::LiveQueryRuns;
pub use sqlive::Values;
pub use sqlive::{
    LiveQuery, LiveQueryCause, LiveQueryClosed, LiveQueryRequests, LiveQueryRevision, ReaderWaits,
    ReconfigurableLiveQuery, ReconfigurableLiveQueryEvent, WaitedCount, Waiting,
};
pub use staged_files::StagedFiles;
#[cfg(any(test, feature = "test-utils"))]
pub use upload::UploadReadError;
pub use upload::{PreparedUploads, UploadBytes, UploadParts, UploadPlaintext, WaitingUpload};
pub use user_file::{prepare_user_file, unix_seconds_and_nanos, PreparedUserFile, UserFile};
pub use write::{BulkSqlContext, SqlContext};
pub use write_batch::{FileSource, Place, WriteBatch};
pub use write_boundary::BoundaryCoverage;
pub use write_failure::WriteFailure;

// SQL values, parameters and callback results are public. Connections remain private.
pub use sqlive::rusqlite::{
    named_params, params, types, Error as SqliteError, Params, Result as SqliteResult, Row, ToSql,
};

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

#[cfg(test)]
#[path = "lib_tests.rs"]
pub(crate) mod tests;

mod operation;
mod own_removal;
pub use operation::{NewOperation, OperationRecord, OperationUpdate};
pub use operation_id::OperationId;
pub mod operation_kind;
mod operation_outcome;
pub(crate) use operation_outcome::StopOutcome;
pub use operation_outcome::{
    slot_json, ChangeOutcome, DeviceStop, EntryTarget, FreshChangeOutcome, InviteOutcome,
    ListedOutcome, OperationRejection, Removal, StorageSetupOutcome, UndoCause,
};

mod commit_task;
pub use commit_task::in_commit_scope;
mod prerequisite_rows;
pub use prerequisite_rows::PrerequisiteRows;
pub use sqlive::{AttemptCommits, CommitScope, DatabaseChanges};

mod captured_changes;
mod claim;
mod forget_entries;
mod forget_records;
mod published;
mod published_migration;
mod queue_write;
mod queued_writes;
mod rebuild_wait;
mod reload_gate;
mod sequence;
mod sequence_apply;
mod snapshot_view;
mod store_failure;
mod store_state;
mod store_state_tables;
mod write_metadata;
pub use before_commit::CommitSql;
pub use claim::{
    Claim, ClaimAttempt, ClaimBytes, ClaimRead, ClaimSettlement, ClaimUpload, ClaimWork,
};
pub use forget_records::Writers;
pub use joining_write::{Joining, JoiningWrite};
pub use sequence::WriteCutoff;
pub use sequence_apply::{AdminEffect, IncomingSlot, SlotContent};
pub use store_state::{
    Boundary, DeviceState, Joined, StoreCircle, StoreDevice, StoreIdentity, StoreMember,
    StoreState, StoreVersion,
};

mod claim_preparation;
mod input_preparation;
