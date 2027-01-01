//! coven-database base

pub mod app_host_tables;
pub mod app_policy;
pub mod commit_task;
mod compiled_schema;
pub mod declaration;
pub mod device_reset;
pub mod download;
pub mod error;
mod error_conversions;
pub mod file_hashes;
pub mod file_location;
pub mod file_moves;
pub mod file_table;
mod fill;
pub mod insert_rows;
pub mod internal_schema;
pub mod judgement;
pub mod keeping;
#[cfg(any(test, feature = "test-utils"))]
pub mod lean_test_utils;
pub mod live_reads;
pub mod load_step;
pub mod lost;
#[cfg(any(test, feature = "test-utils"))]
pub mod made_database;
pub mod migration_change;
pub mod migration_names;
pub mod migration_records;
pub mod migration_snapshot;
pub mod network_facts;
pub mod object_removals;
pub mod open_error;
pub mod open_step;
pub mod operation_id;
pub mod operation_kind;
pub mod operation_outcome;
pub mod pass_progress;
pub mod pending;
pub mod received_migration;
pub mod relay_vouch;
pub mod reload_gate;
pub mod removal_schema;
pub mod removal_sql;
pub mod reported_engine_errors;
pub mod retry;
pub mod row_cache;
pub mod row_key;
pub mod row_queries;
pub mod schema;
pub mod schema_error;
pub mod schema_local_children;
pub mod schema_source;
pub mod schema_sql;
pub mod sequence;
pub mod snapshot_coverage;
pub mod snapshot_error;
pub mod source_names;
pub mod sqlite;
pub mod store_call;
pub mod store_failure;
pub mod store_state;
pub mod stored_millis;
pub mod sync_run_facts;
pub use sync_run_facts::{RelayFacts, VouchFacts};
pub mod transaction_constants;
pub mod transfer_watch;
pub mod transfers_in_flight;
pub mod trigger_writes;
pub mod user_file;
#[cfg(any(test, feature = "test-utils"))]
pub mod work_counts;
pub mod write_batch;
pub mod write_capture;
pub mod write_encoding;
pub mod write_failure;
pub mod write_headers;
pub mod write_metadata;
pub mod write_rows;
pub mod write_schema;
pub use app_host_tables::HostTableRows;
pub use commit_task::in_commit_scope;
pub use compiled_schema::{check_compiled_fills, check_compiled_schema, CompiledSchema};
pub use coven_merge::{Slot, WriteId};
pub use declaration::{
    Binding, FileColumn, Namespace, Provenance, RowIdentity, SyncedTable, WritePermission,
    BOUND_FILE_LIMIT,
};
pub use download::{ApplyOutcome, WriteWait};
#[cfg(any(test, feature = "test-utils"))]
pub use error::sqlite_error_is_interrupted;
pub use error::{sqlite_error_is_disk, DbError};
pub use file_hashes::{FileHasher, FileHashes};
pub use file_location::{FileLocation, FileLocationKey};
pub use file_moves::MoveId;
pub use fill::Fill;
pub use internal_schema::retry_effect::{RetryState, RetrySync};
pub use internal_schema::sync_status::{PassMove, RecordedLocation, StoredLocation, SyncStatusRow};
#[doc(hidden)]
pub use live_reads::{bound, unbound};
pub use live_reads::{Both, CovenRead, LiveReads, Maybe, ReadAs};
pub use load_step::LoadStep;
pub use lost::{
    ChangeSource, Lost, LostCell, LostValue, RemovalRule, Replacement, RowAuthorizationFailure,
};
pub use migration_change::{ChangeOp, ColumnChange, OldWrites, RowChange};
pub use object_removals::ObjectRemoval;
pub use open_error::{CovenSchemaError, MigrationError, OpenError};
pub use open_step::OpenStep;
pub use operation_id::OperationId;
pub use operation_outcome::{
    slot_json, ChangeOutcome, DeviceStop, EntryTarget, FreshChangeOutcome, InviteOutcome,
    ListedOutcome, OperationRejection, Removal, StorageSetupOutcome, ToldStop, UndoCause,
};
pub use pass_progress::{PassProgress, PassProgressWatch, PassReports, RunningPass, SlotMeter};
pub use pending::{BuildId, FileWork, PendingValue};
pub use reload_gate::KeptAudience;
pub use retry::{RetrySubject, RetryWait};
pub use row_key::RowKey;
pub use schema::MigrationChange;
pub use schema_error::{FillProblem, SchemaError};
pub use sequence::WriteCutoff;
pub use snapshot_error::{SnapshotError, StagedDigest};
#[cfg(any(test, feature = "test-utils"))]
pub use sqlive::LiveQueryRuns;
pub use sqlive::{
    set_temporary_directory, AnalysisLimit, AttemptCommits, AutoVacuum, CacheSize, CacheSpill,
    CheckpointMode, CommitScope, CompiledStatement, DatabaseChanges, IncrementalVacuum,
    JournalSizeLimit, LiveQuery, LiveQueryCause, LiveQueryClosed, LiveQueryRequests,
    LiveQueryRevision, PageSize, QueryMark, ReaderWaits, ReconfigurableLiveQuery,
    ReconfigurableLiveQueryEvent, SchemaDiffers, SecureDelete, SqliteSettings,
    SqliteSettingsInEffect, TempStore, TemporaryDirectoryError, UndecodableFootprint,
    UnseenChanges, UnusableFingerprint, Values, WaitedCount, Waiting, WalAutocheckpoint,
    WalCheckpoint,
};
pub use store_state::{
    Boundary, DeviceState, Joined, StoreCircle, StoreDevice, StoreIdentity, StoreMember,
    StoreState, StoreVersion,
};
pub use stored_millis::stored_time;
pub use transfer_watch::{TransferChange, TransferEnd, TransferWatch};
pub use transfers_in_flight::{InFlight, TransferMeter, TransferProgress, Transferring};
pub use user_file::{prepare_user_file, unix_seconds_and_nanos, PreparedUserFile, UserFile};
pub use write_batch::{FileSource, Place, WriteBatch};
pub use write_failure::WriteFailure;
// SQL values, parameters and callback results are public. Connections remain private.
pub use operation_outcome::StopOutcome;
pub use sqlive::rusqlite::{
    named_params, params, types, Error as SqliteError, Params, Result as SqliteResult, Row, ToSql,
};
