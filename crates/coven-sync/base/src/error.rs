//! Failures of sequence publication, file uploads and sync steps (E5, E7).

use crate::OperationRejection;
use coven_crypto::{custody::KeyError, CryptoError, MaterialError};
use coven_database::{DbError, Removal, StoreState};
use coven_foundation::files::{FileError, ObservationError, StoreLockError};
use coven_foundation::id_source::{KeyId, MemberId};
use coven_merge::Audience;
use coven_storage::{ComputerStop, ComputerStopKind, ObjectPath, StorageError, StorageFailure};
use std::sync::Arc;

/// Why `confirm_device_cut_off` refused (§14.2, §20.9). Each is a reason the
/// call can't change anything; the app tells the person which one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutOffRefusal {
    /// The applied history doesn't have the device gone for good: its
    /// removal hasn't reached this device yet, or it was never removed.
    /// After the next pass has read the removal the call can succeed.
    DeviceNotGone,
    /// The member whose device this is doesn't hold the store: another
    /// member's account does, and only their devices change sharing. The
    /// call can't succeed here.
    NotStoreOwner,
    /// The store is on S3, or a computer keeps it, where no account is shared,
    /// so there is nothing to take back. The call can't succeed.
    NoAccountShared,
}

/// A synchronization request failed; its durable queue, if any, remains retryable.
#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    /// This call requires work that cannot yet advance.
    #[error("pending: {0:?}")]
    Pending(Box<crate::PendingRecord>),
    /// A local invariant or resource failed, classified without erasing its
    /// native cause. One failure delivered to several callers shares one cause.
    #[error("{failure:?}: {source}")]
    Failed {
        /// Durable local category.
        failure: crate::LocalFailure,
        /// Original failure retained by the initiating call.
        #[source]
        source: Arc<dyn std::error::Error + Send + Sync>,
    },
    /// A later step, such as a rollback or closing another owner, failed
    /// too; neither failure is hidden.
    #[error("{operation}; then: {cleanup}")]
    Cleanup {
        /// The original failure.
        operation: Box<SyncError>,
        /// The later failure, such as restoring the original state.
        #[source]
        cleanup: Box<SyncError>,
    },
    /// This call requires connected storage; durable work remains queued.
    #[error("storage is not connected")]
    NoStorage,
    /// The member whose account holds the store can't be removed, and their
    /// access can't move to another account (§10.1): OneDrive and CloudKit
    /// can't hand a store to another account, and coven doesn't use Dropbox's
    /// ownership transfer (bae-fm/coven#237).
    #[error("the store owner cannot be removed or leave the account that holds the store")]
    StoreOwner,
    /// The request or invitation is absent, expired, or no longer matches.
    #[error("invitation or join request is no longer current")]
    InvitationChanged,
    /// The requested journal row is not failed app work available for retry or discard.
    #[error("operation {0:?} is not pending")]
    NotPending(crate::OperationId),
    /// Administrative and snapshot publication wait for the retained reload (§11).
    #[error("snapshot reload {0:?} must finish before publishing entries or snapshots")]
    ReloadPending(crate::OperationId),
    /// Deleting stored files waits for this unfinished snapshot, whose
    /// journal still owns references no row holds (§17.10).
    #[error("snapshot {0:?} must finish before stored files are deleted")]
    SnapshotPending(crate::OperationId),
    /// Decoding persisted operation data failed; its cause remains available.
    #[error("invalid operation data: {0}")]
    OperationData(#[from] serde_json::Error),
    /// The sequence has no next slot: slot numbers are `u64`s, and the
    /// slot it would follow is the last one.
    #[error("the store sequence is exhausted")]
    SequenceExhausted,
    /// Storage refused or failed a request.
    #[error(transparent)]
    Storage(StorageError),
    /// The local database failed.
    #[error(transparent)]
    Database(DbError),
    /// Unlocking or keeping keys failed.
    #[error(transparent)]
    SecureStorage(KeyError),
    /// Making encrypted or signed bytes failed.
    #[error(transparent)]
    Crypto(CryptoError),
    /// The proposed entry violates its byte format.
    #[error(transparent)]
    Format(coven_format::Error),
    /// A required key has not arrived or the local key material conflicts.
    #[error(transparent)]
    Key(#[from] MaterialError),
    /// A required key's sealed copy has not arrived.
    #[error("key {key} is not available yet")]
    KeyUnavailable {
        /// The audience the key belongs to.
        audience: Audience,
        /// The missing key.
        key: KeyId,
    },
    /// The proposed change is already invalid in the author's applied view.
    #[error("administrative change rejected: {0:?}")]
    Rejected(OperationRejection),
    /// `confirm_device_cut_off` changed nothing, for this reason.
    #[error("the device cut-off was refused: {0:?}")]
    CutOffRefused(CutOffRefusal),
    /// A required object failed authentication or parsing.
    #[error(transparent)]
    Damaged(#[from] crate::DamagedObject),
    /// This device is not in the store, and won't be again: it or its member
    /// was removed, or a joined store read to the end of the sequence with its
    /// pair bound nowhere in its history, which means the admission that
    /// published it was refused. Syncing stops for good (§13.2, §14.1).
    #[error("this device is not in the store: {0:?}")]
    Removed(coven_database::Removal),
    /// Another copy uses this device's id, as this evidence shows. This copy
    /// sends nothing more; nothing is recorded, and `reset_device` is the
    /// app's option (§19.3).
    #[error("another copy uses this device's id: {0:?}")]
    DeviceIdInUse(crate::DeviceIdEvidence),
    /// Held signing credentials are no longer current for this stable id, or
    /// an object was fixed under credentials that are no longer current.
    /// Sending stops; it never re-signs an old object with newer keys (§14.1).
    #[error("member {member:?} has newer keys, written by {by:?}; held credentials cannot send")]
    MemberKeysReplaced {
        /// The stable member whose keys were replaced.
        member: coven_foundation::id_source::MemberId,
        /// The device that wrote the replacement, once this installation has
        /// applied it: none when the error came before, as an old restore code
        /// opening a store whose history it has not read.
        by: Option<crate::ReplacingDevice>,
    },
    /// This call needs a newer app schema or coven format (§18).
    #[error("an update is required: {0:?}")]
    UpdateRequired(crate::RequiredUpdate),
    /// A code can't be used for this call, as one naming another store.
    #[error(transparent)]
    Code(#[from] crate::CodeError),
    /// The call's runtime is shutting down and dropped its work (E15). A
    /// database call the blocking pool dropped unstarted changed nothing; a
    /// call that runs as its own task, as closing and replacing credentials
    /// do, may have stopped partway.
    #[error(transparent)]
    Shutdown(#[from] coven_foundation::task::Shutdown),
    /// The call's work panicked: a bug in coven, which the caller reports
    /// (E15). Its category is `LocalFailure::Bug`.
    #[error(transparent)]
    Bug(#[from] coven_foundation::task::Bug),
    /// The worker this call needs ended on a panic: the sync loop, a
    /// connection attempt, the upload worker or the account follower. The
    /// store's bug sink heard the bug as it happened, so the app shows this
    /// and doesn't report it again (E15). Its category is
    /// `LocalFailure::Bug`.
    #[error("{0}; it has stopped")]
    WorkerFailed(coven_foundation::task::Bug),
}

impl From<CutOffRefusal> for SyncError {
    fn from(refusal: CutOffRefusal) -> Self {
        Self::CutOffRefused(refusal)
    }
}

impl coven_foundation::task::CarriesBug for SyncError {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Bug(bug) => Some(bug),
            // An earlier bug, which the sink heard as it happened.
            Self::WorkerFailed(_) => None,
            Self::Database(error) => error.bug(),
            Self::SecureStorage(error) => error.bug(),
            Self::Storage(error) => error.bug(),
            Self::Cleanup { operation, cleanup } => operation.bug().or_else(|| cleanup.bug()),
            // The cause `into_shared` shares is the error itself.
            Self::Failed { source, .. } => {
                source.downcast_ref::<Self>().and_then(coven_foundation::task::CarriesBug::bug)
            }
            _ => None,
        }
    }
}

impl From<coven_foundation::task::TaskFailed> for SyncError {
    fn from(failed: coven_foundation::task::TaskFailed) -> Self {
        failed.into_error()
    }
}

impl From<coven_database::SqliteError> for SyncError {
    fn from(error: coven_database::SqliteError) -> Self {
        DbError::from(error).into()
    }
}

/// Sync's own writes keep their error: a database failure as itself, and
/// any other with a failed rollback or byte removal as a later step that
/// failed too (§4, Appendix C.3).
impl coven_database::WriteFailure for SyncError {
    fn with_rollback(self, rollback: coven_database::SqliteError) -> Self {
        match self {
            Self::Database(error) => Self::Database(error.with_rollback(rollback)),
            error => Self::cleanup(error, rollback.into()),
        }
    }

    fn with_cleanup(write: Self, failures: Vec<DbError>) -> Self {
        match write {
            Self::Database(error) => Self::Database(DbError::with_cleanup(error, failures)),
            error => failures
                .into_iter()
                .fold(error, |error, failure| Self::cleanup(error, failure.into())),
        }
    }
}

impl From<DbError> for SyncError {
    fn from(error: DbError) -> Self {
        match error {
            // The database refusing sync's own requests against changed state
            // is not a database failure an app can act on.
            error @ DbError::OperationChanged(_) => {
                Self::Failed { failure: crate::LocalFailure::Database, source: Arc::new(error) }
            }
            // Coven broke its own rule: a bug, as a panic is.
            error @ DbError::Invariant { .. } => {
                Self::Failed { failure: crate::LocalFailure::Bug, source: Arc::new(error) }
            }
            // A snapshot's write evidence names a key this device lacks.
            DbError::Snapshot(coven_database::SnapshotError::KeyUnavailable { audience, key }) => {
                Self::KeyUnavailable { audience, key }
            }
            // Nothing in storage is damaged and the database did not fail: an
            // app that declares the table applies what this one can't (§18.3).
            DbError::UndeclaredTable { table } => {
                Self::UpdateRequired(crate::RequiredUpdate::SyncedTable { table })
            }
            // A load of no stored object, as a rebuilt circle's install is:
            // the failure is the database's own, whichever snapshot it met it
            // reading (§19.1).
            DbError::Snapshot(coven_database::SnapshotError::Body { error, .. }) => (*error).into(),
            // The process is ending the call; the database did not fail.
            DbError::Shutdown(shutdown) => Self::Shutdown(shutdown),
            DbError::Bug(bug) => Self::Bug(bug),
            DbError::StagingCleanup { operation, cleanup } => {
                Self::cleanup((*operation).into(), (*cleanup).into())
            }
            error => Self::Database(error),
        }
    }
}

impl SyncError {
    /// `member`'s keys were replaced: the applied `state` binds a pair other
    /// than the one the caller holds, and names the device that wrote it.
    /// Every member's binding is written by a registered device, which the
    /// state keeps after removal; a state without one is a bug.
    pub fn keys_replaced(state: &StoreState, member: MemberId) -> Self {
        let writer = state.members.get(&member).and_then(|bound| {
            let device = state.devices.get(&bound.keys_by)?;
            Some(crate::ReplacingDevice {
                device: crate::NamedDevice { id: bound.keys_by, name: device.name.clone() },
                member: device.member,
            })
        });
        match writer {
            Some(by) => Self::MemberKeysReplaced { member, by: Some(by) },
            None => Self::Bug(coven_foundation::task::Bug::new(
                "name the device that replaced a member's keys",
                "a member's keys are written by a device the state keeps",
            )),
        }
    }

    /// `operation` failed, and a later step (a rollback, closing another
    /// owner) failed too; neither failure is hidden.
    pub fn cleanup(operation: SyncError, cleanup: SyncError) -> Self {
        Self::Cleanup { operation: Box::new(operation), cleanup: Box::new(cleanup) }
    }

    /// How `operation` and `cleanup`, a later step that runs whether or not
    /// `operation` failed, ended: `operation`'s value when both succeeded,
    /// and otherwise what failed.
    pub fn after_cleanup<T>(
        operation: Result<T, SyncError>,
        cleanup: Result<(), SyncError>,
    ) -> Result<T, SyncError> {
        match (operation, cleanup) {
            (operation, Ok(())) => operation,
            (Ok(_), Err(cleanup)) => Err(cleanup),
            (Err(operation), Err(cleanup)) => Err(Self::cleanup(operation, cleanup)),
        }
    }

    /// The durable reason for a failed request, without losing its typed cause here.
    /// Every variant is matched by name, so a new one is classified here.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn pending_reason(&self, provider: coven_storage::CloudProvider) -> crate::PendingReason {
        use crate::PendingReason;
        let error = self;
        match error {
            SyncError::Pending(record) => record.reason.clone(),
            SyncError::Storage(error) => PendingReason::Storage {
                provider,
                failure: error.failure(),
                answered: error.answered(),
            },
            SyncError::Damaged(object) => PendingReason::Refused(object.failure.clone()),
            SyncError::UpdateRequired(update) => PendingReason::UpdateRequired(update.clone()),
            SyncError::Removed(removal) => PendingReason::Removed(*removal),
            SyncError::MemberKeysReplaced { member, by } => {
                PendingReason::MemberKeysReplaced { member: *member, by: by.clone() }
            }
            SyncError::KeyUnavailable { audience, key } => PendingReason::KeyUnavailable {
                audience: audience.clone(),
                key: *key,
                holders: None,
            },
            SyncError::Rejected(reason) => PendingReason::Rejected(reason.clone()),
            SyncError::Cleanup { operation, cleanup } => PendingReason::Cleanup {
                operation: Box::new(operation.pending_reason(provider)),
                cleanup: Box::new(cleanup.pending_reason(provider)),
            },
            SyncError::Failed { .. }
            | SyncError::NoStorage
            | SyncError::StoreOwner
            | SyncError::InvitationChanged
            | SyncError::CutOffRefused(_)
            | SyncError::NotPending(_)
            | SyncError::ReloadPending(_)
            | SyncError::SnapshotPending(_)
            | SyncError::OperationData(_)
            | SyncError::SequenceExhausted
            | SyncError::Database(_)
            | SyncError::SecureStorage(_)
            | SyncError::Crypto(_)
            | SyncError::Format(_)
            | SyncError::Key(_)
            | SyncError::DeviceIdInUse(_)
            | SyncError::Code(_)
            | SyncError::Shutdown(_)
            | SyncError::Bug(_)
            | SyncError::WorkerFailed(_) => PendingReason::Failed(error.local_failure()),
        }
    }

    /// This error, from reading the object at `path`: an answer that the
    /// object isn't there keeps the path, which `audience_failure` reads. It
    /// stays the same storage failure for every other caller. A read that also
    /// failed to clean up is no plain absence, and keeps no path.
    pub fn absent_at(self, path: &ObjectPath) -> Self {
        match self {
            Self::Storage(error) if error.own_failure() == Some(StorageFailure::NotFound) => {
                Self::Storage(
                    StorageFailure::NotFound.with_source(Absent { path: path.clone(), error }),
                )
            }
            Self::Cleanup { operation, cleanup } => {
                Self::Cleanup { operation: Box::new(operation.absent_at(path)), cleanup }
            }
            error => error,
        }
    }

    /// Whether this is the failure of the object at `path` itself: it is
    /// damaged, or `absent_at` found it absent.
    pub fn names_object(&self, path: &str) -> bool {
        match self {
            Self::Damaged(object) => object.path == path,
            Self::Storage(error) => absent(error).is_some_and(|named| named.as_str() == path),
            _ => false,
        }
    }

    /// Why a load or rebuild of one audience failed, when the failure is that
    /// audience's alone to keep: a key this device lacks, a missing object or
    /// a refused one (§18.3). `None` for a failure that each other step of a
    /// pass would meet, such as storage that can't be reached, a full disk, a
    /// cancelled pass, a bug or a cut-off of this device: it ends the pass.
    /// Every variant is matched by name, so a new one is classified here.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn audience_failure(&self) -> Option<crate::PendingReason> {
        use crate::PendingReason;
        match self {
            Self::KeyUnavailable { audience, key } => Some(PendingReason::KeyUnavailable {
                audience: audience.clone(),
                key: *key,
                holders: None,
            }),
            Self::Damaged(object) => Some(PendingReason::Refused(object.failure.clone())),
            Self::Storage(error) => {
                absent(error).map(|path| PendingReason::Missing { path: path.clone() })
            }
            Self::Pending(_)
            | Self::Failed { .. }
            | Self::Cleanup { .. }
            | Self::NoStorage
            | Self::StoreOwner
            | Self::InvitationChanged
            | Self::NotPending(_)
            | Self::ReloadPending(_)
            | Self::SnapshotPending(_)
            | Self::OperationData(_)
            | Self::SequenceExhausted
            | Self::Database(_)
            | Self::SecureStorage(_)
            | Self::Crypto(_)
            | Self::Format(_)
            | Self::Key(_)
            | Self::Rejected(_)
            | Self::CutOffRefused(_)
            | Self::Removed(_)
            | Self::DeviceIdInUse(_)
            | Self::MemberKeysReplaced { .. }
            | Self::UpdateRequired(_)
            | Self::Code(_)
            | Self::Shutdown(_)
            | Self::Bug(_)
            | Self::WorkerFailed(_) => None,
        }
    }

    /// A local file, directory or store-lock failure, retaining its cause.
    pub fn disk(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Failed { failure: crate::LocalFailure::of_disk(&error), source: Arc::new(error) }
    }

    /// The local category recorded for a failure that names no other condition.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn local_failure(&self) -> crate::LocalFailure {
        match self {
            Self::Failed { failure, .. } => *failure,
            Self::Database(error) => crate::LocalFailure::of_database(error),
            Self::SecureStorage(_) => crate::LocalFailure::KeyCustody,
            Self::Crypto(_) | Self::Key(_) => crate::LocalFailure::Crypto,
            Self::Cleanup { operation, .. } => operation.local_failure(),
            Self::Pending(_)
            | Self::NoStorage
            | Self::StoreOwner
            | Self::InvitationChanged
            | Self::NotPending(_)
            | Self::ReloadPending(_)
            | Self::SnapshotPending(_)
            | Self::OperationData(_)
            | Self::SequenceExhausted
            | Self::Storage(_)
            | Self::Format(_)
            | Self::KeyUnavailable { .. }
            | Self::Rejected(_)
            | Self::CutOffRefused(_)
            | Self::Damaged(_)
            | Self::Removed(_)
            | Self::DeviceIdInUse(_)
            | Self::MemberKeysReplaced { .. }
            | Self::UpdateRequired(_)
            | Self::Code(_) => crate::LocalFailure::Operation,
            Self::Shutdown(_) => crate::LocalFailure::Shutdown,
            Self::Bug(_) | Self::WorkerFailed(_) => crate::LocalFailure::Bug,
        }
    }

    /// A local database, disk or custody failure that can clear by itself,
    /// such as a locked keychain or a failed disk write (E5), or the runtime
    /// shutting down, which the next process clears (E15). It fails only
    /// this attempt and says nothing about the slot being applied (§19.1).
    pub fn local_failure_clears_by_itself(&self) -> bool {
        matches!(
            self,
            Self::Database(_)
                | Self::SecureStorage(_)
                | Self::Failed { .. }
                | Self::Shutdown(_)
                | Self::Bug(_)
                | Self::WorkerFailed(_)
        ) && crate::PendingReason::Failed(self.local_failure()).clears()
            == Some(crate::pending::Clears::ByItself)
    }

    /// The error a pending record keeps as its cause, the one `into_shared`
    /// shares: a local failure's source, any other error itself.
    pub fn cause(&self) -> &(dyn std::error::Error + 'static) {
        match self {
            Self::Failed { source, .. } => source.as_ref(),
            error => error,
        }
    }

    /// The local category and one shared cause, for a status and a waiting
    /// caller failed by the same error.
    pub fn into_shared(self) -> (crate::LocalFailure, Arc<dyn std::error::Error + Send + Sync>) {
        match self {
            Self::Failed { failure, source } => (failure, source),
            error => (error.local_failure(), Arc::new(error)),
        }
    }
}

/// The object a read found absent, as the cause of its `NotFound`.
#[derive(Debug, thiserror::Error)]
#[error("storage has no object at {}: {error}", .path.as_str())]
struct Absent {
    path: ObjectPath,
    #[source]
    error: StorageError,
}

/// The path of the object `error` says is absent, when `absent_at` named it.
fn absent(error: &StorageError) -> Option<&ObjectPath> {
    match error {
        StorageError::Caused { source, .. } => {
            source.downcast_ref::<Absent>().map(|absent| &absent.path)
        }
        StorageError::Failure(_)
        | StorageError::Provider { .. }
        | StorageError::Cleanup { .. }
        | StorageError::Bug(_) => None,
    }
}

impl From<StorageError> for SyncError {
    fn from(error: StorageError) -> Self {
        if let StorageFailure::Stopped(stop) = error.failure() {
            return stop.into();
        }
        match error {
            StorageError::Bug(bug) => Self::Bug(bug),
            error => Self::Storage(error),
        }
    }
}

/// The computer that keeps the store told this device that it stopped: the
/// same stop as one that a slot applies (§14.1).
impl From<ComputerStop> for SyncError {
    fn from(stop: ComputerStop) -> Self {
        match stop.kind {
            ComputerStopKind::DeviceRemoved => Self::Removed(Removal::Device),
            ComputerStopKind::MemberRemoved => Self::Removed(Removal::Member),
            ComputerStopKind::DeviceReplaced => {
                Self::DeviceIdInUse(crate::DeviceIdEvidence::Replaced)
            }
            ComputerStopKind::MemberKeysReplaced { member } => {
                Self::MemberKeysReplaced { member, by: None }
            }
        }
    }
}

impl From<KeyError> for SyncError {
    fn from(error: KeyError) -> Self {
        match error {
            KeyError::Bug(bug) => Self::Bug(bug),
            error => Self::SecureStorage(error),
        }
    }
}

impl From<FileError> for SyncError {
    fn from(error: FileError) -> Self {
        match error {
            FileError::Bug(bug) => Self::Bug(bug),
            error => Self::disk(error),
        }
    }
}

impl From<ObservationError> for SyncError {
    fn from(error: ObservationError) -> Self {
        Self::disk(error)
    }
}

impl From<coven_foundation::files::WriterError> for SyncError {
    fn from(error: coven_foundation::files::WriterError) -> Self {
        match error {
            coven_foundation::files::WriterError::Lock(error) => error.into(),
            coven_foundation::files::WriterError::File(error) => error.into(),
        }
    }
}

impl From<StoreLockError> for SyncError {
    fn from(error: StoreLockError) -> Self {
        match error {
            StoreLockError::Bug(bug) => Self::Bug(bug),
            error => Self::disk(error),
        }
    }
}

/// A sync step stopped as a whole (E5).
#[derive(Clone, Debug, thiserror::Error)]
pub enum SyncFailure {
    /// A schema or stored object format is newer than this implementation.
    #[error("an update is required")]
    UpdateRequired(crate::RequiredUpdate),
    /// This device is not in the store (§13.2, §14.1).
    #[error("this device is not in the store: {0:?}")]
    Removed(coven_database::Removal),
    /// Another copy uses this device's id; this copy sends nothing more (§19.3).
    #[error("another copy uses this device's id: {0:?}")]
    DeviceIdInUse(crate::DeviceIdEvidence),
    /// This member's keys were replaced with a pair this device doesn't hold,
    /// as the computer that keeps the store told it (§12.3).
    #[error("this member's keys were replaced with a pair this device does not hold")]
    MemberKeysReplaced {
        /// The member whose held keys were replaced.
        member: MemberId,
        /// The device that wrote the replacement, where this installation has
        /// applied it.
        by: Option<crate::ReplacingDevice>,
    },
    /// The provider refused or failed a request.
    #[error("storage failed: {0}")]
    Storage(#[source] Arc<StorageError>),
    /// The pass finished, but this work of coven's own failed its last
    /// attempt; it retries under backoff (E5). The record carries the cause
    /// it keeps, and the text names it.
    #[error("coven's own work failed its last attempt: {0}")]
    Operation(Box<crate::PendingRecord>),
    /// The pass finished, but it couldn't load or rebuild this audience: a key
    /// is missing, or an object is missing or refused (§18.3).
    #[error("this device could not load an audience's data: {0}")]
    Audience(Box<crate::PendingRecord>),
    /// Any other failure, retaining its typed cause.
    #[error("sync failed: {0}")]
    Other(#[source] Arc<dyn std::error::Error + Send + Sync>),
}

impl From<OperationRejection> for SyncError {
    fn from(reason: OperationRejection) -> Self {
        match reason {
            OperationRejection::StoreOwner => Self::StoreOwner,
            reason => Self::Rejected(reason),
        }
    }
}

impl From<StorageFailure> for SyncError {
    fn from(failure: StorageFailure) -> Self {
        Self::Storage(failure.into())
    }
}

impl From<SyncError> for SyncFailure {
    fn from(error: SyncError) -> Self {
        match error {
            SyncError::Removed(removal) => Self::Removed(removal),
            SyncError::DeviceIdInUse(evidence) => Self::DeviceIdInUse(evidence),
            SyncError::MemberKeysReplaced { member, by } => Self::MemberKeysReplaced { member, by },
            SyncError::UpdateRequired(update) => Self::UpdateRequired(update),
            SyncError::Storage(error) => Self::Storage(Arc::new(error)),
            error => Self::Other(Arc::new(error)),
        }
    }
}

impl From<coven_format::Error> for SyncError {
    fn from(error: coven_format::Error) -> Self {
        match required_format(&error) {
            Some(update) => Self::UpdateRequired(update),
            None => Self::Format(error),
        }
    }
}

impl From<CryptoError> for SyncError {
    fn from(error: CryptoError) -> Self {
        Self::Crypto(error)
    }
}

/// An object whose checks failed (§19.1).
#[derive(Clone, Debug, thiserror::Error)]
#[error("damaged object at {path}: {failure}")]
pub struct DamagedObject {
    /// The exact path read from storage.
    pub path: String,
    /// The failed check and its cause.
    #[source]
    pub failure: crate::Refusal,
}

pub(crate) fn required_format(
    error: &(dyn std::error::Error + 'static),
) -> Option<crate::RequiredUpdate> {
    let version = match error.downcast_ref::<coven_format::Error>() {
        Some(coven_format::Error::UnsupportedVersion(version)) => Some(*version),
        _ => None,
    }?;
    (version > coven_format::FORMAT_VERSION)
        .then_some(crate::RequiredUpdate::CovenFormat { version })
}

/// Older unsupported formats are damaged inputs; only newer ones require an update.
pub(crate) fn newer_format(error: &(dyn std::error::Error + 'static)) -> bool {
    required_format(error).is_some()
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;
