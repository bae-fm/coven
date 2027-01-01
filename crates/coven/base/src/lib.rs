//! What coven's handle and builder share: the storage connections and setup,
//! the errors, the read-only handle, the app's writes and deleting a store.

use coven_crypto::custody::IdentityError;
use coven_crypto::custody::KeyError;
use coven_crypto::CryptoError;
use coven_crypto::MemberIdentity;
use coven_crypto::MemberPublicKeys;
use coven_crypto::SecretText;
use coven_crypto::StoreKeyring;
use coven_database::CompiledStatement;
use coven_database::CovenSchemaError;
use coven_database::DbError;
use coven_database::FileRef;
use coven_database::HostTableRows;
use coven_database::LostValue;
use coven_database::MigrationError;
use coven_database::MoveFile;
use coven_database::MoveId;
use coven_database::Params;
use coven_database::PendingRead;
use coven_database::Place;
use coven_database::PreparedDeviceOnly;
use coven_database::PreparedPin;
use coven_database::PreparedUserFile;
use coven_database::Row;
use coven_database::SqlRead;
use coven_database::SqlReadContext;
use coven_database::SqlWrite;
use coven_database::SqliteError;
use coven_database::SqliteResult;
use coven_database::SqliteSettingsInEffect;
use coven_database::StagedFiles;
use coven_database::UserFile;
use coven_database::WriteFailure;
use coven_format::admin::MemberRole;
#[cfg(test)]
use coven_format::admin::StoreChange;
use coven_foundation::clock::ClockRef;
#[cfg(test)]
#[cfg(feature = "dev-tools")]
use coven_foundation::clock::SystemClock;
use coven_foundation::files::FileError;
use coven_foundation::files::FileLease;
use coven_foundation::files::SettingsError;
use coven_foundation::files::StoreDir;
use coven_foundation::files::StoreLockError;
use coven_foundation::id_source::CircleId;
use coven_foundation::id_source::DeviceId;
use coven_foundation::id_source::FileId;
use coven_foundation::id_source::IdSourceRef;
use coven_foundation::id_source::InviteId;
use coven_foundation::id_source::MemberId;
use coven_foundation::id_source::ObjectId;
use coven_foundation::id_source::StoreId;
#[cfg(test)]
#[cfg(feature = "dev-tools")]
use coven_foundation::id_source::UuidIds;
use coven_foundation::network_watch::NetworkWatchError;
use coven_foundation::progress::Progress;
#[cfg(test)]
use coven_foundation::sharing::SharingRefusal;
use coven_foundation::task;
use coven_merge::Audience;
#[cfg(test)]
use coven_merge::Slot;
use coven_storage::providers::OAuthError;
use coven_storage::CloudProvider;
use coven_storage::OAuthAccess;
use coven_storage::ObjectPath;
use coven_storage::ProviderSignOut;
use coven_storage::S3Credentials;
#[cfg(test)]
#[cfg(feature = "dev-tools")]
use coven_storage::S3Profile;
#[cfg(test)]
#[cfg(feature = "dev-tools")]
use coven_storage::S3ProfileName;
use coven_storage::StorageCheckError;
use coven_storage::StorageConfig;
use coven_storage::StorageError;
use coven_storage::StorageFailure;
use coven_sync::AddDevice;
use coven_sync::AddDeviceId;
use coven_sync::AddDeviceRequest;
#[cfg(test)]
use coven_sync::ChangeOutcome;
use coven_sync::FileReadError;
use coven_sync::FileStream;
use coven_sync::InviteAccess;
use coven_sync::InviteLifetime;
use coven_sync::JoinRequest;
#[cfg(test)]
use coven_sync::LastPass;
#[cfg(test)]
use coven_sync::NamedDevice;
use coven_sync::OperationError;
use coven_sync::OperationId;
#[cfg(test)]
use coven_sync::OperationKind;
use coven_sync::PendingReason;
#[cfg(test)]
use coven_sync::PendingRecord;
#[cfg(test)]
use coven_sync::PendingSubject;
#[cfg(test)]
use coven_sync::RecordedInvite;
#[cfg(test)]
use coven_sync::RecordedInviteStage;
#[cfg(test)]
use coven_sync::RecordedJoiner;
#[cfg(test)]
use coven_sync::Removal;
#[cfg(test)]
use coven_sync::ReplacingDevice;
use coven_sync::RequiredUpdate;
#[cfg(test)]
use coven_sync::StorageSetupOutcome;
use coven_sync::SyncError;
#[cfg(test)]
use coven_sync::SyncFailure;

mod authentication;
mod coven_error;
mod coven_write;
mod deletion;
mod error;
mod member_write;
mod read_handle;
mod storage;

#[cfg(any(test, feature = "test-utils"))]
mod readable_objects;

#[cfg(feature = "dev-tools")]
mod dev_tools;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_support;

pub use authentication::{check_provider, label_location};
pub use coven_error::{CovenError, CovenResult};
pub use coven_write::CovenWrite;
pub use deletion::{delete, finish_deletion};
#[cfg(feature = "dev-tools")]
pub use dev_tools::empty_s3_bucket;
pub use error::{
    reported_stop, setup_error, unlock_error, ReadOnlyOpenError, ServingError, StorageSetupError,
    StoreCreationError, StoreDeletionError, StoreKeyUnlockError, UseAccessKeyError,
};
pub use member_write::MemberWrite;
pub use read_handle::CovenReadHandle;
#[cfg(any(test, feature = "test-utils"))]
pub use readable_objects::{
    finish_operation, make_readable_objects, record_change, record_connected_storage,
    record_invite, record_last_pass, record_pending, refuse_invite,
};
pub use storage::{
    access_change, member_access, record_opened, settle_opened, settle_opened_folders,
    AccessKeyUsed, ConnectedStorage, GuidedAccessKey, NoPublications, OpenedFolders,
    SetupCancellation, SetupProgress, StorageConnections, StorageSetup, StorageSetupStep,
    StoreKeyState,
};
#[cfg(any(test, feature = "test-utils"))]
pub use storage::{refused, SetupHook, SetupStop};
