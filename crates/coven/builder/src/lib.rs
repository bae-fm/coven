//! Creating, opening, restoring and joining a store, and this app's stores on
//! this device.

use coven_base::access_change;
use coven_base::check_provider;
use coven_base::finish_deletion;
use coven_base::label_location;
use coven_base::member_access;
use coven_base::record_opened;
use coven_base::settle_opened;
use coven_base::settle_opened_folders;
#[cfg(test)]
use coven_base::AccessKeyUsed;
use coven_base::CovenError;
use coven_base::CovenReadHandle;
use coven_base::CovenResult;
#[cfg(test)]
use coven_base::CovenWrite;
use coven_base::MemberWrite;
use coven_base::NoPublications;
use coven_base::OpenedFolders;
use coven_base::ReadOnlyOpenError;
#[cfg(test)]
use coven_base::SetupCancellation;
use coven_base::StorageConnections;
#[cfg(test)]
use coven_base::StorageSetup;
#[cfg(test)]
use coven_base::StorageSetupError;
#[cfg(test)]
use coven_base::StorageSetupStep;
use coven_base::StoreCreationError;
use coven_base::StoreDeletionError;
#[cfg(test)]
use coven_base::StoreKeyState;
#[cfg(test)]
use coven_base::StoreKeyUnlockError;
#[cfg(test)]
use coven_base::UseAccessKeyError;
#[cfg(any(test, feature = "test-utils"))]
use coven_crypto::custody::Custody;
use coven_crypto::custody::IdentityError;
use coven_crypto::custody::KeyError;
use coven_crypto::ConfirmationNumber;
use coven_crypto::MemberIdentity;
#[cfg(test)]
use coven_crypto::MemberKeys;
#[cfg(test)]
use coven_crypto::MemberPublicKeys;
#[cfg(test)]
use coven_crypto::SecretBytes;
use coven_crypto::SecretText;
use coven_crypto::StoreKeyring;
#[cfg(test)]
use coven_database::params;
#[cfg(test)]
use coven_database::prepare_user_file;
use coven_database::types;
#[cfg(test)]
use coven_database::AutoVacuum;
use coven_database::BulkSqlContext;
#[cfg(test)]
use coven_database::CacheSize;
#[cfg(test)]
use coven_database::ChangeSource;
#[cfg(test)]
use coven_database::CheckpointMode;
use coven_database::CommitSql;
use coven_database::DbError;
use coven_database::Determinism;
#[cfg(test)]
use coven_database::FileColumn;
#[cfg(test)]
use coven_database::FilePlace;
#[cfg(test)]
use coven_database::FileRef;
#[cfg(test)]
use coven_database::FileSource;
use coven_database::FunctionArguments;
#[cfg(test)]
use coven_database::IncrementalVacuum;
use coven_database::Joining;
use coven_database::JoiningWrite;
#[cfg(test)]
use coven_database::LiveQuery;
#[cfg(test)]
use coven_database::LocalBytes;
#[cfg(test)]
use coven_database::Lost;
use coven_database::Migration;
#[cfg(test)]
use coven_database::MoveId;
#[cfg(test)]
use coven_database::NamespaceBytes;
#[cfg(test)]
use coven_database::OldWrites;
#[cfg(test)]
use coven_database::PageSize;
#[cfg(test)]
use coven_database::Place;
#[cfg(test)]
use coven_database::Provenance;
#[cfg(test)]
use coven_database::ReconfigurableLiveQuery;
#[cfg(test)]
use coven_database::RowIdentity;
#[cfg(test)]
use coven_database::RowKey;
#[cfg(test)]
use coven_database::SqliteError;
use coven_database::SqliteResult;
use coven_database::SqliteSettings;
#[cfg(test)]
use coven_database::SqliteSettingsInEffect;
use coven_database::SyncedTable;
use coven_database::TemporaryDirectoryError;
#[cfg(test)]
use coven_database::TransferChange;
#[cfg(test)]
use coven_database::TransferEnd;
#[cfg(test)]
use coven_database::TransferProgress;
#[cfg(test)]
use coven_database::TransferWatch;
use coven_database::UnsentWork;
#[cfg(test)]
use coven_database::WalAutocheckpoint;
#[cfg(test)]
use coven_database::WalCheckpoint;
#[cfg(test)]
use coven_database::WriteFailure;
#[cfg(test)]
use coven_format::admin::MemberRole;
#[cfg(test)]
use coven_foundation::clock::Clock;
use coven_foundation::clock::ClockRef;
use coven_foundation::clock::SystemClock;
#[cfg(test)]
use coven_foundation::files::path_text;
#[cfg(test)]
use coven_foundation::files::CopyPathError;
#[cfg(test)]
use coven_foundation::files::DeviceReset;
#[cfg(any(test, feature = "test-utils"))]
use coven_foundation::files::DirectoryCreationError;
use coven_foundation::files::FileError;
#[cfg(test)]
use coven_foundation::files::FileLease;
#[cfg(target_vendor = "apple")]
use coven_foundation::files::FileProtection;
#[cfg(all(target_vendor = "apple", test))]
use coven_foundation::files::ProtectionSupport;
#[cfg(test)]
use coven_foundation::files::RelativePath;
use coven_foundation::files::SettingsError;
use coven_foundation::files::StoreDir;
use coven_foundation::files::StoreLockError;
use coven_foundation::id_source::CircleId;
use coven_foundation::id_source::DeviceId;
#[cfg(test)]
use coven_foundation::id_source::FileId;
#[cfg(any(test, feature = "test-utils"))]
use coven_foundation::id_source::IdSource;
use coven_foundation::id_source::IdSourceRef;
#[cfg(test)]
use coven_foundation::id_source::InviteId;
use coven_foundation::id_source::KeyId;
use coven_foundation::id_source::MemberId;
#[cfg(test)]
use coven_foundation::id_source::ObjectId;
use coven_foundation::id_source::StoreId;
use coven_foundation::id_source::UuidIds;
use coven_foundation::task;
use coven_handle::CovenHandle;
#[cfg(test)]
use coven_handle::IfUnsent;
#[cfg(test)]
use coven_merge::Audience;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
use coven_storage::providers::DesktopOAuthPresenter;
#[cfg(test)]
use coven_storage::providers::DropboxClients;
use coven_storage::providers::OAuthClients;
use coven_storage::providers::OAuthError;
use coven_storage::providers::OAuthPresenter;
#[cfg(test)]
use coven_storage::providers::ProviderResponse;
#[cfg(test)]
use coven_storage::providers::StorageFolder;
use coven_storage::CloudProvider;
#[cfg(test)]
use coven_storage::DropboxAccess;
#[cfg(test)]
use coven_storage::DropboxLocation;
use coven_storage::OAuthAccess;
#[cfg(test)]
use coven_storage::ObjectPrefix;
#[cfg(test)]
use coven_storage::S3BucketVersioning;
use coven_storage::S3Credentials;
#[cfg(test)]
use coven_storage::S3ProfileName;
#[cfg(test)]
use coven_storage::StorageCheck;
#[cfg(test)]
use coven_storage::StorageCheckError;
use coven_storage::StorageConfig;
use coven_storage::StorageError;
#[cfg(test)]
use coven_storage::StoredObject;
#[cfg(test)]
use coven_sync::decode_code_info;
#[cfg(test)]
use coven_sync::AddDevice;
#[cfg(test)]
use coven_sync::AddDeviceEnd;
#[cfg(test)]
use coven_sync::AddDeviceId;
#[cfg(test)]
use coven_sync::AddDeviceRequest;
#[cfg(test)]
use coven_sync::AddDeviceStatus;
#[cfg(test)]
use coven_sync::ChangeOutcome;
use coven_sync::CodeError;
#[cfg(test)]
use coven_sync::CodeInfo;
use coven_sync::CodeMetadata;
#[cfg(test)]
use coven_sync::DeviceIdEvidence;
#[cfg(test)]
use coven_sync::DeviceOnlyError;
#[cfg(test)]
use coven_sync::DeviceOnlyStep;
#[cfg(test)]
use coven_sync::DeviceState;
#[cfg(test)]
use coven_sync::DrainOutcome;
#[cfg(test)]
use coven_sync::FileReadError;
#[cfg(test)]
use coven_sync::FileSourceFailure;
#[cfg(test)]
use coven_sync::FileStatus;
#[cfg(test)]
use coven_sync::FreshChangeOutcome;
#[cfg(test)]
use coven_sync::Invite;
#[cfg(test)]
use coven_sync::InviteAccess;
#[cfg(test)]
use coven_sync::InviteAdmits;
use coven_sync::InviteInfo;
#[cfg(test)]
use coven_sync::InviteLifetime;
#[cfg(test)]
use coven_sync::InviteStage;
#[cfg(test)]
use coven_sync::JoinRequest;
#[cfg(test)]
use coven_sync::Joiner;
#[cfg(test)]
use coven_sync::LastPass;
#[cfg(test)]
use coven_sync::MemberInfo;
#[cfg(test)]
use coven_sync::OperationError;
#[cfg(test)]
use coven_sync::OperationId;
#[cfg(test)]
use coven_sync::OperationKind;
#[cfg(test)]
use coven_sync::PassFailure;
#[cfg(test)]
use coven_sync::PendingReason;
#[cfg(test)]
use coven_sync::PendingSubject;
#[cfg(test)]
use coven_sync::Refusal;
#[cfg(test)]
use coven_sync::Removal;
#[cfg(test)]
use coven_sync::RequiredUpdate;
#[cfg(test)]
use coven_sync::ResetReason;
#[cfg(test)]
use coven_sync::Retry;
#[cfg(test)]
use coven_sync::RetryAnswer;
#[cfg(test)]
use coven_sync::RetryEffect;
#[cfg(test)]
use coven_sync::RetryOutcome;
#[cfg(test)]
use coven_sync::StatusFailure;
#[cfg(test)]
use coven_sync::StorageSetupOutcome;
#[cfg(test)]
use coven_sync::SyncActivity;
#[cfg(test)]
use coven_sync::SyncCause;
use coven_sync::SyncError;
#[cfg(test)]
use coven_sync::SyncFailure;
use coven_sync::SyncOftenGuard;
#[cfg(test)]
use coven_sync::SyncState;
use coven_sync::SyncStatus;
#[cfg(test)]
use coven_sync::SyncWait;
use coven_sync::TransferLimits;
#[cfg(test)]
use coven_sync::UndoCause;
#[cfg(test)]
use coven_sync::UploadPhase;
#[cfg(test)]
use coven_sync::UploadWait;

mod builder;
mod coven;
mod saved_restore;

pub use builder::{
    join_with_invite, join_with_pairing, restore_from_code, restore_from_saved_code,
    BootstrapError, BootstrapStatus, CovenBuilder, JoinControl,
};
pub use coven::{ClosedSyncStatus, Coven, ListedStore, StoreInfo, StoreListError, Unfinished};
#[cfg(any(test, feature = "test-utils"))]
pub use coven::{
    InstallationCopy, InstallationCopyError, TestStoreCreation, TestStoreError, TestStoreTemplate,
};
pub use saved_restore::{SavedRestoreCode, SavedRestoreEntry};

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
