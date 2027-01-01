//! The open store's handle: the app's calls on a store, delegated to its
//! database, custody, operation and file owners.

use coven_base::delete;
use coven_base::AccessKeyUsed;
use coven_base::ConnectedStorage;
use coven_base::CovenError;
use coven_base::CovenResult;
use coven_base::CovenWrite;
use coven_base::GuidedAccessKey;
use coven_base::ServingError;
use coven_base::SetupCancellation;
#[cfg(any(test, feature = "test-utils"))]
use coven_base::SetupHook;
use coven_base::SetupProgress;
use coven_base::StorageConnections;
use coven_base::StorageSetup;
use coven_base::StorageSetupError;
use coven_base::StorageSetupStep;
use coven_base::StoreDeletionError;
use coven_base::StoreKeyState;
use coven_base::StoreKeyUnlockError;
use coven_base::UseAccessKeyError;
use coven_crypto::custody::KeyError;
use coven_crypto::MemberPublicKeys;
use coven_crypto::SecretText;
#[cfg(any(test, feature = "test-utils"))]
use coven_database::test_utils::StatementLog;
#[cfg(any(test, feature = "test-utils"))]
use coven_database::test_utils::WorkCounter;
use coven_database::types;
use coven_database::BulkSqlContext;
use coven_database::CheckpointMode;
use coven_database::DbError;
use coven_database::FileRef;
use coven_database::HostTableRows;
use coven_database::IncrementalVacuum;
use coven_database::LiveQuery;
use coven_database::LocalBytes;
use coven_database::LostValue;
use coven_database::PassProgressWatch;
use coven_database::PendingRead;
use coven_database::PreparedDeviceOnly;
use coven_database::PreparedPin;
use coven_database::ReconfigurableLiveQuery;
use coven_database::SqlReadContext;
use coven_database::SqliteSettingsInEffect;
use coven_database::StagedFiles;
use coven_database::TransferWatch;
use coven_database::UnsentWork;
use coven_database::UserFile;
use coven_database::WalCheckpoint;
use coven_database::WriteBatch;
use coven_database::WriteFailure;
use coven_format::admin::MemberRole;
use coven_foundation::files::DeviceReset;
use coven_foundation::files::FileLease;
use coven_foundation::files::RelativePath;
use coven_foundation::files::StoreDir;
use coven_foundation::id_source::CircleId;
use coven_foundation::id_source::DeviceId;
use coven_foundation::id_source::FileId;
use coven_foundation::id_source::InviteId;
use coven_foundation::id_source::MemberId;
use coven_foundation::id_source::StoreId;
use coven_foundation::progress::Progress;
use coven_foundation::task;
use coven_merge::Audience;
use coven_storage::providers::StorageFolder;
use coven_storage::OAuthAccess;
use coven_storage::ProviderSignOut;
use coven_storage::S3Credentials;
use coven_storage::S3Detection;
use coven_storage::Serving;
use coven_storage::ServingOptions;
use coven_storage::StorageConfig;
use coven_sync::AddDevice;
use coven_sync::AddDeviceId;
use coven_sync::AddDeviceRequest;
use coven_sync::AddDeviceStatus;
use coven_sync::Circle;
use coven_sync::CircleMemberInfo;
use coven_sync::DeviceOnlyError;
use coven_sync::DeviceOnlyStep;
use coven_sync::DrainOutcome;
use coven_sync::FileReadError;
use coven_sync::FileStatus;
use coven_sync::FileStream;
#[cfg(any(test, feature = "test-utils"))]
use coven_sync::Invite;
use coven_sync::InviteAccess;
use coven_sync::InviteLifetime;
use coven_sync::JoinRequest;
#[cfg(any(test, feature = "test-utils"))]
use coven_sync::LastPass;
use coven_sync::MemberInfo;
use coven_sync::OperationError;
use coven_sync::OperationId;
use coven_sync::OriginalProblemWatch;
use coven_sync::PendingRecord;
use coven_sync::PinProgress;
use coven_sync::RetryAnswer;
#[cfg(any(test, feature = "test-utils"))]
use coven_sync::RetryEffect;
use coven_sync::SyncError;
use coven_sync::SyncOftenGuard;
use coven_sync::SyncStatus;
use coven_sync::TransferLimits;
use coven_sync::UnavailableOriginal;
use coven_sync::UploadQueue;

mod handle;

pub use handle::{Circles, CovenHandle, IfUnsent};
