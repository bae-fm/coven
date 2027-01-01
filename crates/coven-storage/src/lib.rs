//! Storage providers, encrypted objects at paths, and recorded upload sessions (§20).
//!
//! This crate handles encrypted objects without performing coven's object
//! cryptography. Provider adapters authenticate their native requests. The
//! caller records upload sessions and commits credentials to key custody only
//! after setup succeeds. Providers never read the database.
mod computer;
mod config;
mod provider_access;
pub use provider_access::*;
mod connection;
use connection::location_claim;
mod connection_credentials;
mod cooldown;
pub use cooldown::{
    retry_delay, Cooldown, CooldownNotRecorded, CoolingDown, NoCooldown, RetryAfter,
    LONGEST_RETRY_DELAY,
};
mod credentials;
mod error;
mod invitation;
mod provider_account;
pub use provider_account::{ProviderAccount, SharedWith};
mod left_upload;
pub use left_upload::LeftUpload;
mod object_listing;
mod object_metadata;
mod object_stream;
pub use object_metadata::*;
pub use object_stream::{ObjectBody, ObjectStream, BUFFERED_READ_LIMIT};
mod path;
pub use object_listing::ObjectListing;
mod provider_check;
mod provider_ops;
mod publication;
mod relay;
mod request_tally;
mod setup_waits;
pub use provider_check::{check_provider, CheckEnd};
pub use provider_ops::ProviderOps;
pub use publication::{PublicationGate, PublicationRequest};
pub use relay::{
    Attestation, InvalidPhoneId, InvalidRelayName, LentKey, PhoneId, PhonePlatform, Relay,
    RelayConnector, RelayHeld, RelayLimit, RelayName, RelayServing, RelayStatus, RelayUnreachable,
    RelayVouch, SavedVouch, ServedRelay, VouchLimit, VouchRecord, VouchStatus, Vouching,
    VouchingKey, VouchingKeyError, VouchingKeyState, VouchingRefusal,
};
pub use request_tally::{RequestCounts, RequestKind, RequestTotal};
pub use setup_waits::{SetupWaits, SETUP_RATE_LIMIT_WAIT};
pub mod providers;
mod restore_storage;
pub use restore_storage::{CodeGrant, RestoreStorage};
mod s3_detection;
pub use s3_detection::*;
mod s3_settings;
pub use s3_settings::*;
mod byte_progress;
mod secret_json;
pub use byte_progress::ByteProgress;
mod session;
mod settings;
pub use settings::{record_config, recorded_config, remove_recorded_config};
mod storage;
mod token_custody;
pub(crate) use token_custody::HeldTokens;
pub use token_custody::{ProviderAuth, TokenCustody};
mod transfer_budget;
pub use transfer_budget::{TransferBudget, TransferLimits};
mod transfer;
pub use transfer::{goes_in_parts, BUFFERED_REQUEST_LIMIT};
mod web_url;

pub use computer::*;
pub use config::*;
pub use connection::StorageConnection;
pub use connection_credentials::ConnectionCredentials;
pub use credentials::*;
pub use error::*;
pub use invitation::StorageInvitation;
pub use path::*;
pub use session::{ConfirmedPart, UploadSession};
pub use storage::*;

#[cfg(any(test, feature = "test-utils"))]
pub use connection::test_utils;
#[cfg(any(test, feature = "test-utils"))]
pub use relay::{RelayAnswers, TestKey, TestKeyAnswers, TestRelay};
#[cfg(any(test, feature = "test-utils"))]
mod recording_clock;
#[cfg(any(test, feature = "test-utils"))]
pub use recording_clock::RecordingClock;

mod invite_storage;
pub use invite_storage::InviteStorage;
