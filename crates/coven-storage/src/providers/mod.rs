//! Built-in provider network implementations.
mod access;
mod error_text;
mod http;
mod http_body;
mod http_client;
pub(crate) use http_client::{Stalled, STALL_WINDOW};
mod oauth;
mod oauth_folders;
pub use oauth_folders::{
    DropboxName, DropboxShare, DropboxShareJob, DropboxSharedFolder, StorageFolder,
};
mod object_metadata;
mod onedrive_item;
mod pagination;
use http::OAuthSession;
pub use http::ProviderResponse;
pub use oauth::{
    DropboxClients, OAuthClients, OAuthError, OAuthExchange, OAuthFlow, OAuthPresenter,
    OAuthRedirectError, OAuthTokenRefresh,
};
#[cfg(not(any(target_os = "ios", target_os = "android")))]
mod desktop_oauth;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub use desktop_oauth::DesktopOAuthPresenter;
mod s3;
/// The policy a member key needs, as guided console steps show it (§20.10).
pub fn s3_member_policy(config: &crate::StorageConfig) -> Result<String, crate::StorageError> {
    s3::member_policy(config)
}
/// Dropbox's API, for its RPC endpoints.
pub(crate) const DROPBOX_API: &str = "https://api.dropboxapi.com/2";
/// Dropbox's content endpoints, for uploads and downloads.
pub(crate) const DROPBOX_CONTENT: &str = "https://content.dropboxapi.com/2";
/// Microsoft Graph, OneDrive's API.
pub(crate) const GRAPH_API: &str = "https://graph.microsoft.com/v1.0";

/// The API an OAuth provider's account and folder requests go to; none for
/// a provider without OAuth sign-in.
pub(crate) fn oauth_api(provider: crate::CloudProvider) -> Option<&'static str> {
    match provider {
        crate::CloudProvider::Dropbox => Some(DROPBOX_API),
        crate::CloudProvider::OneDrive => Some(GRAPH_API),
        crate::CloudProvider::S3
        | crate::CloudProvider::CloudKit
        | crate::CloudProvider::OwnComputer
        | crate::CloudProvider::StorageService => None,
    }
}

/// Whether a provider failure's native cause is a response the provider sent,
/// even an error one (E5).
pub(crate) fn response_arrived(source: &(dyn std::error::Error + 'static)) -> bool {
    #[cfg(target_vendor = "apple")]
    if let Some(native) = source.downcast_ref::<cloudkit::NativeError>() {
        return native.answered();
    }
    source.is::<ProviderResponse>()
        || source.is::<OAuthRedirectError>()
        || source.is::<crate::ComputerAnswer>()
        || source.is::<storage_service::ServiceAnswer>()
        || source.is::<storage_service::SupplierAnswer>()
        || s3::response_status(source).is_some()
}
/// The wait a provider failure's native response asked every consumer to
/// observe: HTTP `Retry-After`, Dropbox's `retry_after`, CloudKit's
/// `CKErrorRetryAfterKey`, or a storage service's limit of requests (§6.7).
pub(crate) fn retry_after(
    provider: crate::CloudProvider,
    source: &(dyn std::error::Error + 'static),
) -> Option<crate::RetryAfter> {
    #[cfg(target_vendor = "apple")]
    if let Some(native) = source.downcast_ref::<cloudkit::NativeError>() {
        return native.retry_after();
    }
    if let Some(response) = source.downcast_ref::<ProviderResponse>() {
        return response.retry_after(provider);
    }
    if let Some(answer) = source.downcast_ref::<storage_service::ServiceAnswer>() {
        return answer.retry_after();
    }
    s3::response_retry_after(source)
}
#[cfg(feature = "dev-tools")]
pub(crate) use s3::empty_bucket as empty_s3_bucket;
#[cfg(any(test, feature = "dev-tools"))]
pub use s3::EmptiedS3Bucket;
#[cfg(feature = "dev-tools")]
pub use s3::EmptyS3BucketError;
pub(crate) use s3::{
    check_new_store as check_new_s3_store, check_s3_profile, check_s3_versioning,
    detect as detect_s3, s3_settings, S3Storage,
};
mod dropbox;
mod dropbox_access;
mod dropbox_job;
pub(crate) use dropbox::DropboxStorage;
mod onedrive;
mod onedrive_access;
pub(crate) use onedrive::OneDriveStorage;
pub(crate) mod own_computer;
pub(crate) use own_computer::{
    no_computer_account, provider_error as own_computer_error, OwnComputerStorage,
};
mod storage_service;
pub(crate) use storage_service::StorageServiceClient;
#[cfg(target_vendor = "apple")]
mod cloudkit;
#[cfg(target_vendor = "apple")]
pub(crate) use cloudkit::CloudKitStorage;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;

mod account_watch;
mod connector;
pub use account_watch::AccountWatch;
pub use connector::{ProviderConnector, StorageConnector};
