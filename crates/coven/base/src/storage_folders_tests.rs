use super::*;
use coven_crypto::SecretText;
use coven_foundation::clock::SystemClock;
use coven_foundation::id_source::SequentialIds;
use coven_storage::providers::ProviderConnector;
use coven_storage::{DropboxAccess, DropboxLocation, NoCooldown, OAuthAccess, OAuthTokens};
use coven_sync::SessionSignIn;

/// The choices `sign_in` can make, on a provider that answers no request: a
/// refusal comes back before any.
fn choices(sign_in: Arc<StorageSignIn>) -> FolderChoices {
    let connector = ProviderConnector::new(Arc::new(SystemClock), Arc::new(SequentialIds::new()))
        .with_folder_api("http://127.0.0.1:1".into());
    FolderChoices::new(Arc::new(connector), sign_in, Arc::new(NoCooldown))
}

fn signed_in(access: OAuthAccess) -> Arc<StorageSignIn> {
    let tokens = OAuthTokens {
        client_id: "client".into(),
        access,
        access_token: SecretText::new("token".into()),
        refresh_token: None,
    };
    Arc::new(StorageSignIn::new(None, None, Some(SessionSignIn::new(tokens, None))))
}

fn needs_sign_in<T: std::fmt::Debug>(
    result: Result<T, StorageSetupError>,
    provider: CloudProvider,
) {
    assert!(
        matches!(
            &result,
            Err(StorageSetupError::OAuth(OAuthError::Reauthorize(needed))) if *needed == provider
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn folder_selection_refuses_a_missing_or_wrong_providers_sign_in_before_requests() {
    let dropbox = StorageConfig::Dropbox {
        account_label: None,
        location: DropboxLocation::SharedFolder { namespace_id: "123".into() },
        folder_label: None,
    };
    let none = choices(Arc::new(StorageSignIn::new(None, None, None)));
    needs_sign_in(none.onedrive_root().await, CloudProvider::OneDrive);
    needs_sign_in(none.dropbox_shared_folders().await, CloudProvider::Dropbox);
    let onedrive = choices(signed_in(OAuthAccess::OneDrive));
    needs_sign_in(onedrive.dropbox_shared_folders().await, CloudProvider::Dropbox);
    let other = choices(signed_in(OAuthAccess::Dropbox(DropboxAccess::FullDropbox)));
    needs_sign_in(other.onedrive_root().await, CloudProvider::OneDrive);
    needs_sign_in(other.onedrive_folders(&dropbox).await, CloudProvider::OneDrive);
    needs_sign_in(
        other.create_onedrive_folder(&dropbox, "Household").await,
        CloudProvider::OneDrive,
    );
}
