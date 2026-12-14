//! Folder choices borrow the pending sign-in without publishing credentials or settings.

use super::*;
use crate::authentication::PendingSignIn;
use coven_storage::providers::StorageFolder;
use coven_storage::Cooldown;

/// The folders the pending sign-in can set a store up in (§20.2). Each call
/// refuses before any request unless a sign-in with its provider is pending.
pub(super) struct FolderChoices {
    connector: Arc<dyn StorageConnector>,
    sign_in: Arc<PendingSignIn>,
    cooldown: Arc<dyn Cooldown>,
}

impl FolderChoices {
    pub(super) fn new(
        connector: Arc<dyn StorageConnector>,
        sign_in: Arc<PendingSignIn>,
        cooldown: Arc<dyn Cooldown>,
    ) -> Self {
        Self { connector, sign_in, cooldown }
    }

    async fn auth(&self, provider: CloudProvider) -> Result<ProviderAuth, StorageSetupError> {
        let held = self.sign_in.lock().await;
        let sign_in = held.as_ref().ok_or(OAuthError::Reauthorize(provider))?;
        crate::authentication::held_auth(sign_in, provider)
    }

    async fn onedrive_root(&self) -> Result<StorageFolder, StorageSetupError> {
        let auth = self.auth(CloudProvider::OneDrive).await?;
        Ok(self.connector.onedrive_root(auth, self.cooldown.clone()).await?)
    }

    async fn onedrive_folders(
        &self,
        parent: &StorageConfig,
    ) -> Result<Vec<StorageFolder>, StorageSetupError> {
        let auth = self.auth(CloudProvider::OneDrive).await?;
        Ok(self.connector.onedrive_folders(parent, auth, self.cooldown.clone()).await?)
    }

    async fn create_onedrive_folder(
        &self,
        parent: &StorageConfig,
        name: &str,
    ) -> Result<StorageFolder, StorageSetupError> {
        let auth = self.auth(CloudProvider::OneDrive).await?;
        Ok(self.connector.create_onedrive_folder(parent, name, auth, self.cooldown.clone()).await?)
    }

    async fn dropbox_shared_folders(&self) -> Result<Vec<StorageFolder>, StorageSetupError> {
        let auth = self.auth(CloudProvider::Dropbox).await?;
        Ok(self.connector.dropbox_shared_folders(auth, self.cooldown.clone()).await?)
    }
}

impl StorageConnections {
    /// The signed-in OneDrive account's root folder.
    pub async fn onedrive_root(&self) -> Result<StorageFolder, StorageSetupError> {
        let _call = self.lock_open().await?;
        self.folders.onedrive_root().await
    }

    /// The folders inside `parent` in the signed-in OneDrive account.
    pub async fn onedrive_folders(
        &self,
        parent: &StorageConfig,
    ) -> Result<Vec<StorageFolder>, StorageSetupError> {
        let _call = self.lock_open().await?;
        self.folders.onedrive_folders(parent).await
    }

    /// Create the folder `name` inside `parent` in the signed-in OneDrive account.
    pub async fn create_onedrive_folder(
        self: &Arc<Self>,
        parent: &StorageConfig,
        name: &str,
    ) -> Result<StorageFolder, StorageSetupError> {
        let parent = parent.clone();
        let name = name.to_owned();
        self.call(
            move |owner| async move { owner.folders.create_onedrive_folder(&parent, &name).await },
        )
        .await
    }

    /// The shared folders of the signed-in Dropbox account.
    pub async fn dropbox_shared_folders(&self) -> Result<Vec<StorageFolder>, StorageSetupError> {
        let _call = self.lock_open().await?;
        self.folders.dropbox_shared_folders().await
    }
}

#[cfg(test)]
#[path = "storage_folders_tests.rs"]
mod tests;
