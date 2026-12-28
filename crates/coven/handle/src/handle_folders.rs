//! Provider folder selection using the handle's pending sign-in.

use super::*;

impl CovenHandle {
    /// The signed-in person's default OneDrive root and setup location.
    /// Call authenticate first; tokens stay in coven and settings are unchanged.
    pub async fn onedrive_root(&self) -> Result<StorageFolder, StorageSetupError> {
        self.storage.onedrive_root().await
    }

    /// Every immediate child folder of this OneDrive location, across every page.
    pub async fn onedrive_folders(
        &self,
        parent: &StorageConfig,
    ) -> Result<Vec<StorageFolder>, StorageSetupError> {
        self.storage.onedrive_folders(parent).await
    }

    /// Create this exact name in the chosen OneDrive parent; occupied names fail.
    /// Returns a setup location without committing it. Creation goes on if the
    /// app drops its future, until it ends or the store closes.
    pub async fn create_onedrive_folder(
        &self,
        parent: &StorageConfig,
        name: &str,
    ) -> Result<StorageFolder, StorageSetupError> {
        self.storage.create_onedrive_folder(parent, name).await
    }

    /// Every shared Dropbox namespace the signed-in account can access.
    /// Requires Full Dropbox sign-in; each returned location goes directly to setup.
    pub async fn dropbox_shared_folders(&self) -> Result<Vec<StorageFolder>, StorageSetupError> {
        self.storage.dropbox_shared_folders().await
    }

    /// Make a folder named `name` at the top of the signed-in person's
    /// Dropbox and share it, for "New folder…" in the picker; a name already
    /// taken fails with `AlreadyExists` and nothing is made or shared.
    /// Requires Full Dropbox sign-in. Returns a setup location without
    /// committing it. The call goes on if the app drops its future; closing
    /// the store stops it, and the next open follows the job.
    pub async fn create_dropbox_shared_folder(
        &self,
        name: &str,
    ) -> Result<StorageFolder, StorageSetupError> {
        self.storage.create_dropbox_shared_folder(name).await
    }
}
