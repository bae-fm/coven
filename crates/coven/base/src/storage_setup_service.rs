//! Setup of a store that a storage service keeps, and what the store asks the
//! service of its storage (§20.11).

use super::*;
use coven_crypto::AccessKeys;
use coven_storage::{ServiceAddress, StorageAmount};

impl StorageConnections {
    /// Keep the store at the storage service at `address`, which makes the
    /// store's library there by `permit`, reporting each step to `progress`. A
    /// store that has storage is refused.
    ///
    /// The service makes the library before setup's point of no return, and the
    /// library of a setup that is undone stays there with no object in it: a
    /// later setup of the store goes on with it.
    pub async fn setup_service(
        self: &Arc<Self>,
        address: ServiceAddress,
        permit: String,
        progress: SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        let call = self.runs.start_setup()?;
        self.call(move |owner| async move {
            let mut progress = ProgressReport::new(progress, owner.clock.clone());
            if owner.codes.location().await.map_err(setup_error)?.is_some() {
                return Err(StorageSetupError::LocationChangeUnsupported);
            }
            let access = AccessKeys::generate()
                .map_err(|error| StorageSetupError::Internal(Box::new(error)))?;
            let auth =
                ProviderAuth::StorageService { access, introduction: owner.codes.introduction() };
            let location = StorageConfig::StorageService { address };
            let journal = owner.begin_setup(call, &auth.credentials()).await?;
            owner
                .run_setup(journal, async |journal| {
                    let waits = SetupWaits::default();
                    let connecting = owner.connector.connect(
                        location.clone(),
                        auth.clone(),
                        owner.device,
                        owner.state.clone(),
                        owner.waits.clone(),
                        owner.transfers.clone(),
                    );
                    let service = connecting.await?;
                    // A refused request made nothing.
                    waits.resend(owner.clock.as_ref(), || service.make_store(&permit)).await?;
                    owner
                        .setup_connection(journal, location, auth, None, waits, &mut progress)
                        .await
                })
                .await
        })
        .await
    }

    /// Give the storage service that keeps the store a later permit, which
    /// sets how much storage the store has and until when.
    pub async fn present_permit(&self, permit: &str) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            Ok(live.storage.present_permit(permit).await?)
        })
        .await
    }

    /// How much storage the store has at the storage service that keeps it, and
    /// what is used of it.
    pub async fn storage_amount(&self) -> Result<StorageAmount, SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            Ok(live.storage.storage_amount().await?)
        })
        .await
    }
}
