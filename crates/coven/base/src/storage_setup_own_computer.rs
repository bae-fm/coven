//! Setup of a store that this computer keeps: the key pair and the storage
//! folder it makes before the store is connected (§20.2, §20.3).

use super::*;
use coven_crypto::ComputerKeys;
use coven_foundation::files::KeptStorage;
use coven_storage::OwnComputerAccess;

impl StorageConnections {
    /// Have this computer keep the store, in a folder of the store's own
    /// directory, reporting each step to `progress`. The first setup makes
    /// the pair and the folder. A reconnect uses the pair in custody and the
    /// folder that is there: a missing one is refused, never made again. A
    /// store that has storage elsewhere is refused.
    pub async fn setup_own_computer(
        self: &Arc<Self>,
        progress: SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        let call = self.runs.start_setup()?;
        self.call(move |owner| async move {
            let mut progress = ProgressReport::new(progress, owner.clock.clone());
            let recorded = owner.codes.location().await.map_err(setup_error)?;
            let first = recorded.is_none();
            let (location, keys) = match recorded {
                Some(location) => {
                    let held = owner.codes.connection().await.map_err(setup_error)?;
                    let Some(StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(keys))) =
                        held.map(|data| data.credentials)
                    else {
                        // The store is at a provider or on another computer,
                        // or this one can't show that it keeps the store.
                        return Err(StorageSetupError::LocationChangeUnsupported);
                    };
                    (location, keys)
                }
                None => {
                    let keys = ComputerKeys::generate()
                        .map_err(|error| StorageSetupError::Internal(Box::new(error)))?;
                    (StorageConfig::kept_by(keys.public()), keys)
                }
            };
            let storage =
                owner.database.kept_storage().map_err(|error| setup_error(error.into()))?;
            let auth = ProviderAuth::own_computer(
                OwnComputerAccess::Keeping(keys),
                storage.clone(),
                owner.codes.introduction(),
            );
            let journal = owner.begin_setup(call, &auth.credentials()).await?;
            owner
                .run_setup(journal, async |journal| {
                    if first {
                        make_folder(storage).await?;
                    }
                    let waits = SetupWaits::default();
                    owner
                        .setup_connection(journal, location, auth, None, waits, &mut progress)
                        .await
                })
                .await
        })
        .await
    }
}

/// Make the folder of the store's `storage`.
async fn make_folder(storage: KeptStorage) -> Result<(), StorageError> {
    let bugs = storage.bugs().clone();
    crate::task::blocking_completing("make the storage folder", bugs, move || {
        storage.create().map_err(StorageError::from)
    })
    .await
    .unwrap_or_else(|failed| Err(StorageError::from(failed)))
}
