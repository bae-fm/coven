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
    /// folder that is there: a missing one is refused, never made again.
    pub async fn setup_own_computer(
        self: &Arc<Self>,
        progress: SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        let call = self.runs.start_setup()?;
        self.call(move |owner| async move {
            let mut progress = ProgressReport::new(progress, owner.clock.clone());
            let recorded = owner.codes.location().await.map_err(setup_error)?;
            let first = recorded.is_none();
            let (location, access) = match recorded {
                Some(StorageConfig::OwnComputer { key }) => {
                    let held = owner.codes.connection().await.map_err(setup_error)?;
                    let access = OwnComputerAccess::held(held.map(|data| data.credentials), &key);
                    (StorageConfig::OwnComputer { key }, access)
                }
                Some(_) => return Err(StorageSetupError::LocationChangeUnsupported),
                None => {
                    let keys = ComputerKeys::generate()
                        .map_err(|error| StorageSetupError::Internal(Box::new(error)))?;
                    let location = StorageConfig::OwnComputer { key: keys.public() };
                    (location, OwnComputerAccess::Keeping(keys))
                }
            };
            let storage =
                owner.database.kept_storage().map_err(|error| setup_error(error.into()))?;
            let auth = ProviderAuth::own_computer(access, storage.clone());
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
