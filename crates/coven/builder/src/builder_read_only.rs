//! Open a store for reading only, beside a handle that has it open.

use super::*;
use coven_kept_objects::KeptObjects;
use coven_storage::{OwnComputerAccess, StorageCredentials};

impl CovenBuilder {
    /// Opens the store for reading only, alongside a handle that has it open.
    /// Its shared lock protects both read connections and local cache metadata.
    /// It runs no migration and refuses a database whose schema is newer,
    /// that holds no coven tables, or whose indexes were built with
    /// other versions of the app's collations and functions.
    /// File reads connect using saved settings and custody credentials when present.
    /// When another computer keeps the store, opening also unlocks the member's
    /// identity, which signs this device's statement to that computer (§20.2).
    /// With other storage it leaves the identity's custody locked.
    pub async fn open_read_only(
        mut self,
        store: StoreId,
    ) -> Result<CovenReadHandle, ReadOnlyOpenError> {
        let directory = self.directories.store_dir(&store);
        let ids = self.ids.clone();
        let clock = self.clock.clone();
        // A read-only handle cannot persist a cooldown; it holds its own requests.
        let waits = Arc::new(coven_sync::RetryWaits::in_memory(clock.clone()));
        let connector = self.connector();
        let transfers = self.transfers.clone();
        let files = self.files.clone();
        let database = self.database(directory.clone())?;
        // Before the swap's marker exists, only the record shows that a
        // replacement is moving the files a reader would open (§19.3).
        refuse_unfinished_replacement(&directory, store)?;
        refuse_unfinished_deletion(&directory, store)?;
        let database = database.open_read_only().await?;
        if let Some(identity) = database.store_state().await?.store {
            check_store_settings(&identity, &directory)?;
        }
        let device = directory.settings().map_err(CovenError::from)?.device_id;
        let oauth = self.oauth_exchange();
        let in_directory = directory.clone();
        let bugs = directory.bugs().clone();
        let (credentials, data, location, identity) =
            crate::task::blocking_completing("read the saved credentials", bugs, move || {
                let credentials =
                    device_credentials(self.keychain.clone(), store, in_directory.clone(), oauth);
                let data = credentials.connection()?;
                // A computer elsewhere or a storage service that keeps the
                // store hears this member's statement. No other storage needs the identity, so
                // its custody stays locked.
                let identity = match data.as_ref().map(|data| &data.credentials) {
                    Some(
                        StorageCredentials::OwnComputer(OwnComputerAccess::Elsewhere(_))
                        | StorageCredentials::StorageService(_),
                    ) => Some(Self::make_session(
                        self.identity,
                        &in_directory,
                        store,
                        Arc::new(StoreKeychain::new(self.keychain.clone(), store)),
                    )?),
                    _ => None,
                };
                let location = credentials.location()?;
                Ok::<_, SyncError>((credentials, data, location, identity))
            })
            .await
            .map_err(SyncError::from)??;
        // The handle runs no sync: its sync status shows the location, with
        // sync not running (E5).
        coven_sync::record_read_only_location(&database, location)?;
        let objects =
            KeptObjects::new(database.kept_storage().map_err(CovenError::from)?, files.clone());
        let storage: Option<Arc<dyn Storage>> = match data {
            Some(data) => {
                // Another computer or a storage service that keeps the store
                // hears which device reads.
                let introduction = coven_sync::SessionIntroduction::new(
                    store,
                    device,
                    data.location.clone(),
                    identity,
                );
                let storage = connector
                    .connect(
                        data.location,
                        coven_storage::ProviderAuth::new(
                            data.credentials,
                            credentials,
                            objects.clone(),
                            Arc::new(introduction),
                            coven_storage::ComputerReach::of_reader(directory.bugs().clone()),
                        ),
                        device,
                        Arc::new(crate::NoPublications),
                        waits.clone(),
                        transfers.clone(),
                    )
                    .await
                    .map_err(SyncError::from)?;
                storage.check_location_claim(store).await.map_err(SyncError::from)?;
                Some(storage)
            }
            None => None,
        };
        let files = coven_sync::Files::read_only(
            coven_database::FileDatabase::new(database.clone()),
            directory,
            objects,
            storage,
            Arc::new(coven_sync::SequenceState::new()),
            waits,
            ids,
            transfers,
            files,
            coven_foundation::network_watch::NetworkWatch::unwatched().view(),
        );
        Ok(CovenReadHandle::new(database, files))
    }
}
