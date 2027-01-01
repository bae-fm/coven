//! The handle of an open store, composed from the store's owners.

use super::OpeningOwners;
use crate::*;
use coven_foundation::files::KeptStorage;
use coven_kept_objects::KeptObjects;
use std::sync::Arc;

impl OpeningOwners {
    /// Construction after publication performs no fallible work and cannot
    /// suspend. `computer` is the key of the computer that keeps the store,
    /// where that is another one.
    pub(super) fn into_handle(
        self,
        database: coven_database::StoreDatabase,
        kept: KeptStorage,
        waits: Arc<coven_sync::RetryWaits>,
        configured: bool,
        computer: Option<coven_crypto::ComputerKey>,
        setup_finishing: bool,
        folders: Option<crate::OpenedFolders>,
    ) -> CovenHandle {
        let objects = KeptObjects::new(kept, self.files.clone());
        let files = coven_sync::Files::new(
            coven_database::FileDatabase::new(database.clone()),
            self.directory.clone(),
            objects.clone(),
            self.storage.clone().map(|storage| storage as Arc<dyn coven_storage::Storage>),
            self.state.clone(),
            waits.clone(),
            self.ids.clone(),
            self.transfers.clone(),
            self.files.clone(),
            self.clock.clone(),
            self.network.view(),
        );
        let vouching = self.vouching_key.map(|key| coven_storage::Vouching {
            key,
            record: Arc::new(coven_sync::StoreVouch::new(database.clone(), waits.clone())),
        });
        let reach = coven_storage::ComputerReach::of_store(
            self.finder,
            self.relay.clone(),
            vouching,
            waits.network_reports(),
            self.network.view(),
            self.clock.clone(),
            database.bugs().clone(),
        );
        let network =
            coven_sync::NetworkFollow::start(self.network, waits.clone(), database.clone());
        let steps = Arc::new(coven_sync::OperationSteps::new(
            self.device,
            self.identity.clone(),
            self.ids.clone(),
            self.clock.clone(),
            self.directory.clone(),
            self.credentials.clone(),
            waits.clone(),
            self.state.clone(),
        ));
        let codes = coven_sync::RestoreCodes::new(
            self.directory.clone(),
            database.clone(),
            self.identity.clone(),
            self.credentials.clone(),
            Arc::new(coven_sync::StoreIntroduction::new(
                self.directory.clone(),
                database.clone(),
                self.device,
                self.identity.clone(),
                self.person.clone(),
                self.state.clone(),
            )),
            objects.clone(),
            reach.clone(),
        );
        let expiry = coven_sync::InviteExpiry::start(
            database.clone(),
            self.clock.clone(),
            waits.clone(),
            self.state.clone(),
        );
        let storage = Arc::new(crate::StorageConnections::new(
            database.clone(),
            files.clone(),
            objects,
            self.identity,
            self.person,
            self.credentials,
            codes.clone(),
            self.state.clone(),
            self.directory.clone(),
            waits.clone(),
            self.transfers,
            self.keys,
            self.connector,
            self.oauth,
            self.clients,
            self.authentication,
            self.storage,
            configured,
            computer,
            reach,
            self.relay,
            self.keychain.clone(),
            setup_finishing,
            self.device,
            self.ids,
            self.clock.clone(),
        ));
        if let Some(folders) = folders {
            storage.resume_folder_creations(folders);
        }
        CovenHandle::new(
            database,
            self.custody,
            files,
            steps,
            waits,
            self.state,
            codes,
            Arc::new(network),
            expiry,
            storage,
            self.directory,
            self.keychain,
            self.device,
            self.clock,
        )
    }
}
