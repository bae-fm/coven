//! Open a store: lock it and read its custody, open its database, settle what an
//! earlier handle left, and make the store's handle (E1).

use super::*;

/// Retains the graph while its asynchronous database opening is in progress.
pub(super) struct OpeningStore {
    database: DatabaseBuilder,
    lock: coven_foundation::files::StoreLock,
    builder: CovenBuilder,
    directory: StoreDir,
    keychain: Arc<StoreKeychain>,
}

impl CovenBuilder {
    pub(super) async fn open_graph(
        self,
        store: StoreId,
        opening: Opening,
    ) -> CovenResult<OpeningStore> {
        let directory = self.directories.store_dir(&store);
        let database = self.database(directory.clone())?;
        let lock = directory.lock_for_open().await?;
        let closing = lock.closing_guard();
        let bugs = directory.bugs().clone();
        let result =
            crate::task::blocking_completing("open the store's custody", bugs, move || {
                let mut builder = self;
                let settings = lock.settings()?;
                let keychain = Arc::new(StoreKeychain::new(builder.keychain()?, settings.id));
                // An interrupted replacement resumes only through the call that
                // began it (§19.3).
                refuse_unfinished_replacement(&directory, settings.id)?;
                // A store this device is leaving opens only to finish that.
                if opening == Opening::ForUse {
                    refuse_unfinished_deletion(&directory, settings.id)?;
                }
                // A copy restored without its non-backed-up custody id, or a
                // keychain that no longer names it, changes nothing (§19.3).
                if keychain.device_id()? != Some(settings.device_id) {
                    let identity = Self::make_session(
                        std::mem::replace(
                            &mut builder.identity,
                            SessionSource::Configured(CustodyChoice::InMemory),
                        ),
                        &directory,
                        settings.id,
                        keychain,
                    );
                    let store = settings.id;
                    // Without member keys a connected store can only be restored
                    // with its code; reset_device reads them from custody.
                    let connected = coven_storage::recorded_config(&directory)
                        .map_err(|error| SettingsError::Corrupt(Box::new(error)))?
                        .is_some();
                    return Err(match identity?.read()? {
                        None if connected => CovenError::MemberKeysMissing { store },
                        _ => CovenError::DeviceKeyMissing { store },
                    });
                }
                // Before the database opens, so its WAL and shared-memory files
                // are made with the class (E1).
                coven_foundation::files::settle_files(&directory, &lock).map_err(|error| {
                    match error {
                        coven_foundation::files::FileError::DeviceLocked { path } => {
                            CovenError::DeviceLocked { path }
                        }
                        error => DbError::from(error).into(),
                    }
                })?;
                // A join that published and stopped before deleting its code (§13.4).
                if !directory.is_unpublished().map_err(DbError::from)? {
                    keychain.delete_invite_code()?;
                }
                Ok(OpeningStore { database, lock, builder, directory, keychain })
            })
            .await
            .unwrap_or_else(|shutdown| Err(shutdown.into()));
        closing.disarm();
        result
    }
}

impl OpeningStore {
    /// The steps the opening reports as it runs them (§4).
    pub(super) fn subscribe_progress(&self) -> coven_foundation::progress::ProgressWatch<OpenStep> {
        self.database.subscribe_progress()
    }

    pub(super) async fn open(self) -> CovenResult<CovenHandle> {
        let database = self.database.open_locked(self.lock).await?;
        let state = database.store_state().await?;
        if let Some(identity) = &state.store {
            check_store_settings(identity, &self.directory)?;
        }
        let waits = Arc::new(
            coven_sync::RetryWaits::open(database.clone(), self.builder.clock.clone()).await?,
        );
        let bugs = database.bugs().clone();
        let owners = crate::task::blocking_completing("open the store's owners", bugs, move || {
            let owners = self.builder.owners(self.directory, self.keychain, Continuing::Fresh)?;
            // The saved restore code's name catches up with this store's
            // when the store's is newer, and an unreadable entry is replaced
            // with this device's current code (§13.1). A store never set up
            // has no saved code.
            if let Some(identity) = &state.store {
                coven_sync::follow_name(
                    &owners.person,
                    &coven_sync::SavedName::of(identity),
                    || {
                        let location = coven_storage::recorded_config(&owners.directory)
                            .map_err(|error| CovenError::from(SyncError::from(error)))?;
                        coven_sync::replacement_code(
                            &state,
                            owners.identity.read()?.as_ref(),
                            location.as_ref(),
                        )
                        .map_err(CovenError::from)
                    },
                )?;
                // A later address list of the computer that keeps the store than
                // the saved code's takes its place (§13.1).
                follow_saved_addresses(&owners);
                // Where each write chooses the cloud backup, as Block Store's
                // does, the entries are stored again, so a screen lock added
                // since they were written lets them reach it (§13.1).
                owners.person.store_again()?;
            }
            Ok::<_, CovenError>(owners)
        })
        .await??;
        let location = owners.credentials.location().map_err(CovenError::from)?;
        let configured = location.is_connected();
        let data = owners.credentials.connection().map_err(CovenError::from)?;
        let computer = data.and_then(|data| data.another_computer());
        // A setup a crash cut is undone, or left for the first connection
        // to finish, before the handle exists (§11.6).
        let finishing = Box::pin(crate::settle_opened(&database, &owners.keychain))
            .await
            .map_err(CovenError::from)?;
        // The new connection follows the Dropbox sharing jobs a close or
        // crash left (§20.3).
        let folders = Box::pin(crate::settle_opened_folders(&database, &owners.keychain))
            .await
            .map_err(CovenError::from)?;
        let kept = database.kept_storage().map_err(CovenError::from)?;
        // Boxed, so `open`'s future stays as small as an app's stack needs
        // (`application_api_tests.rs`).
        Box::pin(crate::record_opened(&database, &owners.clock, location, None))
            .await
            .map_err(CovenError::from)?;
        Ok(owners.into_handle(
            database,
            kept,
            waits,
            configured,
            computer,
            finishing,
            Some(folders),
        ))
    }
}

/// Give the person's saved restore code the address list that this device has
/// recorded, where it takes the place of the code's. A store opens with a saved
/// code that it can't rewrite: the next connection to the computer, or the next
/// opening, tries again (§13.1).
fn follow_saved_addresses(owners: &OpeningOwners) {
    let followed = (|| {
        let location = coven_storage::recorded_config(&owners.directory)?;
        let Some(StorageConfig::OwnComputer { key, addresses: Some(list) }) = location else {
            return Ok(());
        };
        coven_sync::follow_addresses(&owners.person, key, &list)
    })();
    if let Err(error) = followed {
        let error: SyncError = error;
        if !crate::task::report_carried(owners.directory.bugs().as_ref(), &error) {
            tracing::warn!(%error, "the saved restore code keeps its earlier addresses for now");
        }
    }
}
