//! Restore-code generation and credential replacement (§13.1, E9).

use crate::{commit_credentials, CredentialRollback, DeviceCredentials, SessionSignIn};
use coven_crypto::{
    custody::{KeySession, StoreKeychain},
    MemberIdentity, SecretText,
};
use coven_database::{DbError, StoreDatabase};
use coven_format::codes::RestoreCode;
use coven_foundation::files::StoreDir;
use coven_kept_objects::KeptObjects;
use coven_storage::{
    ConnectionCredentials, RestoreStorage, S3Credentials, Storage, StorageConfig,
    StorageCredentials,
};
use coven_sync_base::SyncError;
use std::sync::Arc;

/// Compensation retained until setup has committed its keys and applied origin.
pub type StorageRollback = Box<dyn FnOnce() -> Result<(), SyncError> + Send>;
/// Credential and settings commit performed after remote setup has succeeded.
pub type StorageCommit = Box<dyn FnOnce() -> Result<StorageRollback, SyncError> + Send>;

/// The restore code that names `identity`'s held pair and the store's
/// `location`, with no credentials (§13.1).
pub fn location_code(
    store: coven_foundation::id_source::StoreId,
    identity: &MemberIdentity,
    location: StorageConfig,
) -> Result<RestoreCode, SyncError> {
    Ok(RestoreCode {
        store,
        member: identity.member(),
        member_keys: identity.keys().clone(),
        storage: RestoreStorage::location_only(location).encode()?,
    })
}

/// The text of that code, for a person to keep: its address list leaves out what
/// such a code has no room for (format.md D13).
fn shown_code(
    store: coven_foundation::id_source::StoreId,
    identity: &MemberIdentity,
    location: &StorageConfig,
) -> Result<SecretText, SyncError> {
    let code = location_code(store, identity, location.for_code())?;
    Ok(SecretText::new(code.to_text()?.to_string()))
}

/// Owns code generation and credential changes for one open handle, for
/// its whole lifetime: connected or not, one change runs at a time, and a
/// read waits for the change in flight. A change that needs the connection
/// takes its sequence owner as an argument. Closing the store drops an
/// update that waits on storage, even one whose app future was dropped, and
/// `close` waits until the update holding the lock has ended.
#[derive(Clone)]
pub struct RestoreCodes {
    inner: Arc<tokio::sync::Mutex<Option<RestoreCodesInner>>>,
    credentials: Arc<DeviceCredentials>,
    /// What this installation tells the computer that keeps the store.
    introduction: Arc<dyn coven_storage::Introduction>,
    /// How its connections reach that computer.
    reach: Arc<coven_storage::ComputerReach>,
    /// Where a bug in a replacement its caller stopped waiting for goes.
    bugs: coven_foundation::task::BugSinkRef,
}

/// Record `location`, which is the recorded one with labels that were just
/// learned, in the settings and then in the sync status row. Each store has
/// one caller: its introduction where a computer keeps it, and its connection
/// at a provider.
pub(crate) async fn record_labels(
    directory: &StoreDir,
    database: &StoreDatabase,
    location: &StorageConfig,
) -> Result<(), SyncError> {
    let recorded = coven_storage::recorded_config(directory)?.ok_or(SyncError::NoStorage)?;
    if recorded != *location {
        coven_storage::record_config(directory, location)?;
        // What labelled it used this device's credentials.
        let connected = coven_database::RecordedLocation::Connected(location.clone());
        coven_sync_base::record_location(database, connected, None).await?;
    }
    Ok(())
}

struct RestoreCodesInner {
    directory: StoreDir,
    database: StoreDatabase,
    identity: Arc<KeySession<MemberIdentity>>,
    credentials: Arc<DeviceCredentials>,
    /// The objects of this store's storage folder.
    objects: KeptObjects,
}

impl RestoreCodes {
    /// The recorded location survives losing this device's credentials.
    pub async fn location(&self) -> Result<Option<coven_storage::StorageConfig>, SyncError> {
        let owner = self.inner.lock().await;
        let owner = owner.as_ref().ok_or(coven_database::DbError::StoreClosed)?;
        Ok(coven_storage::recorded_config(&owner.directory)?)
    }

    /// Record `location`, the recorded location as a connection made from it
    /// just labelled it (§20.2), and write it to the sync status row, which
    /// an app's live query reads it from (api.md E4). Writes only when its
    /// labels changed.
    pub async fn record_labels(&self, location: &StorageConfig) -> Result<(), SyncError> {
        let owner = self.inner.lock().await;
        let owner = owner.as_ref().ok_or(coven_database::DbError::StoreClosed)?;
        record_labels(&owner.directory, &owner.database, location).await
    }

    /// Compose at the facade's opening boundary. The settings and credentials
    /// are also the narrow persisted connection contract used by storage setup.
    pub fn new(
        directory: StoreDir,
        database: StoreDatabase,
        identity: Arc<KeySession<MemberIdentity>>,
        credentials: Arc<DeviceCredentials>,
        introduction: Arc<dyn coven_storage::Introduction>,
        objects: KeptObjects,
        reach: Arc<coven_storage::ComputerReach>,
    ) -> Self {
        Self {
            bugs: database.bugs().clone(),
            inner: Arc::new(tokio::sync::Mutex::new(Some(RestoreCodesInner {
                directory,
                database,
                identity,
                credentials: credentials.clone(),
                objects,
            }))),
            credentials,
            introduction,
            reach,
        }
    }

    /// How a connection reaches storage with these committed credentials: a
    /// rejected OAuth token refreshes in this installation's device custody,
    /// which takes no lock held by credential changes (§20.2).
    pub async fn provider_auth(
        &self,
        credentials: StorageCredentials,
    ) -> Result<coven_storage::ProviderAuth, SyncError> {
        let owner = self.inner.lock().await;
        let objects = owner.as_ref().ok_or(DbError::StoreClosed)?.objects.clone();
        Ok(coven_storage::ProviderAuth::new(
            credentials,
            self.credentials.clone(),
            objects,
            self.introduction.clone(),
            self.reach.clone(),
        ))
    }

    /// What this installation tells the computer that keeps the store.
    pub fn introduction(&self) -> Arc<dyn coven_storage::Introduction> {
        self.introduction.clone()
    }

    /// Encode this member's stable id and current private pair, store id and
    /// storage location only. The pair is the held one the applied
    /// history binds now; without it the call reports `MemberKeysReplaced` rather
    /// than exporting a retired pair (§13.1).
    pub async fn restore_code(&self) -> Result<String, SyncError> {
        let guard = self.inner.lock().await;
        let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
        let location =
            coven_storage::recorded_config(&owner.directory)?.ok_or(SyncError::NoStorage)?;
        let storage = RestoreStorage::location_only(location.for_code());
        Ok(owner.code(&storage).await?.to_text()?.to_string())
    }

    /// Replace this member's pair on `sync`, the connection's sequence
    /// owner, and return the code for that exact result. The change holds
    /// this owner from the call on, so credential changes, reads and
    /// `settled` wait for it, even once its caller stops waiting.
    pub async fn replace_member_keys(&self, sync: crate::Keys) -> Result<SecretText, SyncError> {
        let guard = self.inner.clone().lock_owned().await;
        let replacing = async move {
            let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
            // Reject missing location before publishing a new binding.
            coven_storage::recorded_config(&owner.directory)?.ok_or(SyncError::NoStorage)?;
            let replaced = async {
                sync.replace_member_keys().await?;
                Ok::<_, SyncError>(
                    sync.finish_member_keys(true, |identity, store| {
                        owner.refresh_code(identity, store)
                    })
                    .await?
                    .expect("the initiating replacement owns code completion"),
                )
            };
            // Closing the store drops the change where it waits; what it
            // journaled goes on as the store opens again.
            owner.database.until_closing(replaced).await?
        };
        coven_foundation::task::spawn_completing(
            "replace member keys",
            self.bugs.clone(),
            replacing,
        )
        .await?
    }

    /// Finish the code step of a self-replacement a pass of `sync` resumed
    /// (§11.5).
    pub async fn resume_member_keys(&self, sync: &crate::Keys) -> Result<(), SyncError> {
        let guard = self.inner.lock().await;
        let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
        sync.finish_member_keys(false, |identity, store| owner.refresh_code(identity, store))
            .await?;
        Ok(())
    }

    /// The connection credentials for the S3 key `key` at the recorded
    /// location, for a connection that uses it before custody holds it. A
    /// member whose removal applied gets `Removed` (§14.1).
    pub async fn s3_connection(
        &self,
        key: S3Credentials,
    ) -> Result<ConnectionCredentials, SyncError> {
        let guard = self.inner.lock().await;
        let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
        let next = owner.s3_connection(key)?;
        next.validate()?;
        refuse_after_leaving(&owner.database, &owner.identity).await?;
        Ok(next)
    }

    /// Use the S3 key the person made in the provider's console, once its
    /// provider check passed, without changing identity, location or code
    /// (§14.3): journal the entry that records it as this member's access
    /// on `sync`, whose connection signs with the key; take it in custody
    /// and on `live`, the owner of the store's connection when that is
    /// another; and claim the entry with it. Answers the key id the record
    /// named before, when the call has an entry. A member whose removal
    /// applied gets `Removed` (§14.1). The change holds this owner as
    /// `replace_member_keys` does.
    pub async fn use_access_key(
        &self,
        sync: crate::Keys,
        live: Option<crate::Keys>,
        key: S3Credentials,
    ) -> Result<Option<String>, SyncError> {
        let guard = self.inner.clone().lock_owned().await;
        let using = async move {
            let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
            let access_key_id = key.access_key_id.clone();
            let next = owner.s3_connection(key)?;
            next.validate()?;
            refuse_after_leaving(&owner.database, &owner.identity).await?;
            let used = sync.use_access_key(access_key_id, owner.install(next, live.as_ref()));
            owner.database.until_closing(used).await?
        };
        coven_foundation::task::spawn_completing("use the access key", self.bugs.clone(), using)
            .await?
    }

    /// Read committed provider data without exposing custody or a connection.
    pub async fn connection(&self) -> Result<Option<ConnectionCredentials>, SyncError> {
        let guard = self.inner.lock().await;
        guard.as_ref().ok_or(DbError::StoreClosed)?.connection()
    }

    /// Reserve the credential owner until remote setup either commits or fails.
    /// The returned commit includes the saved restore code and location, and its
    /// compensation remains available until store keys and the origin are applied.
    /// An OAuth setup commits `sign_in`'s current tokens, which then refresh in
    /// device custody; a rollback holds them in the session again. Reconnecting
    /// with device custody keeps its current tokens, including any refresh.
    pub async fn prepare_setup(
        &self,
        data: ConnectionCredentials,
        sign_in: Option<Arc<SessionSignIn>>,
    ) -> Result<(crate::StorageCommit, SecretText), SyncError> {
        data.validate()?;
        let guard = self.inner.clone().lock_owned().await;
        let owner = guard.as_ref().ok_or(DbError::StoreClosed)?;
        let identity =
            owner.identity.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        // The code names the stable id its unchanged private-pair blob belongs to (D13).
        let code = location_code(owner.directory.id(), &identity, data.location.clone())?;
        let text = shown_code(owner.directory.id(), &identity, &data.location)?;
        // The creation slot will publish the name chosen locally (§13.1).
        let (name, named_at) = owner.database.named_store().await?;
        let name = coven_sync_history::SavedName { name, named_at };
        let previous_location = coven_storage::recorded_config(&owner.directory)?;
        Ok((
            Box::new(move || {
                let owner = guard.as_ref().expect("reserved credential owner");
                let previous = match &sign_in {
                    Some(session) => session.publish(&owner.credentials, |keychain, tokens| {
                        commit_credentials(
                            keychain,
                            &StorageCredentials::OAuth(tokens.clone()),
                            Some((&code, &name)),
                        )
                    })?,
                    None => owner.credentials.write(|keychain| {
                        let credentials = match &data.credentials {
                            StorageCredentials::OAuth(_) => StorageCredentials::OAuth(
                                crate::keys_facet::sign_in::held_tokens(keychain)?,
                            ),
                            credentials => credentials.clone(),
                        };
                        commit_credentials(keychain, &credentials, Some((&code, &name)))
                    })?,
                };
                let rollback = move |owner: &RestoreCodesInner, previous| {
                    let result = owner.restore_connection(previous_location, previous);
                    if let Some(session) = &sign_in {
                        session.unpublish();
                    }
                    result
                };
                if let Err(error) = coven_storage::record_config(&owner.directory, &data.location) {
                    return Err(match rollback(owner, previous) {
                        Ok(()) => error.into(),
                        Err(cleanup) => SyncError::cleanup(error.into(), cleanup),
                    });
                }
                Ok(Box::new(move || {
                    rollback(guard.as_ref().expect("reserved credential owner"), previous)
                }))
            }),
            text,
        ))
    }

    /// Wait for a credential change in flight, even one whose caller stopped
    /// waiting: a connection closes only after the change it runs.
    pub async fn settled(&self) {
        drop(self.inner.lock().await);
    }

    /// Wait until the update holding the lock has ended, finished or dropped
    /// as the store closes, then release custody and connection owners.
    /// Updates that have not acquired the lock receive StoreClosed.
    pub async fn close(&self) {
        self.inner.lock().await.take();
    }

    /// Run `work`, named `operation`, on the store's directory while this
    /// owner stays open: closing waits for it, so the store's writer lock
    /// isn't released under a write of its files, and a closed store refuses
    /// it with `StoreClosed`.
    pub async fn while_open(
        &self,
        operation: &'static str,
        work: impl FnOnce(&StoreDir) -> Result<(), coven_foundation::files::FileError> + Send + 'static,
    ) -> Result<(), SyncError> {
        let owner = self.inner.lock().await;
        let directory = owner.as_ref().ok_or(DbError::StoreClosed)?.directory.clone();
        coven_foundation::task::blocking_completing(operation, self.bugs.clone(), move || {
            work(&directory)
        })
        .await??;
        Ok(())
    }
}

impl RestoreCodesInner {
    fn refresh_code(
        &self,
        identity: &MemberIdentity,
        store: &coven_database::StoreIdentity,
    ) -> Result<SecretText, SyncError> {
        let location =
            coven_storage::recorded_config(&self.directory)?.ok_or(SyncError::NoStorage)?;
        let text = shown_code(store.id, identity, &location)?;
        let code = location_code(store.id, identity, location)?;
        self.credentials.write(|keychains| {
            keychains.refresh_restore_code(&code, &coven_sync_history::SavedName::of(store))
        })?;
        Ok(text)
    }

    fn restore_connection(
        &self,
        location: Option<StorageConfig>,
        credentials: CredentialRollback,
    ) -> Result<(), SyncError> {
        let credentials = self.credentials.write(|keychain| credentials.restore(keychain));
        let location = match location {
            Some(location) => coven_storage::record_config(&self.directory, &location),
            None => coven_storage::remove_recorded_config(&self.directory),
        }
        .map_err(SyncError::from);
        SyncError::after_cleanup(credentials, location)
    }

    fn connection(&self) -> Result<Option<ConnectionCredentials>, SyncError> {
        self.credentials.connection()
    }

    async fn code(&self, storage: &RestoreStorage) -> Result<RestoreCode, SyncError> {
        let state = self.database.store_state().await?;
        let identity =
            self.identity.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        coven_sync_history::member_code(&state, &identity, storage)
    }

    /// `key` as the connection credentials at the recorded location.
    fn s3_connection(&self, key: S3Credentials) -> Result<ConnectionCredentials, SyncError> {
        let location =
            coven_storage::recorded_config(&self.directory)?.ok_or(SyncError::NoStorage)?;
        Ok(ConnectionCredentials { location, credentials: StorageCredentials::S3(key) })
    }

    async fn install(
        &self,
        next: ConnectionCredentials,
        sync: Option<&crate::Keys>,
    ) -> Result<(), SyncError> {
        next.validate()?;
        let previous = self.connection()?;
        let credentials = next.credentials.clone();
        let custody = self.credentials.clone();
        let commit: crate::StorageCommit = Box::new(move || {
            let previous =
                custody.write(|keychain| commit_credentials(keychain, &credentials, None))?;
            Ok(Box::new(move || custody.write(|keychain| previous.restore(keychain))))
        });
        match sync {
            Some(sync) => sync.install_credentials(previous, next, commit).await,
            // Without a connection, no pass can apply a removal meanwhile.
            None => {
                refuse_after_leaving(&self.database, &self.identity).await?;
                commit().map(drop)
            }
        }
    }
}

/// Refuse a credential change once this member's removal has applied. The
/// person has no storage access left to change, and saving an S3 key would
/// write it back into the person entries their removal emptied (§14.1).
pub(crate) async fn refuse_after_leaving(
    database: &StoreDatabase,
    identity: &KeySession<MemberIdentity>,
) -> Result<(), SyncError> {
    let member = identity.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?.member();
    if coven_sync_base::effects::left(&database.store_state().await?, &member) {
        return Err(SyncError::Removed(coven_database::Removal::Member));
    }
    Ok(())
}

pub(crate) async fn install_session(
    storage: &dyn Storage,
    credentials: StorageCredentials,
) -> Result<(), coven_storage::StorageError> {
    match credentials {
        StorageCredentials::S3(keys) => storage.set_s3_credentials(keys).await,
        StorageCredentials::OAuth(tokens) => storage.set_oauth_tokens(tokens).await,
        StorageCredentials::CloudKit
        | StorageCredentials::OwnComputer(_)
        | StorageCredentials::StorageService(_) => Ok(()),
    }
}

/// Read the saved provider location and custody credentials without opening a
/// database. Shared by normal sync, read-only file access and damaged-database
/// recovery. Absence means storage is not configured on this installation.
pub fn read_connection(
    directory: &StoreDir,
    keychain: &StoreKeychain,
) -> Result<Option<ConnectionCredentials>, SyncError> {
    let Some(location) = coven_storage::recorded_config(directory)? else {
        return Ok(None);
    };
    connection_at(location, keychain)
}

/// The storage location recorded on this installation, with its labels, and
/// whether custody holds credentials for it, as the sync state reads it
/// (§19.1): as a store opens, and as its closed status is read (api.md E1).
pub fn read_location(
    directory: &StoreDir,
    keychain: &StoreKeychain,
) -> Result<coven_database::RecordedLocation<StorageConfig>, SyncError> {
    let Some(location) = coven_storage::recorded_config(directory)? else {
        return Ok(coven_database::RecordedLocation::None);
    };
    Ok(match connection_at(location.clone(), keychain)? {
        Some(_) => coven_database::RecordedLocation::Connected(location),
        None => coven_database::RecordedLocation::SignedOut(location),
    })
}

/// The recorded `location` with custody's credentials for it, if custody
/// holds them.
fn connection_at(
    location: coven_storage::StorageConfig,
    keychain: &StoreKeychain,
) -> Result<Option<ConnectionCredentials>, SyncError> {
    let Some(bytes) = keychain.storage_credentials()? else {
        return Ok(None);
    };
    let data = ConnectionCredentials {
        location,
        credentials: StorageCredentials::decode(bytes.as_bytes())?,
    };
    data.validate()?;
    Ok(Some(data))
}
