//! Administrative and credential work for the open store (E6, E9-E12).
//! These calls need the connected sequence owner and without a connection
//! report `NoStorage`; credential changes run on the store's credential
//! owner, given the connection's sequence owner when there is one.
//! Administrative changes journaled by an app's write are `OperationSteps`.

use super::{ConnectionState, StorageConnections};
use crate::*;
use coven_format::admin::StoreChange;
use std::sync::Arc;

impl StorageConnections {
    /// Publish this device's removal, for deleting the store from it, and
    /// return once its slot applies (§14.1). Applying it stops this device:
    /// that is the removal taking effect, not a failure.
    pub async fn retire(&self) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            match live
                .sync
                .operations()
                .administer(StoreChange::RemoveDevice { device: self.device })
                .await
            {
                // History doesn't name this device as one of the store's, so
                // there is no registration to remove: the device was never
                // admitted (§13.2), or it or its member was removed (§14.1),
                // which the scan for store keys finds too (§13.1).
                Err(SyncError::Removed(_)) => Ok(()),
                result => result,
            }
        })
        .await
    }

    /// Snapshot an audience and claim its reset (§19.4).
    pub async fn reset(&self, audience: Audience) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.operations().reset(audience).await
        })
        .await
    }

    /// Load the store again from its snapshots.
    pub async fn reload_from_snapshot(&self) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.sequence().reload_from_snapshot().await
        })
        .await
    }

    /// Delete the files that gone devices left in storage.
    pub async fn clean_up_gone_devices_files(&self) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.retention().clean_up_gone_devices_files().await
        })
        .await
    }

    /// The person did the provider step for a lost owner device (§14.2).
    pub async fn confirm_device_cut_off(&self, device: DeviceId) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.keys().confirm_device_cut_off(device).await?;
            // The requests it queued run in a pass.
            self.sync_now();
            Ok(())
        })
        .await
    }

    /// Whether this device's member holds the store's account (§20.9).
    pub async fn holds_store(&self) -> Result<bool, SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.keys().holds_store().await
        })
        .await
    }

    /// Use an S3 key the person made in the provider's console, for any
    /// reason, and record it as this member's (§14.3, E9). The key's check
    /// comes first, beside the store's connection, which keeps syncing; a
    /// cancel stops it between its steps, and the call fails `Cancelled`.
    /// Once the check passes the call runs to its end, unless the store
    /// closes: the entry setting
    /// this member's access record to the key is journaled, custody and the
    /// store's connection take the key, and the entry is claimed through
    /// the checked connection; a record that already names the key journals
    /// nothing. Without a connection, the checked one becomes the store's,
    /// and goes again if the key isn't taken. The whole call runs as one
    /// task, so a dropped app future can't stop it between the entry and
    /// the key. Once the key is taken, a storage failure of the claim leaves
    /// the entry for passes and the call succeeds; any other failure fails
    /// it (§14.3).
    pub async fn use_access_key(
        self: &Arc<Self>,
        key: coven_storage::S3Credentials,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<AccessKeyUsed, UseAccessKeyError> {
        self.call(move |owner| async move {
            let next = owner.codes.s3_connection(key.clone()).await?;
            let checked = owner
                .connector
                .connect(
                    next.location.clone(),
                    owner.codes.provider_auth(next.credentials.clone()),
                    owner.device,
                    owner.state.clone(),
                    owner.waits.clone(),
                    owner.transfers.clone(),
                )
                .await
                .map_err(|error| UseAccessKeyError::Check(error.into()))?;
            let path = ObjectPath::file(owner.store(), owner.device, ObjectId(owner.ids.new_id()));
            let checking = checked.during_setup(coven_storage::SetupWaits::default());
            check_access_key(&checking, owner.store(), &owner.state, path, &cancel).await?;
            // The check's minute of rate-limit waits ends with it.
            drop(checking);
            let mut live = owner.live.lock().await;
            owner.ready(&mut live).await?;
            let fresh = !matches!(&*live, ConnectionState::Active(_));
            if fresh {
                let store = owner.store();
                super::record_reached(
                    &owner.codes,
                    &owner.database,
                    store,
                    &next.location,
                    &checked,
                )
                .await?;
                owner.attach(&mut live, checked.clone()).await?;
            }
            let ConnectionState::Active(connection) = &*live else {
                return Err(SyncError::NoStorage.into());
            };
            // The entry runs through the checked connection; the store's
            // takes the key with custody.
            let (sync, store) = match fresh {
                true => (connection.sync.clone(), None),
                false => {
                    (Arc::new(connection.sync.reconnect(checked)), Some(connection.sync.clone()))
                }
            };
            let used = owner
                .codes
                .use_access_key(
                    sync.keys().clone(),
                    store.map(|live| live.keys().clone()),
                    key.clone(),
                )
                .await;
            let held = owner.codes.connection().await;
            let taken = matches!(&held, Ok(Some(coven_storage::ConnectionCredentials {
                credentials: coven_storage::StorageCredentials::S3(held), ..
            })) if held.access_key_id == key.access_key_id);
            if taken {
                // Custody holds credentials now: a waiting connector uses
                // them at its next attempt.
                owner.waits.connection_changed();
                owner.location.record_custody().await?;
            } else if fresh {
                // The connection signs with a key custody doesn't hold.
                let released = owner.release(&mut live).await;
                let replaced = SyncError::after_cleanup(used, released)?;
                return Ok(AccessKeyUsed { replaced });
            }
            Ok(AccessKeyUsed { replaced: used? })
        })
        .await
    }

    /// Replace this member's pair, returning the code for it (§12.3, E9).
    pub async fn replace_member_keys(&self) -> Result<SecretText, SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            self.ready(&mut live).await?;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            self.codes.replace_member_keys(live.sync.keys().clone()).await
        })
        .await
    }
}

/// Check a new S3 key with storage before anything uses it (§14.3, §20.8):
/// over `checking`, a connection signed with the key that spends one minute
/// on rate limits as a setup call's own requests do, read `store`'s location
/// claim and run the provider check with a test object at `path`. Detection
/// doesn't run: the location's settings are recorded. `cancel` stops the
/// check between its steps.
async fn check_access_key(
    checking: &coven_storage::StorageConnection,
    store: StoreId,
    state: &coven_sync::SequenceState,
    path: ObjectPath,
    cancel: &tokio::sync::watch::Receiver<bool>,
) -> Result<(), UseAccessKeyError> {
    let cancelled = || *cancel.borrow();
    if cancelled() {
        return Err(UseAccessKeyError::Cancelled);
    }
    checking
        .check_location_claim(store)
        .await
        .map_err(|error| UseAccessKeyError::Check(error.into()))?;
    match super::setup::check_provider(checking, state, path, cancelled)
        .await?
        .map_err(UseAccessKeyError::Check)?
    {
        coven_storage::CheckEnd::Passed => Ok(()),
        coven_storage::CheckEnd::Stopped => Err(UseAccessKeyError::Cancelled),
    }
}

#[cfg(test)]
#[path = "storage_operations_tests.rs"]
mod tests;
