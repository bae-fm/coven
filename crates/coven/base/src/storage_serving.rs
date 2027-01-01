//! Serving the store from the computer that keeps it, while the app has it on
//! (§20.2).

use super::*;
use crate::error::ServingError;
use crate::PendingReason;
use coven_crypto::{AccessStatement, CodeStatement};
use coven_database::RelayFacts;
use coven_storage::{
    AddressList, CodeStanding, ComputerAccess, ComputerServer, HistoryRead, ObjectChange,
    OwnComputerAccess, RelayServing, ServedRelay, Serving, ServingOptions, Standing,
};
use std::sync::Weak;

/// The rule by which this computer judges each device: the history that it has
/// applied, whichever connection applied it.
struct KeptAccess {
    applied: Arc<coven_sync::AppliedHistory>,
    /// The store's connections, which stop the server that uses this.
    connections: Weak<StorageConnections>,
}

/// Whether reading history ended at a slot that this computer can't apply now,
/// rather than on a failure of the reading. Another device may have to store
/// what the slot waits for, such as a copy of its key.
fn halts(error: &SyncError) -> bool {
    reported_stop(error).is_some()
        || matches!(
            error.pending_reason(CloudProvider::OwnComputer),
            PendingReason::Missing { .. }
                | PendingReason::Waits(_)
                | PendingReason::KeyUnavailable { .. }
                | PendingReason::UpdateRequired(_)
                | PendingReason::Refused(_)
        )
}

#[async_trait::async_trait]
impl ComputerAccess for KeptAccess {
    fn standing(&self, statement: &AccessStatement) -> Standing {
        self.applied.read().0.standing(statement)
    }

    fn code(&self, statement: &CodeStatement) -> CodeStanding {
        self.applied.read().0.code_standing(statement)
    }

    fn allows(&self, device: DeviceId, change: ObjectChange, path: &ObjectPath) -> bool {
        let (history, first) = self.applied.read();
        history.device_changes(device, change, path, first)
    }

    fn is_in(&self, device: DeviceId) -> bool {
        self.applied.read().0.keeps_place(device)
    }

    fn ends_uploads(&self, device: DeviceId, uploader: DeviceId) -> bool {
        self.applied.read().0.ends_uploads(device, uploader)
    }

    /// Runs in a task of its own, which a peer that hangs up doesn't cut.
    async fn read_forward(&self) -> Result<HistoryRead, StorageError> {
        let unavailable = |error: SyncError| match crate::task::CarriesBug::bug(&error) {
            Some(bug) => bug.clone().into(),
            None => StorageFailure::ComputerUnavailable.with_source(error),
        };
        let Some(connections) = self.connections.upgrade() else {
            return Err(unavailable(KeyError::StoreClosed.into()));
        };
        let bugs = connections.database.bugs().clone();
        let reading = async move { connections.read_forward().await };
        let read = crate::task::spawn_completing("read history for a device", bugs, reading)
            .await
            .unwrap_or_else(|failed| Err(failed.into()));
        match read {
            Ok(()) => Ok(HistoryRead::ToEnd),
            Err(error) if halts(&error) => {
                tracing::info!(%error, "this computer serves the store by the history before a slot it can't apply");
                Ok(HistoryRead::Halted)
            }
            Err(error) => Err(unavailable(error)),
        }
    }

    /// Runs in a task of its own, as the reading does, so the settings and the
    /// sync status get the same list.
    async fn renumbered(&self, list: &AddressList) -> Result<(), StorageError> {
        let Some(connections) = self.connections.upgrade() else {
            return Err(StorageFailure::ComputerUnavailable.with_source(KeyError::StoreClosed));
        };
        let (bugs, list) = (connections.database.bugs().clone(), list.clone());
        let keeping = async move { connections.codes.introduction().told(&list).await };
        crate::task::spawn_completing("record this computer's address list", bugs, keeping)
            .await
            .unwrap_or_else(|failed| Err(failed.into()))
    }

    fn changes(&self) -> u64 {
        self.applied.changes()
    }

    async fn changed(&self, since: u64) {
        self.applied.changed(since).await;
    }
}

impl StorageConnections {
    /// Serve the store to its members' devices as `options` says, until
    /// `stop_serving` or the store closes. While it is served at the same
    /// address already, the devices are told the name and the addresses on
    /// their open connections, which stay. Otherwise the server that runs
    /// stops first, and a call that then fails leaves the store unserved. The
    /// store's settings keep the address list, and codes carry it (format.md
    /// D13).
    pub async fn start_serving(
        self: &Arc<Self>,
        options: ServingOptions,
    ) -> Result<Serving, ServingError> {
        self.call(move |owner| async move {
            let data = owner.codes.connection().await?;
            let Some(ConnectionCredentials {
                credentials: StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(keys)),
                ..
            }) = data
            else {
                return Err(ServingError::NotKeeping);
            };
            options.check(owner.relay.as_ref())?;
            let known = owner.saved_addresses(&keys);
            let telling = lock_unpoisoned(&owner.serving)
                .as_ref()
                .filter(|server| server.listens(options.listen))
                .map(|server| server.tell(&options, known.clone()));
            if let Some(telling) = telling {
                owner.keep_addresses(&telling.await?).await?;
                return owner.serving().ok_or(ServingError::Ended);
            }
            owner.end_serving().await;
            // The history that judges each device is read before one asks.
            owner.connected().await?;
            let access =
                KeptAccess { applied: owner.applied.clone(), connections: Arc::downgrade(&owner) };
            let server = ComputerServer::start(
                owner.store(),
                keys,
                owner.objects.clone(),
                Arc::new(access),
                options,
                known,
                owner.relay.clone().map(|relay| {
                    let database = owner.database.clone();
                    ServedRelay::new(relay, owner.waits.network_reports(), move |status| {
                        let until = status.until.map(computer::millis);
                        let serving = RelayFacts::Serving(status.serving.name(), until);
                        database.record_relay(serving);
                    })
                }),
                owner.clock.clone(),
                owner.ids.clone(),
                owner.database.bugs().clone(),
            )
            .await?;
            let kept = match server.serving() {
                Some(serving) => owner.keep_addresses(&serving.addresses).await,
                None => Err(ServingError::Ended),
            };
            // A call that fails leaves the store unserved.
            if let Err(error) = kept {
                owner.ended(server).await;
                return Err(error);
            }
            *lock_unpoisoned(&owner.serving) = Some(server);
            if owner.relay.is_none() {
                let off = RelayServing::Off.name();
                owner.database.record_relay(RelayFacts::Serving(off, None));
            }
            owner.serving().ok_or(ServingError::Ended)
        })
        .await
    }

    /// The address list in the person's saved restore code, which this
    /// computer's own has to replace (§13.1). One that can't be read now is none,
    /// and the next start or change reads it again.
    fn saved_addresses(&self, keys: &coven_crypto::ComputerKeys) -> Option<AddressList> {
        coven_sync::saved_addresses(&self.person, keys.public()).unwrap_or_else(|error| {
            if !crate::task::report_carried(self.database.bugs().as_ref(), &error) {
                tracing::warn!(%error, "can't read the addresses in the saved restore code");
            }
            None
        })
    }

    /// Keep `list`, which devices are told, in this computer's own record of
    /// the location and in the person's saved restore code, as a device that
    /// hears it does.
    async fn keep_addresses(&self, list: &AddressList) -> Result<(), ServingError> {
        Ok(self.codes.introduction().told(list).await.map_err(SyncError::from)?)
    }

    /// Stop serving the store: each connection ends, and this returns once
    /// they have.
    pub async fn stop_serving(self: &Arc<Self>) -> Result<(), ServingError> {
        self.call(|owner| async move {
            owner.end_serving().await;
            Ok(())
        })
        .await
    }

    /// End the server that runs, for a caller holding the call lock.
    pub(super) async fn end_serving(&self) {
        let server = lock_unpoisoned(&self.serving).take();
        if let Some(server) = server {
            self.ended(server).await;
        }
    }

    /// End `server`, and with it what the store shows of the relay.
    async fn ended(&self, server: ComputerServer) {
        server.stop().await;
        self.database.record_relay(RelayFacts::Silent);
    }

    /// How this computer serves the store now, or `None` while it doesn't.
    pub fn serving(&self) -> Option<Serving> {
        lock_unpoisoned(&self.serving).as_ref()?.serving()
    }

    /// Read the store's history to its end, connecting first where no
    /// connection is open, as while the app has sync off.
    async fn read_forward(&self) -> Result<(), SyncError> {
        self.connected().await?;
        self.unless_closing(async {
            let live = self.live.lock().await;
            let ConnectionState::Active(live) = &*live else {
                return Err(SyncError::NoStorage);
            };
            live.sync.sequence().unlock().await
        })
        .await
    }
}

#[cfg(test)]
#[path = "storage_serving_tests.rs"]
mod tests;
