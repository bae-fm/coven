//! Serving the store from the computer that keeps it, while the app has it on
//! (§20.2).

use super::*;
use crate::error::ServingError;
use crate::PendingReason;
use coven_crypto::{AccessStatement, CodeStatement};
use coven_storage::{
    CodeStanding, ComputerAccess, ComputerServer, HistoryRead, ObjectChange, OwnComputerAccess,
    Serving, ServingOptions, Standing,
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
    /// address already, the name and the addresses replace those the devices
    /// are told, and open connections stay. Otherwise the server that runs
    /// stops first, and a call that then fails leaves the store unserved. The
    /// store's settings keep the name and the addresses, and codes carry them
    /// (format.md D13).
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
            options.check()?;
            let location = StorageConfig::OwnComputer {
                key: keys.public(),
                name: Some(options.name.clone()),
                addresses: options.addresses.clone(),
            };
            if owner.listens(&options) {
                owner.codes.record_labels(&location).await?;
                if let Some(server) = &*lock_unpoisoned(&owner.serving) {
                    server.tell(options)?;
                }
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
                owner.database.kept_storage().map_err(SyncError::from)?,
                Arc::new(access),
                options,
                owner.clock.clone(),
                owner.ids.clone(),
                owner.database.bugs().clone(),
            )
            .await?;
            // A call that fails leaves the store unserved.
            if let Err(error) = owner.codes.record_labels(&location).await {
                server.stop().await;
                return Err(error.into());
            }
            *lock_unpoisoned(&owner.serving) = Some(server);
            owner.serving().ok_or(ServingError::Ended)
        })
        .await
    }

    /// Whether the server runs, and listens where `options` say.
    fn listens(&self, options: &ServingOptions) -> bool {
        lock_unpoisoned(&self.serving).as_ref().is_some_and(|server| server.listens(options.listen))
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
            server.stop().await;
        }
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
