//! The record of a store's storage location: whether one is recorded and this
//! device holds its credentials, and so whether starting connects (E5).

use super::*;
use coven_database::{RecordedLocation, StoreDatabase};
use coven_sync::DeviceCredentials;
use std::sync::atomic::{AtomicBool, Ordering};

/// What writes the location's record from custody and keeps whether starting
/// connects.
pub(super) struct LocationRecord {
    database: StoreDatabase,
    credentials: Arc<DeviceCredentials>,
    /// Whether custody held storage credentials when last recorded: start
    /// connects only then, without reading custody before the first attempt.
    configured: AtomicBool,
}

impl LocationRecord {
    /// `configured` is what opening recorded.
    pub(super) fn new(
        database: StoreDatabase,
        credentials: Arc<DeviceCredentials>,
        configured: bool,
    ) -> Self {
        Self { database, credentials, configured: AtomicBool::new(configured) }
    }

    /// Whether starting connects.
    pub(super) fn configured(&self) -> bool {
        self.configured.load(Ordering::SeqCst)
    }

    /// The recorded location as custody holds it now.
    pub(super) fn custody(&self) -> Result<RecordedLocation<StorageConfig>, SyncError> {
        self.credentials.location()
    }

    /// Write whether a storage location is recorded here and custody holds
    /// its credentials, and keep whether starting connects (E5). `finished`,
    /// for setup, is when it read the store to its end. A failed write has
    /// failed the store's handle with its cause, which the caller returns.
    pub(super) async fn record(
        &self,
        location: RecordedLocation<StorageConfig>,
        finished: Option<std::time::SystemTime>,
    ) -> Result<(), SyncError> {
        self.configured.store(location.is_connected(), Ordering::SeqCst);
        coven_sync::record_location(&self.database, location, finished).await
    }

    /// Record the location as custody holds it now, as `record` does: after
    /// credentials change, or a connection is released.
    pub(super) async fn record_custody(&self) -> Result<(), SyncError> {
        let location = self.custody()?;
        self.record(location, None).await
    }
}

/// Record, as a store opens, whether a storage location is recorded here
/// and its credentials held, and, for a store joining or restoring read to
/// its end, when sync finished (E5); then end each invite whose lifetime
/// ended while it was closed (§13.2). Opening records them before the
/// handle exists, so no app reads a location missing, or an invite that has
/// expired.
pub async fn record_opened(
    database: &StoreDatabase,
    clock: &ClockRef,
    location: RecordedLocation<StorageConfig>,
    finished: Option<std::time::SystemTime>,
) -> Result<(), SyncError> {
    coven_sync::record_location(database, location, finished).await?;
    coven_sync::InviteExpiry::opened(database, clock.now()).await.map_err(SyncError::from)?;
    // No screen shows a pairing a closed handle or a crash left.
    coven_sync::pairings_opened(database).await.map_err(SyncError::from)
}

#[cfg(test)]
#[path = "storage_location_tests.rs"]
mod tests;
