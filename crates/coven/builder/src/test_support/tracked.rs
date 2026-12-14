//! One device's store on in-memory storage, whose connector a test answers
//! for: it fails, holds or panics a connection attempt, and keeps the clients
//! it made.
use super::*;
use coven_base::test_support::{migrations, namespaces, synced_tables};
use coven_base::StorageSetup;
use coven_base::{StorageSetupError, StorageSetupStep};
use coven_foundation::files::StoreDir;
use coven_foundation::progress::RecordingClock;
use std::time::{Duration, UNIX_EPOCH};

/// A store opened on in-memory storage through a [`TrackingConnector`].
pub struct TrackedStore {
    /// The app.
    pub app: Coven,
    /// The handle.
    pub handle: CovenHandle,
    /// The storage.
    pub storage: Arc<MemoryStorage>,
    /// The connector.
    pub connector: Arc<TrackingConnector>,
    /// The clock.
    pub clock: Arc<FixedClock>,
    /// The handle's clock: `clock`'s time, recording the steps of a setup
    /// whose watch a test hands it.
    pub recorder: Arc<RecordingClock<StorageSetupStep>>,
    /// The directory.
    pub directory: StoreDir,
    /// The app's bug sink, which keeps every bug it hears of.
    pub bugs: Arc<crate::task::HeardBugs>,
    _root: tempfile::TempDir,
}

impl TrackedStore {
    /// A new store opened with no storage set up.
    pub async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bugs = crate::task::HeardBugs::shared();
        let app = Coven::in_memory_reporting_to(root.path().into(), bugs.clone());
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let storage = Arc::new(
            MemoryStorage::builder()
                .clock(clock.clone())
                .transfer_limits(1024 * 1024, 64 * 1024)
                .build()
                .unwrap(),
        );
        let directory = app.create_closed_store("Loop", Arc::new(UuidIds)).await.unwrap();
        let connector = TrackingConnector::new(storage.clone());
        let recorder = Arc::new(RecordingClock::new(clock.clone()));
        let handle = tracked_builder(&app, recorder.clone(), connector.clone())
            .open(directory.id(), |_| ())
            .await
            .unwrap();

        Self { app, handle, storage, connector, clock, recorder, directory, bugs, _root: root }
    }

    /// Set the store up on the in-memory S3 storage.
    pub async fn setup(&self) -> Result<StorageSetup, StorageSetupError> {
        self.handle
            .setup_s3_storage(
                self.storage.config(),
                "member-key".into(),
                SecretText::new("secret".into()),
                |_| {},
            )
            .await
    }

    /// Move the store's clock on.
    pub fn advance(&self, duration: Duration) {
        self.clock.set(self.clock.now() + duration);
    }

    /// Close the handle, delete this device's storage credentials as the
    /// person deleting the keychain entry does, and open the store again: its
    /// location stays recorded, with no storage set up on this device.
    pub async fn lose_credentials(&mut self) {
        self.handle.close().await.unwrap();
        self.app.lose_storage_credentials(self.directory.id()).unwrap();
        self.handle = tracked_builder(&self.app, self.recorder.clone(), self.connector.clone())
            .open(self.directory.id(), |_| ())
            .await
            .unwrap();
    }
}

/// Stop sync, which returns once the provider's client is released (E5).
pub async fn stop(f: &TrackedStore) {
    f.connector.counted.stop(f.handle.stop_sync()).await;
}

/// The app's builder of a [`TrackedStore`], on `storage` and `clock`.
pub fn tracked_builder(
    app: &Coven,
    clock: ClockRef,
    storage: Arc<dyn StorageConnector>,
) -> CovenBuilder {
    app.builder()
        .clock(clock)
        .storage_connector(storage)
        .synced_tables(synced_tables())
        .namespaces(namespaces())
        .migrations(migrations())
}

/// Wait for a pass that ended synced at `at` or later, by the store's
/// clock: where the last pass may already be synced, the test moves the
/// clock first, and the last synced time shows the pass after.
pub async fn synced_since(handle: &CovenHandle, at: std::time::SystemTime) {
    handle.test_sync_status().wait_for(|status| status.last_synced >= Some(at)).await;
}

impl TrackedStore {
    /// The directory holding the app's stores.
    pub fn app_dir(&self) -> std::path::PathBuf {
        self._root.path().into()
    }
}
