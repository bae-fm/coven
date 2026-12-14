//! One device's store on in-memory storage, whose connector a test answers
//! for: it fails, holds or panics a connection attempt, and keeps the clients
//! it made.
use super::*;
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
        let connector = Arc::new(TrackingConnector {
            storage: storage.clone(),
            clients: std::sync::Mutex::new(Vec::new()),
            credentials: std::sync::Mutex::new(Vec::new()),
            providers: std::sync::Mutex::new(Vec::new()),
            failure: std::sync::Mutex::new(None),
            panics: AtomicBool::new(false),
            attempts: tokio::sync::watch::channel(0).0,
            counted: Clients::new(),
            held: tokio::sync::Mutex::new(None),
        });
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

/// The in-memory storage as an app's connector, answering as a test sets it.
pub struct TrackingConnector {
    /// The storage.
    pub storage: Arc<MemoryStorage>,
    /// The clients.
    pub clients: std::sync::Mutex<Vec<std::sync::Weak<StorageConnection>>>,
    /// The credentials.
    pub credentials: std::sync::Mutex<Vec<StorageCredentials>>,
    /// The providers.
    pub providers: std::sync::Mutex<Vec<MemoryStorage>>,
    /// The failure.
    pub failure: std::sync::Mutex<Option<StorageError>>,
    /// Panic in the next attempt, as a bug in connecting would.
    pub panics: AtomicBool,
    /// The attempts.
    pub attempts: tokio::sync::watch::Sender<usize>,
    /// The same clients, counted as they are made and dropped.
    pub counted: Clients,
    /// The held.
    pub held: tokio::sync::Mutex<
        Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>,
    >,
}

#[async_trait::async_trait]
impl StorageConnector for TrackingConnector {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: coven_storage::ProviderAuth,
        device: coven_foundation::id_source::DeviceId,
        publications: Arc<dyn coven_storage::PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.attempts.send_modify(|attempts| *attempts += 1);
        if let Some((entered, resume)) = self.held.lock().await.take() {
            entered.send(()).unwrap();
            resume.await.unwrap();
        }
        assert!(!self.panics.swap(false, Ordering::SeqCst), "connecting panicked");
        if let Some(error) = self.failure.lock().unwrap().take() {
            return Err(error);
        }
        self.credentials.lock().unwrap().push(auth.credentials());
        let provider = self
            .storage
            .connect_device(config, auth)
            .await?
            .with_device(device)
            .with_cooldown(cooldown)
            .with_transfers(transfers);
        let client = provider.with_publication_gate(self.counted.gate(publications.clone()));
        let provider = provider.with_publication_gate(publications);
        let client = client.shared_connection();
        self.providers.lock().unwrap().push(provider);
        self.clients.lock().unwrap().push(Arc::downgrade(&client));
        Ok(client)
    }
    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: coven_storage::S3Credentials,
        store: StoreId,
        runs: &coven_storage::S3DetectionRuns,
        waits: &coven_storage::SetupWaits,
    ) -> coven_storage::S3DetectionRun {
        self.storage.detect_s3(config, credentials, store, runs, waits).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: coven_storage::ProviderAuth,
        store: StoreId,
        waits: &coven_storage::SetupWaits,
    ) -> Result<(), StorageError> {
        self.storage.check_new_store(config, auth, store, waits).await
    }
}

/// Stop sync, which returns once the provider's client is released (E5).
pub async fn stop(f: &TrackedStore) {
    f.connector.counted.stop(&f.handle).await;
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
        .synced_tables(vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("covers", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
        ])
        .namespaces(vec![Namespace::new("covers", Provenance::AppProvided, 1 << 30)])
        .migrations(vec![
            Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,body TEXT NOT NULL)",
            ),
            Migration::addition(
                2,
                "covers",
                "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
            ),
        ])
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
