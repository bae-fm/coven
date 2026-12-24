//! A storage connector over in-memory storage that a test answers for: it
//! fails, holds or panics a connection attempt, keeps the clients it makes
//! and counts those dropped. Stopping sync returns after its release, which
//! finishes the active pass and the connection's transfers, drops the
//! provider's client, then records the location as custody holds it (E5);
//! a test checks that release through the drop.

use coven_foundation::id_source::{DeviceId, StoreId};
use coven_storage::providers::StorageConnector;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::{
    Cooldown, ObjectPath, ProviderAuth, PublicationGate, S3Credentials, S3DetectionRun,
    S3DetectionRuns, SetupWaits, StorageConfig, StorageConnection, StorageCredentials,
    StorageError, TransferBudget,
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

/// The clients a connector made, and how many of them have been dropped.
pub struct Clients {
    made: AtomicUsize,
    dropped: Arc<tokio::sync::watch::Sender<usize>>,
}

impl Default for Clients {
    fn default() -> Self {
        Self { made: AtomicUsize::new(0), dropped: Arc::new(tokio::sync::watch::channel(0).0) }
    }
}

impl Clients {
    /// No client made yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The publication gate for one new client, around `gate`: only the
    /// client holds it, so it drops with the client and counts it dropped.
    pub fn gate(&self, gate: Arc<dyn PublicationGate>) -> Arc<dyn PublicationGate> {
        self.made.fetch_add(1, Ordering::SeqCst);
        Arc::new(ClientGate { gate, dropped: self.dropped.clone() })
    }

    /// Wait until `count` clients have been dropped.
    pub async fn dropped(&self, count: usize) {
        let mut dropped = self.dropped.subscribe();
        coven_foundation::clock::within(dropped.wait_for(|n| *n >= count))
            .await
            .unwrap_or_else(|| panic!("{count} clients dropped"))
            .unwrap();
    }

    /// Wait until every client made so far has been dropped: a handle
    /// still holding one, such as a closed read-only handle not yet
    /// dropped, holds this until it is.
    pub async fn released(&self) {
        self.dropped(self.made.load(Ordering::SeqCst)).await;
    }

    /// Stop sync with `stopping`, whose connection is one of these clients:
    /// it returns once the whole release is done, every client dropped.
    pub async fn stop<E: std::fmt::Debug>(
        &self,
        stopping: impl std::future::Future<Output = Result<(), E>>,
    ) {
        stopping.await.unwrap();
        assert_eq!(
            *self.dropped.borrow(),
            self.made.load(Ordering::SeqCst),
            "stopping returned before its release"
        );
    }
}

struct ClientGate {
    gate: Arc<dyn PublicationGate>,
    dropped: Arc<tokio::sync::watch::Sender<usize>>,
}

impl PublicationGate for ClientGate {
    fn check(&self, path: &ObjectPath) -> Result<(), StorageError> {
        self.gate.check(path)
    }
}

impl Drop for ClientGate {
    fn drop(&mut self) {
        self.dropped.send_modify(|dropped| *dropped += 1);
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

impl TrackingConnector {
    /// A connector over `storage` that answers every attempt.
    pub fn new(storage: Arc<MemoryStorage>) -> Arc<Self> {
        Arc::new(Self {
            storage,
            clients: std::sync::Mutex::new(Vec::new()),
            credentials: std::sync::Mutex::new(Vec::new()),
            providers: std::sync::Mutex::new(Vec::new()),
            failure: std::sync::Mutex::new(None),
            panics: AtomicBool::new(false),
            attempts: tokio::sync::watch::channel(0).0,
            counted: Clients::new(),
            held: tokio::sync::Mutex::new(None),
        })
    }
}

#[async_trait::async_trait]
impl StorageConnector for TrackingConnector {
    async fn prepare_cloudkit(
        &self,
        container: &str,
        store: StoreId,
    ) -> Result<StorageConfig, StorageError> {
        self.storage.prepare_cloudkit(container, store).await
    }
    fn watch_account(
        &self,
        config: &StorageConfig,
        bugs: &coven_foundation::task::BugSinkRef,
    ) -> Option<coven_storage::providers::AccountWatch> {
        self.storage.watch_account(config, bugs)
    }
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn Cooldown>,
        transfers: Arc<TransferBudget>,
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
        credentials: S3Credentials,
        store: StoreId,
        runs: &S3DetectionRuns,
        waits: &SetupWaits,
    ) -> S3DetectionRun {
        self.storage.detect_s3(config, credentials, store, runs, waits).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        self.storage.check_new_store(config, auth, store, waits).await
    }
}
