//! A storage connector over in-memory storage that keeps the runs each S3
//! detection was handed.
use super::*;
use coven_storage::{test_utils::MemoryStorage, PublicationGate, StorageError};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// The in-memory storage as an app's connector, counting its clients and
/// keeping the runs each S3 detection was handed.
pub struct Connector {
    storage: Arc<MemoryStorage>,
    pub clients: Clients,
    /// Each detection's runs, in the order detections ran.
    detections: std::sync::Mutex<Vec<coven_storage::S3DetectionRuns>>,
    /// Cut the next detection short, as a crash cuts one: it confirms no
    /// run gone.
    cut_next_detection: AtomicBool,
}

impl Connector {
    pub fn new(storage: Arc<MemoryStorage>) -> Arc<Self> {
        Arc::new(Self {
            storage,
            clients: Clients::new(),
            detections: std::sync::Mutex::new(Vec::new()),
            cut_next_detection: AtomicBool::new(false),
        })
    }

    /// Detect S3 settings at `location` through `handle`, cut short when
    /// `cut`, and answer the runs the detection was handed.
    pub async fn detect(
        &self,
        handle: &CovenHandle,
        location: StorageConfig,
        cut: bool,
    ) -> coven_storage::S3DetectionRuns {
        self.cut_next_detection.store(cut, Ordering::SeqCst);
        let detected = handle
            .detect_s3_settings(location, "member-key".into(), SecretText::new("secret".into()))
            .await;
        assert_eq!(detected.is_err(), cut, "{:?}", detected.map(drop));
        self.detections.lock().unwrap().last().expect("a detection ran").clone()
    }

    /// Stop `handle`'s sync, which returns after the whole release.
    pub async fn stop(&self, handle: &CovenHandle) {
        self.clients.stop(handle.stop_sync()).await;
    }
}

#[async_trait::async_trait]
impl coven_storage::providers::StorageConnector for Connector {
    fn watch_account(
        &self,
        config: &StorageConfig,
        bugs: &coven_foundation::task::BugSinkRef,
    ) -> Option<coven_storage::providers::AccountWatch> {
        self.storage.watch_account(config, bugs)
    }
    async fn account_label(
        &self,
        auth: coven_storage::ProviderAuth,
        cooldown: Arc<dyn coven_storage::Cooldown>,
    ) -> Result<String, StorageError> {
        self.storage.account_label(auth, cooldown).await
    }
    async fn prepare_cloudkit(
        &self,
        container: &str,
        store: StoreId,
    ) -> Result<StorageConfig, StorageError> {
        self.storage.prepare_cloudkit(container, store).await
    }
    async fn connect(
        &self,
        config: StorageConfig,
        auth: coven_storage::ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<coven_storage::StorageConnection>, StorageError> {
        let gate = self.clients.gate(publications);
        self.storage.connect(config, auth, device, gate, cooldown, transfers).await
    }
    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: coven_storage::S3Credentials,
        store: StoreId,
        runs: &coven_storage::S3DetectionRuns,
        waits: &coven_storage::SetupWaits,
    ) -> coven_storage::S3DetectionRun {
        self.detections.lock().unwrap().push(runs.clone());
        if self.cut_next_detection.swap(false, Ordering::SeqCst) {
            return coven_storage::S3DetectionRun {
                detection: Err(coven_storage::StorageFailure::Network.into()),
                cleaned: Vec::new(),
            };
        }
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
