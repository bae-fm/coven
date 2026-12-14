//! An S3 detection run is recorded before its first probe, and its record
//! ends once its leftovers are gone (§20.7).

use super::*;
use crate::storage::attempt::tests::TestStore;
use coven_foundation::id_source::DeviceId;
use coven_foundation::id_source::SequentialIds;
use coven_storage::providers::StorageConnector;
use coven_storage::test_utils::{MemoryStorage, DETECTED_S3_SETTINGS};
use coven_storage::{
    NoCooldown, PublicationGate, S3DetectionRun, S3Profile, TransferBudget, TransferLimits,
};
use std::sync::Mutex;

fn bucket(name: &str, profile: Option<S3Profile>) -> StorageConfig {
    StorageConfig::S3 {
        bucket: name.into(),
        region: "us-east-1".into(),
        endpoint: Some("http://localhost:9000".parse().unwrap()),
        profile,
    }
}

/// The bucket the memory service serves, with its detected settings.
fn served() -> StorageConfig {
    bucket("test", Some(S3Profile::Custom(DETECTED_S3_SETTINGS)))
}

fn credentials() -> S3Credentials {
    S3Credentials {
        access_key_id: "member-key".into(),
        secret_access_key: SecretText::new("secret".into()),
    }
}

/// The memory service, keeping the runs each detection was handed.
struct Detecting {
    storage: MemoryStorage,
    detections: Mutex<Vec<S3DetectionRuns>>,
    /// Names each detection's run.
    ids: IdSourceRef,
    /// Cut the next detection short, as a crash cuts one: it confirms no run
    /// gone.
    cut: Mutex<bool>,
}

impl Detecting {
    fn new() -> Self {
        let storage = MemoryStorage::builder().location(served()).build().unwrap();
        Self {
            storage,
            detections: Mutex::new(Vec::new()),
            ids: Arc::new(SequentialIds::new()),
            cut: Mutex::new(false),
        }
    }

    /// Detect at `location` as `store`'s next run, cut short when `cut`, and
    /// answer the runs the detection was handed.
    async fn detect(
        &self,
        store: &TestStore,
        location: &StorageConfig,
        cut: bool,
    ) -> S3DetectionRuns {
        *self.cut.lock().unwrap() = cut;
        let detected = detect_recorded(
            &store.database,
            self,
            store.id,
            &self.ids,
            location,
            credentials(),
            &SetupWaits::default(),
        )
        .await;
        assert_eq!(detected.is_err(), cut, "{:?}", detected.map(drop));
        self.detections.lock().unwrap().last().expect("a detection ran").clone()
    }
}

#[async_trait::async_trait]
impl StorageConnector for Detecting {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.storage.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: S3Credentials,
        store: StoreId,
        runs: &S3DetectionRuns,
        waits: &SetupWaits,
    ) -> S3DetectionRun {
        self.detections.lock().unwrap().push(runs.clone());
        if std::mem::take(&mut *self.cut.lock().unwrap()) {
            return S3DetectionRun {
                detection: Err(StorageFailure::Network.into()),
                cleaned: Vec::new(),
            };
        }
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

/// Ana's app detects her bucket's settings and is killed mid-detection. Her
/// detection's run was recorded before its first probe, so after she reopens
/// the store the next detection there is handed that run to clean up after;
/// once it confirms the run's leftovers gone, the record ends and no later
/// detection is handed it again (§20.7).
#[tokio::test]
async fn a_cut_detection_run_is_handed_to_the_next_detection_after_reopening() {
    let service = Detecting::new();
    let location = bucket("test", None);
    let store = TestStore::new().await;
    let cut = service.detect(&store, &location, true).await;
    assert!(cut.earlier.is_empty());

    let store = store.reopen().await;
    let next = service.detect(&store, &location, false).await;
    assert_eq!(next.earlier, [cut.run]);
    let last = service.detect(&store, &location, false).await;
    assert!(last.earlier.is_empty(), "{last:?}");
}

/// A detection run cut short where the store's own bucket is ends once the
/// store connects there, which removes what it left; one cut short at another
/// bucket stays recorded for a detection there (§20.7).
#[tokio::test]
async fn connecting_ends_the_detection_runs_recorded_at_its_bucket() {
    let service = Detecting::new();
    let store = TestStore::new().await;
    let here = bucket("test", None);
    let elsewhere = bucket("elsewhere", None);
    service.detect(&store, &here, true).await;
    let away = service.detect(&store, &elsewhere, true).await;

    let connection = service
        .storage
        .connect(
            served(),
            ProviderAuth::S3(credentials()),
            DeviceId(1),
            Arc::new(crate::storage::NoPublications),
            Arc::new(NoCooldown),
            Arc::new(TransferBudget::new(TransferLimits::default())),
        )
        .await
        .unwrap();
    end_detection_runs(&store.database, store.id, &served(), &connection).await.unwrap();

    let left = service.detect(&store, &here, false).await;
    assert!(left.earlier.is_empty(), "{left:?}");
    let there = service.detect(&store, &elsewhere, false).await;
    assert_eq!(there.earlier, [away.run]);
}
