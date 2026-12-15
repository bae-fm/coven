//! S3 detection and the safety check setup runs (§20.7, §20.8): a run is
//! recorded before its first probe and its record ends once its leftovers are
//! gone, and what the check refuses commits nothing.

use super::*;
use crate::test_support::{fixture_clock, ClosedStore, StoreFixture, TestStore};
use coven_foundation::id_source::DeviceId;
use coven_foundation::id_source::SequentialIds;
use coven_storage::providers::StorageConnector;
use coven_storage::test_utils::{MemoryStorage, DETECTED_S3_SETTINGS};
use coven_storage::{
    NoCooldown, ObjectPrefix, PublicationGate, S3BucketVersioning, S3DetectionRun, S3Profile,
    S3ProfileName, StorageCheck, StorageCheckError, TransferBudget, TransferLimits,
};
use coven_sync::SyncState;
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

fn uncatalogued(profile: Option<S3Profile>) -> StorageConfig {
    bucket("test", profile)
}

/// A new store whose setup reaches its provider through `connector`, on the
/// bucket `storage` serves.
async fn connecting_through(
    storage: &Arc<MemoryStorage>,
    connector: Arc<dyn StorageConnector>,
) -> StoreFixture {
    let closed = ClosedStore::new(storage.clone(), fixture_clock()).await;
    closed.connector(connector).open().await
}

/// Set `f` up at `location` with Ana's key.
async fn setup(
    f: &StoreFixture,
    location: StorageConfig,
) -> Result<StorageSetup, StorageSetupError> {
    let progress = tokio::sync::watch::channel(None).0;
    f.connections
        .setup_s3(location, "member-key".into(), SecretText::new("secret".into()), progress)
        .await
}

async fn detect(f: &StoreFixture, location: StorageConfig) -> S3Detection {
    f.connections
        .detect_s3(location, "member-key".into(), SecretText::new("secret".into()))
        .await
        .unwrap()
}

struct BucketState {
    storage: Arc<MemoryStorage>,
    versioning: Mutex<Result<S3BucketVersioning, Arc<StorageError>>>,
}

#[async_trait::async_trait]
impl StorageConnector for BucketState {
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
        let mut run = self.storage.detect_s3(config, credentials, store, runs, waits).await;
        if let Ok(detection) = &mut run.detection {
            detection.versioning = self.versioning.lock().unwrap().clone();
        }
        run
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

#[tokio::test]
async fn versioning_refusal_commits_nothing_and_preserves_an_existing_connection() {
    let location = uncatalogued(Some(S3Profile::Named(S3ProfileName::CephRgw)));
    let storage = Arc::new(MemoryStorage::builder().location(location.clone()).build().unwrap());
    let connector = Arc::new(BucketState {
        storage: storage.clone(),
        versioning: Mutex::new(Ok(S3BucketVersioning::Enabled)),
    });
    let f = connecting_through(&storage, connector.clone()).await;
    for state in [S3BucketVersioning::Enabled, S3BucketVersioning::Suspended] {
        *connector.versioning.lock().unwrap() = Ok(state);
        assert!(
            matches!(setup(&f, location.clone()).await.unwrap_err(), StorageSetupError::Check(StorageCheckError::S3VersioningUnsupported { state: actual }) if actual == state)
        );
    }
    *connector.versioning.lock().unwrap() = Err(Arc::new(StorageFailure::PermissionDenied.into()));
    assert!(matches!(
        setup(&f, location.clone()).await.unwrap_err(),
        StorageSetupError::Check(StorageCheckError::S3VersioningUnknown { .. })
    ));
    assert_eq!(storage.request_count(), 0);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), None);
    *connector.versioning.lock().unwrap() = Ok(S3BucketVersioning::Disabled);
    setup(&f, location.clone()).await.unwrap();
    // The connection's first pass runs beside the test: count from where
    // its workers have parked, and again once they have taken whatever the
    // refused setup left them.
    f.parked().await;
    let before = storage.request_count();
    *connector.versioning.lock().unwrap() = Ok(S3BucketVersioning::Enabled);
    assert!(matches!(
        setup(&f, location.clone()).await.unwrap_err(),
        StorageSetupError::Check(StorageCheckError::S3VersioningUnsupported { .. })
    ));
    f.parked().await;
    assert_eq!(storage.request_count(), before);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), Some(location));
    f.close().await;
}

#[tokio::test]
async fn an_uncatalogued_endpoint_is_set_up_and_reconnected_with_detected_settings() {
    let detected = uncatalogued(Some(S3Profile::Custom(DETECTED_S3_SETTINGS)));
    let storage = Arc::new(MemoryStorage::builder().location(detected.clone()).build().unwrap());
    let f = connecting_through(&storage, storage.clone()).await;
    let detection = detect(&f, uncatalogued(None)).await;
    assert_eq!(detection.settings, DETECTED_S3_SETTINGS);
    let connected = setup(&f, uncatalogued(None)).await.unwrap();
    assert_eq!(connected.connection.storage, detected);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), Some(detected.clone()));
    // Reconnecting with the same location and no profile reuses the
    // recorded settings rather than refusing a location change.
    let reconnected = setup(&f, uncatalogued(None)).await.unwrap();
    assert_eq!(reconnected.connection.storage, detected);
    assert_eq!(reconnected.restore_code.as_str(), connected.restore_code.as_str());
    assert_eq!(reconnected.restore_code.as_str(), f.codes.restore_code().await.unwrap());
    f.close().await;
}

/// Detecting settings commits only its run's record: no location is
/// recorded, custody keeps no storage credentials, the store still has no
/// storage, and the bucket holds no object of the store once it returns (E5).
#[tokio::test]
async fn detecting_settings_commits_nothing() {
    let location = uncatalogued(Some(S3Profile::Custom(DETECTED_S3_SETTINGS)));
    let storage = Arc::new(MemoryStorage::builder().location(location).build().unwrap());
    let f = connecting_through(&storage, storage.clone()).await;
    let detection = detect(&f, uncatalogued(None)).await;
    assert_eq!(detection.settings, DETECTED_S3_SETTINGS);
    assert!(coven_storage::recorded_config(&f.directory).unwrap().is_none());
    assert!(f.connections.storage_config().await.unwrap().is_none());
    assert!(f.store_keychain().storage_credentials().unwrap().is_none());
    assert_eq!(f.sync_status().latest().await.state, SyncState::NotSynced);
    let left = storage.list(&ObjectPrefix::all(f.id())).await.unwrap();
    assert!(left.is_empty(), "{left:?}");
    f.close().await;
}

/// Memory storage whose service observed no behavior holding, as a server
/// that accepts writes to an occupied name does.
struct Overwrites(Arc<MemoryStorage>);

#[async_trait::async_trait]
impl StorageConnector for Overwrites {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.0.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn detect_s3(
        &self,
        _config: StorageConfig,
        _credentials: S3Credentials,
        _store: StoreId,
        runs: &S3DetectionRuns,
        _waits: &SetupWaits,
    ) -> S3DetectionRun {
        S3DetectionRun::unwritten(
            runs,
            Ok(S3Detection {
                versioning: Ok(S3BucketVersioning::Disabled),
                settings: DETECTED_S3_SETTINGS,
                results: Vec::new(),
            }),
        )
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        self.0.check_new_store(config, auth, store, waits).await
    }
}

#[tokio::test]
async fn a_server_that_overwrites_occupied_names_is_refused_before_anything_is_committed() {
    let storage = Arc::new(
        MemoryStorage::builder()
            .location(uncatalogued(Some(S3Profile::Custom(DETECTED_S3_SETTINGS))))
            .build()
            .unwrap(),
    );
    let f = connecting_through(&storage, Arc::new(Overwrites(storage.clone()))).await;
    for location in
        [uncatalogued(None), uncatalogued(Some(S3Profile::Custom(DETECTED_S3_SETTINGS)))]
    {
        let error = setup(&f, location).await.unwrap_err();
        assert!(
            matches!(
                &error,
                StorageSetupError::Check(StorageCheckError::ProviderCheck {
                    check: StorageCheck::CreateOnce,
                    source,
                }) if source.failure() == StorageFailure::Protocol
            ),
            "{error:?}"
        );
    }
    assert_eq!(storage.request_count(), 0);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), None);
    f.close().await;
}

/// Run an S3 setup of `f`'s location and return every step it reported, as
/// `(step, done, total)`.
async fn recorded_setup(f: &StoreFixture) -> Vec<(StorageSetupStep, u64, u64)> {
    let (progress, watched) = tokio::sync::watch::channel(None);
    f.recorder.watch(watched);
    f.connections
        .setup_s3(
            f.storage().config(),
            "member-key".into(),
            SecretText::new("secret".into()),
            progress,
        )
        .await
        .unwrap();
    f.recorder.seen().into_iter().map(|seen| (seen.step, seen.done, seen.total)).collect()
}

/// Ana's first setup of the Household store, in a bucket whose member keys
/// reach all of it, reports each step it runs, in order, each begun and then
/// done. Her reconnect after this device lost its credentials and reopened
/// checks no bucket and creates nothing: it detects, connects, and finds
/// nothing new to load and no access to record.
#[tokio::test]
async fn setup_reports_each_step_it_runs() {
    use StorageSetupStep::*;
    let f = StoreFixture::new().await;
    assert_eq!(
        recorded_setup(&f).await,
        [
            (CheckingLocation, 0, 1),
            (CheckingLocation, 1, 1),
            (DetectingSettings, 0, 1),
            (DetectingSettings, 1, 1),
            (Connecting, 0, 1),
            (Connecting, 1, 1),
            (CreatingStore, 0, 1),
            (CreatingStore, 1, 1),
        ]
    );
    f.synced().await;
    let f = f.lose_credentials().await;
    assert_eq!(
        recorded_setup(&f).await,
        [
            (DetectingSettings, 0, 1),
            (DetectingSettings, 1, 1),
            (Connecting, 0, 1),
            (Connecting, 1, 1),
        ]
    );
    f.close().await;
}
