//! Storage setup on S3: what it commits and what a failure, a cancel, a
//! crash or a dropped call leaves, and reconnecting a store that was set up
//! (§11.6, §20.8, E5).

use super::*;
use crate::test_support::{fixture_clock, ClosedStore, StoreFixture};
use coven_crypto::custody::{Custody, KeyringCustody, StoreKeychain};
use coven_crypto::SecretBytes;
use coven_database::UndoCause;
use coven_foundation::clock::{Clock, HANG_GUARD};
use coven_storage::test_utils::{Faults, MemoryRequest, MemoryStorage};
use coven_storage::{ObjectPath, ObjectPrefix, StorageCheck, StorageCheckError};
use coven_sync::{
    OperationKind, PendingRecord, PendingSubject, RetryEffect, RetryOutcome, SyncState,
};
use std::time::Duration;

fn overwrites() -> Faults {
    Faults { overwrite_create: true, ..Faults::none() }
}

fn refused_overwriting(error: &StorageSetupError) -> bool {
    matches!(
        error,
        StorageSetupError::Check(StorageCheckError::ProviderCheck {
            check: StorageCheck::CreateOnce,
            source,
        }) if source.failure() == StorageFailure::Protocol
    )
}

fn own_location_required(error: &StorageSetupError) -> bool {
    matches!(
        error,
        StorageSetupError::Storage(source)
            if source.failure() == StorageFailure::OwnLocationRequired
    )
}

/// Set `f` up at `config` with the S3 key `key` and `secret`.
async fn setup_with(
    f: &StoreFixture,
    config: StorageConfig,
    key: &str,
    secret: &str,
) -> Result<StorageSetup, StorageSetupError> {
    let progress = tokio::sync::watch::channel(None).0;
    f.connections.setup_s3(config, key.into(), SecretText::new(secret.into()), progress).await
}

/// A setup of `f`'s S3 location in a future that outlives the borrow, for a
/// task.
fn setup_task(
    f: &StoreFixture,
) -> impl std::future::Future<Output = Result<StorageSetup, StorageSetupError>> + Send + 'static {
    let (connections, config) = (f.connections.clone(), f.storage().config());
    async move {
        let progress = tokio::sync::watch::channel(None).0;
        connections
            .setup_s3(config, "member-key".into(), SecretText::new("secret".into()), progress)
            .await
    }
}

/// Hold the next setup at `at` until the returned sender resumes it, once the
/// returned receiver hears it got there.
fn pause_at(
    f: &StoreFixture,
    at: SetupStop,
) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
    let (entered, reached) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.connections.test_setup_hook(SetupHook::Pause { at, entered, resume: resumed });
    (reached, resume)
}

/// Run `f`'s setup until it is held at `at`, then `act`, then let it go on,
/// returning its result.
async fn setup_acting_at(
    f: &StoreFixture,
    at: SetupStop,
    act: impl std::future::Future<Output = ()>,
) -> Result<StorageSetup, StorageSetupError> {
    let (reached, resume) = pause_at(f, at);
    let setup = f.setup();
    tokio::pin!(setup);
    tokio::select! {
        result = &mut setup => panic!("setup ended before {at:?}: {result:?}"),
        reached = reached => reached.unwrap(),
    }
    act.await;
    resume.send(()).unwrap();
    setup.await
}

#[tokio::test]
async fn repeated_setup_and_sync_requests_do_not_deadlock_credential_refresh() {
    let f = StoreFixture::synced_on_s3().await;
    // Each round has its own generous limit: a deadlock never finishes, while
    // a slow filesystem (Windows CI) only takes longer.
    for round in 0..30 {
        tokio::time::timeout(HANG_GUARD, async {
            let setup = f.setup();
            let request = async {
                tokio::task::yield_now().await;
                f.connections.sync_now();
            };
            let (setup, ()) = tokio::join!(setup, request);
            setup.unwrap();
        })
        .await
        .unwrap_or_else(|_| {
            panic!("round {round}: setup and sync share a consistent credential lock order")
        });
    }
    f.close().await;
}

struct Locations(Vec<Arc<MemoryStorage>>);

#[async_trait::async_trait]
impl StorageConnector for Locations {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        let storage = self
            .0
            .iter()
            .find(|storage| storage.config() == config)
            .ok_or(StorageFailure::InvalidConfiguration.with_source("unknown test location"))?;
        storage.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: coven_storage::S3Credentials,
        store: StoreId,
        runs: &coven_storage::S3DetectionRuns,
        waits: &SetupWaits,
    ) -> coven_storage::S3DetectionRun {
        self.0[0].detect_s3(config, credentials, store, runs, waits).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        self.0[0].check_new_store(config, auth, store, waits).await
    }
}

#[tokio::test]
async fn setup_refuses_another_location_after_lost_credentials_and_reopen() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let mut config = f.storage().config();
    let StorageConfig::S3 { bucket, .. } = &mut config else { unreachable!() };
    *bucket = "destination".into();
    let destination = Arc::new(MemoryStorage::builder().location(config.clone()).build().unwrap());
    let before = f.codes.restore_code().await.unwrap();
    let error = setup_with(&f, config.clone(), "member-key", "secret").await.unwrap_err();
    assert_eq!(error.to_string(), "storage location change is unsupported");
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    let closed = f.close().await;
    StoreKeychain::new(closed.keychain.clone(), closed.id).delete_storage_credentials().unwrap();
    let locations = Locations(vec![closed.storage.clone(), destination.clone()]);
    let f = closed.connector(Arc::new(locations)).open().await;
    let error = setup_with(&f, config, "member-key", "secret").await.unwrap_err();
    assert_eq!(error.to_string(), "storage location change is unsupported");
    assert_eq!(destination.request_count(), 0);
    let recorded = coven_storage::recorded_config(&f.directory).unwrap();
    assert_eq!(recorded, Some(f.storage().config()));
    f.setup().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn setup_rejects_overwriting_providers_before_committing() {
    let f = StoreFixture::new().await;
    f.storage().set_faults(overwrites()).await;
    let error = f.setup().await.unwrap_err();
    assert!(refused_overwriting(&error), "{error:?}");
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert!(matches!(f.codes.restore_code().await, Err(SyncError::NoStorage)));
    assert_eq!(f.sync_status().latest().await.state, SyncState::NotSynced);
    assert!(f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap().is_empty());
    let members = f.database.members().await.unwrap();
    assert!(members.len() == 1 && members[0].access.is_none(), "{members:?}");
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), None);
    f.storage().set_faults(Faults::none()).await;
    setup_with(&f, f.storage().config(), "another-key", "another secret").await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn reconnect_checks_the_provider_and_preserves_the_previous_connection() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let before = f.codes.restore_code().await.unwrap();
    let location = coven_storage::recorded_config(&f.directory).unwrap();
    let objects = f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap();
    f.storage().set_faults(overwrites()).await;
    let error =
        setup_with(&f, f.storage().config(), "replacement", "new secret").await.unwrap_err();
    assert!(refused_overwriting(&error), "{error:?}");
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), location);
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert_eq!(f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap(), objects);
    // The refused setup records no failure, and sync stays stopped.
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    assert_eq!(f.sync_status().latest().await.state, SyncState::Synced);
    assert_eq!(RetryEffect::follow(&f.database).latest().await, RetryEffect::NotSyncing);
    f.storage().set_faults(Faults::none()).await;
    let f = f.lose_credentials().await;
    f.storage().set_faults(overwrites()).await;
    let error = f.setup().await.unwrap_err();
    assert!(refused_overwriting(&error), "{error:?}");
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    assert_eq!(
        f.sync_status().latest().await.state,
        SyncState::SignedOut { provider: CloudProvider::S3, cause: None }
    );
    assert_eq!(f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap(), objects);
    f.storage().set_faults(Faults::none()).await;
    f.setup().await.unwrap();
    f.close().await;
}

#[tokio::test]
async fn failed_setup_claim_keeps_the_running_connection() {
    let f = StoreFixture::synced_on_s3().await;
    let before = f.codes.restore_code().await.unwrap();
    f.storage()
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(f.setup().await.is_err());
    // The failed setup lets the held passes run again; storage keeps
    // refusing until they have taken what is ready.
    f.parked().await;
    f.storage().set_faults(Faults::none()).await;
    assert_eq!(f.codes.restore_code().await.unwrap(), before);
    f.assert_original_connection_uploads().await;
    f.close().await;
}

/// Setup's claim panics while the running connection's passes are held:
/// setup fails with the bug, and the passes run again, as after any failed
/// setup (E15).
#[tokio::test]
async fn a_setup_whose_claim_panics_lets_the_held_passes_run_again() {
    let f = StoreFixture::synced_on_s3().await;
    f.storage()
        .set_faults(Faults { read_panics: [ObjectPath::floor(f.id())].into(), ..Faults::none() })
        .await;
    let failed = f.setup().await.unwrap_err();
    // The held passes run again; storage keeps panicking until they have
    // taken what is ready.
    f.parked().await;
    f.storage().set_faults(Faults::none()).await;
    assert!(matches!(&failed, StorageSetupError::Bug(_)), "{failed:?}");
    f.assert_original_connection_uploads().await;
    f.close().await;
}

/// Ana's phone syncs, and the keychain fails once as a reconnect commits its
/// credentials, past its point of no return: the next connection finishes the
/// reconnect, and the phone syncs on it.
#[tokio::test]
async fn a_reconnect_whose_custody_commit_fails_finishes_on_the_next_connection() {
    let f = StoreFixture::synced_on_s3().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_read(ObjectPath::floor(f.id()), entered, resumed).await;
    {
        let setup = f.setup();
        tokio::pin!(setup);
        tokio::select! {
            result = &mut setup => panic!("setup did not reach its claim: {result:?}"),
            _ = entering => {}
        }
        // Unlock persists its held ring; the following credential read fails.
        f.keychain().fail_operations_after(&[1]);
        resume.send(()).unwrap();
        assert!(matches!(setup.await, Err(StorageSetupError::SecureStorage(_))));
    }
    f.parked().await;
    assert!(!f.candidate_kept(), "the reconnect finished");
    f.assert_uploads().await;
    f.close().await;
}

/// Store key custody that refuses the next persist once.
struct RefusePersist {
    keys: std::sync::Mutex<Option<StoreKeyring>>,
    refuse: std::sync::atomic::AtomicBool,
}

impl Custody<StoreKeyring> for RefusePersist {
    fn unlock(&self) -> Result<Option<StoreKeyring>, KeyError> {
        Ok(self.keys.lock().unwrap().clone())
    }
    fn persist(&self, keys: &StoreKeyring) -> Result<(), KeyError> {
        if self.refuse.swap(false, Ordering::SeqCst) {
            return Err(KeyError::PassphraseAuthentication);
        }
        *self.keys.lock().unwrap() = Some(keys.clone());
        Ok(())
    }
    fn forget(&self) -> Result<(), KeyError> {
        self.keys.lock().unwrap().take();
        Ok(())
    }
    fn close(&self) {
        self.keys.lock().unwrap().take();
    }
}

#[tokio::test]
async fn setup_key_failure_restores_the_separate_saved_values() {
    let f = StoreFixture::new().await;
    let old_code = SecretBytes::new(b"previous saved code".to_vec());
    let old_key = SecretBytes::new(b"previous saved S3 key".to_vec());
    f.person_entries().set_restore_code(&old_code).unwrap();
    f.person_entries().set_s3_credentials(&old_key).unwrap();
    let closed = f.close().await;
    let keychain = Arc::new(StoreKeychain::new(closed.keychain.clone(), closed.id));
    let seeded = Custody::<StoreKeyring>::unlock(&KeyringCustody::new(keychain)).unwrap();
    let f = closed
        .key_custody(Arc::new(RefusePersist {
            keys: std::sync::Mutex::new(seeded),
            refuse: true.into(),
        }))
        .open()
        .await;
    assert!(matches!(
        setup_with(&f, f.storage().config(), "replacement", "secret").await,
        Err(StorageSetupError::SecureStorage(KeyError::PassphraseAuthentication))
    ));
    let person = f.person_entries();
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), old_code.as_bytes());
    assert_eq!(person.s3_credentials().unwrap().unwrap().as_bytes(), old_key.as_bytes());
    assert!(f.store_keychain().storage_credentials().unwrap().is_none());
    assert!(coven_storage::recorded_config(&f.directory).unwrap().is_none());
    f.close().await;
}

/// Reconnect Ana's store with the S3 key `key`, as the app does when she
/// enters another key, recording the steps setup reports.
async fn reconnect_with(
    f: &StoreFixture,
    key: &str,
) -> (Result<StorageSetup, StorageSetupError>, Vec<StorageSetupStep>) {
    let steps = std::sync::Mutex::new(Vec::new());
    let (progress, watched) = tokio::sync::watch::channel(None);
    let setup = f.connections.setup_s3(
        f.storage().config(),
        key.into(),
        SecretText::new(format!("{key} secret")),
        progress,
    );
    let result = coven_foundation::progress::forward(watched, setup, |progress| {
        steps.lock().unwrap().push(progress.step)
    })
    .await;
    (result, steps.into_inner().unwrap())
}

/// The access key custody holds for the store's connection.
fn custody_key(f: &StoreFixture) -> String {
    let kept = f.store_keychain().storage_credentials().unwrap().unwrap();
    let StorageCredentials::S3(keys) = StorageCredentials::decode(kept.as_bytes()).unwrap() else {
        panic!("S3 credentials");
    };
    keys.access_key_id
}

/// A reconnect reaches the provider with the key it was just given, not the
/// one it holds: refused there, it changes nothing, and the store keeps its
/// connection, code and credentials; accepted, its check ran on that key
/// (E5).
#[tokio::test]
async fn a_reconnect_checks_the_provider_with_the_newly_supplied_key() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let code = f.codes.restore_code().await.unwrap();
    let location = coven_storage::recorded_config(&f.directory).unwrap();

    *f.connector().failure.lock().unwrap() = Some(StorageFailure::Authentication.into());
    let (refused, _) = reconnect_with(&f, "replacement").await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(f.codes.restore_code().await.unwrap(), code);
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), location);
    assert_eq!(custody_key(&f), "member-key");

    let connections = f.connector().credentials.lock().unwrap().len();
    reconnect_with(&f, "replacement").await.0.unwrap();
    let checked = f.connector().credentials.lock().unwrap()[connections].clone();
    let StorageCredentials::S3(keys) = checked else { panic!("S3 credentials") };
    assert_eq!(keys.access_key_id, "replacement");
    assert_eq!(custody_key(&f), "replacement");
    f.close().await;
}

/// A reconnect with another key records the member's new access in a
/// `Set access` entry before it commits the key: when that claim fails, the
/// store keeps its old key and code; when it lands, the member's access is
/// the new key's id (E5).
#[tokio::test]
async fn a_reconnect_with_another_key_records_set_access_before_committing_it() {
    let f = StoreFixture::synced_on_s3().await;
    f.stop().await;
    let code = f.codes.restore_code().await.unwrap();
    let next = f.stored_slots().await.into_iter().max().unwrap() + 1;
    f.storage()
        .set_faults(Faults {
            create_failures: [(f.slot_path(next), (StorageFailure::PermissionDenied, 403))].into(),
            ..Faults::none()
        })
        .await;
    let (failed, steps) = reconnect_with(&f, "new-key").await;
    assert!(failed.is_err(), "{failed:?}");
    assert!(steps.contains(&StorageSetupStep::RecordingAccess), "{steps:?}");
    assert_eq!(custody_key(&f), "member-key");
    assert_eq!(f.codes.restore_code().await.unwrap(), code);

    // Past its point of no return, the failed setup starts sync, whose
    // connection attempt tries the refused entry again. Stopping sync ends
    // that attempt while storage still refuses the claim; with sync running,
    // the attempt could claim the entry once storage stops refusing it,
    // before this test looks for it.
    f.stop().await;
    f.storage().set_faults(Faults::none()).await;
    let pending = f.database.pending::<PendingRecord>().await.unwrap();
    let set_access = |subject: &PendingSubject| {
        matches!(subject, PendingSubject::Operation { kind: OperationKind::SetAccess, .. })
    };
    let Some(PendingSubject::Operation { id, .. }) =
        pending.iter().map(|record| record.subject.clone()).find(set_access)
    else {
        panic!("the Set access entry waits: {pending:?}");
    };
    f.advance(Duration::from_secs(1));
    f.connections.start().await.unwrap();
    let steps = f.steps.clone();
    f.database.write_as(move |sql| steps.retry_pending_operation(&sql, id)).await.unwrap();
    f.synced_since(f.now()).await;
    let members = f.database.members().await.unwrap();
    let ana = members.iter().find(|member| member.is_self).unwrap();
    assert_eq!(
        ana.access,
        Some(coven_format::MemberAccess::S3AccessKey { access_key_id: "new-key".into() })
    );
    assert_eq!(custody_key(&f), "new-key");
    f.close().await;
}

fn r2() -> StorageConfig {
    StorageConfig::S3 {
        bucket: "test".into(),
        region: "auto".into(),
        endpoint: Some("https://account.r2.cloudflarestorage.com".parse().unwrap()),
        profile: None,
    }
}

fn aws() -> StorageConfig {
    StorageConfig::S3 {
        bucket: "test".into(),
        region: "us-east-1".into(),
        endpoint: None,
        profile: None,
    }
}

struct ConcurrentSetup {
    storage: Arc<MemoryStorage>,
    listed: tokio::sync::Barrier,
}

#[async_trait::async_trait]
impl StorageConnector for ConcurrentSetup {
    async fn connect(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<StorageConnection>, StorageError> {
        self.storage.connect(config, auth, device, publications, cooldown, transfers).await
    }
    async fn detect_s3(
        &self,
        config: StorageConfig,
        credentials: coven_storage::S3Credentials,
        store: StoreId,
        runs: &coven_storage::S3DetectionRuns,
        waits: &SetupWaits,
    ) -> coven_storage::S3DetectionRun {
        self.storage.detect_s3(config, credentials, store, runs, waits).await
    }
    async fn check_new_store(
        &self,
        config: StorageConfig,
        auth: ProviderAuth,
        store: StoreId,
        waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        self.storage.check_new_store(config, auth, store, waits).await?;
        self.listed.wait().await;
        Ok(())
    }
}

#[tokio::test]
async fn concurrent_setups_after_empty_root_listings_admit_exactly_one_store() {
    let storage = Arc::new(MemoryStorage::builder().location(r2()).build().unwrap());
    storage.set_faults(Faults { hide_listings: true, ..Faults::none() }).await;
    let connector = Arc::new(ConcurrentSetup {
        storage: storage.clone(),
        listed: tokio::sync::Barrier::new(2),
    });
    let open = async || {
        let closed = ClosedStore::new(storage.clone(), fixture_clock()).await;
        closed.connector(connector.clone()).open().await
    };
    let (first, second) = (open().await, open().await);
    let results = tokio::join!(first.setup(), second.setup());
    let results = [results.0, results.1];
    first.close().await;
    second.close().await;
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    let error = results.into_iter().find_map(Result::err).unwrap();
    assert!(own_location_required(&error), "{error:?}");
}

#[tokio::test]
async fn a_store_is_created_only_in_a_bucket_of_its_own() {
    for location in [r2(), aws()] {
        let storage =
            Arc::new(MemoryStorage::builder().location(location.clone()).build().unwrap());
        let first = StoreFixture::on(storage.clone()).await;
        first.setup().await.unwrap();
        // Every member's key reaches the whole bucket, so a second store
        // there is refused before setup writes anything.
        let second = StoreFixture::on(storage.clone()).await;
        let before = storage.request_count();
        let error = second.setup().await.unwrap_err();
        assert!(own_location_required(&error), "{location:?}: {error:?}");
        assert_eq!(storage.request_count(), before);
        assert_eq!(coven_storage::recorded_config(&second.directory).unwrap(), None);
        // Reconnecting reads the location marker, without listing the root.
        first.setup().await.unwrap();
        first.close().await;
        second.close().await;
    }
}

/// Ana's first R2 setup claims its bucket, then loses the network as it reads
/// the floor: it is past its point of no return, so it keeps its location
/// claim and commits nothing yet. Once storage answers, the person's retry has the loop
/// setup started finish it, and a later setup reconnects.
#[tokio::test]
async fn a_setup_failing_past_its_location_claim_finishes_through_the_loop() {
    let storage = Arc::new(MemoryStorage::builder().location(r2()).build().unwrap());
    let f = StoreFixture::on(storage.clone()).await;
    storage
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    assert!(f.setup().await.is_err());
    // The loop's own first attempt has failed on the floor too, and backs off.
    f.parked().await;
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), None);
    storage.check_location_claim(f.id()).await.unwrap();
    storage.set_faults(Faults::none()).await;
    let answer = f.waits.retry_requested().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::Synced { .. }), "{answer:?}");
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), Some(r2()));
    f.setup().await.unwrap();
    f.close().await;
}

/// Ana's first setup, past its point of no return, is refused permission to
/// read the floor, and so is the connection that would finish it: a failure
/// only a person clears holds it, and her retry hears that failure. She fixes
/// the permission at the provider and starts sync, which finishes the setup.
#[tokio::test]
async fn starting_sync_finishes_a_setup_a_refused_permission_held() {
    let f = StoreFixture::new().await;
    f.storage()
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(f.setup().await.is_err());
    f.parked().await;
    assert_eq!(f.database.read(RetryEffect::read).await.unwrap(), RetryEffect::Failed);
    f.storage().set_faults(Faults::none()).await;

    f.connections.start().await.unwrap();

    f.parked().await;
    let config = f.connections.storage_config().await.unwrap();
    assert_eq!(config, Some(f.storage().config()));
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    f.close().await;
}

/// Ana's phone syncs, and she enters another key. Storage refuses the entry
/// recording it, past the reconnect's point of no return. She fixes the
/// permission at the provider and starts sync, which finishes the reconnect:
/// the store syncs with the new key.
#[tokio::test]
async fn starting_sync_finishes_a_refused_reconnect_of_a_syncing_store() {
    let f = StoreFixture::synced_on_s3().await;
    f.parked().await;
    let next = f.stored_slots().await.into_iter().max().unwrap() + 1;
    f.storage()
        .set_faults(Faults {
            create_failures: [(f.slot_path(next), (StorageFailure::PermissionDenied, 403))].into(),
            ..Faults::none()
        })
        .await;
    let (failed, _) = reconnect_with(&f, "new-key").await;
    assert!(failed.is_err(), "{failed:?}");
    f.parked().await;
    f.storage().set_faults(Faults::none()).await;

    f.connections.start().await.unwrap();

    f.parked().await;
    assert!(!f.candidate_kept(), "the reconnect finished");
    assert_eq!(custody_key(&f), "new-key");
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    f.close().await;
}

#[tokio::test]
async fn reconnect_refuses_a_bucket_marker_naming_another_store() {
    let storage = Arc::new(MemoryStorage::builder().location(r2()).build().unwrap());
    let f = StoreFixture::on(storage.clone()).await;
    f.setup().await.unwrap();
    let other = StoreId(uuid::Uuid::from_bytes([0x20; 16]));
    storage.plant_location_marker(Some(other.to_string().into_bytes())).await;
    let error = f.setup().await.unwrap_err();
    assert!(own_location_required(&error), "{error:?}");
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), Some(r2()));
    storage.check_location_claim(other).await.unwrap();
    f.close().await;
}

/// Run setup, setting the store's clock to the end of each wait it arms,
/// so its waits for rate-limited requests pass.
async fn setup_through_waits(f: &StoreFixture) -> Result<StorageSetup, StorageSetupError> {
    let setup = f.setup();
    tokio::pin!(setup);
    let mut seen = f.clock().sleeps_begun();
    loop {
        tokio::select! {
            result = &mut setup => return result,
            (begun, deadline) = f.clock().sleep_begun_after(seen) => {
                seen = begun;
                f.advance(deadline.saturating_sub(f.clock().elapsed()));
            }
        }
    }
}

/// A provider limiting the request rate during setup is waited out (§20.8).
#[tokio::test]
async fn setup_sends_rate_limited_requests_again() {
    let f = StoreFixture::new().await;
    f.storage()
        .set_faults(Faults {
            fail_next: 3,
            failure: StorageFailure::RateLimited,
            response: Some(429),
            ..Faults::none()
        })
        .await;
    let started = f.now();
    setup_through_waits(&f).await.unwrap();
    assert!(f.now() >= started + Duration::from_secs(1 + 2 + 4));
    f.synced().await;
    f.close().await;
}

/// Once its minute of waiting is spent, setup fails with the refusal and
/// commits nothing.
#[tokio::test]
async fn setup_fails_once_its_minute_of_rate_limit_waits_is_spent() {
    let f = StoreFixture::new().await;
    f.storage()
        .set_faults(Faults {
            fail_next: usize::MAX,
            failure: StorageFailure::RateLimited,
            response: Some(429),
            ..Faults::none()
        })
        .await;
    let error = setup_through_waits(&f).await.unwrap_err();
    // The first request is the provider check's create.
    assert!(
        matches!(&error, StorageSetupError::Check(StorageCheckError::ProviderCheck { check: StorageCheck::Create, source })
            if source.failure() == StorageFailure::RateLimited),
        "{error:?}"
    );
    assert!(f.connections.storage_config().await.unwrap().is_none());
    f.close().await;
}

/// Setup reads and writes only under its own store's id, besides the bucket
/// marker it claims (§20.3).
#[tokio::test]
async fn setup_reads_and_writes_only_under_its_stores_folder() {
    let f = StoreFixture::synced_on_s3().await;
    let store = format!("{}/", f.id());
    let trace = f.storage().request_trace();
    assert!(!trace.is_empty());
    for request in trace {
        let name = match &request {
            MemoryRequest::Read(path, _)
            | MemoryRequest::Create(path)
            | MemoryRequest::Replace(path)
            | MemoryRequest::Status(path)
            | MemoryRequest::Delete(path) => path.as_str().to_owned(),
            MemoryRequest::List(prefix) => prefix.as_str().to_owned(),
            MemoryRequest::Other(_) => continue,
        };
        assert!(name.starts_with(&store), "{request:?} is outside the store's folder {store}");
    }
    f.close().await;
}

/// Setup has connected Household and ended its row, but deleting its own
/// credentials from the keychain fails. The provider's secrets stay behind,
/// so the setup call fails with why, after the connection stands; opening
/// the store again deletes them.
#[tokio::test]
async fn a_setup_whose_credentials_cant_be_deleted_fails_to_its_caller() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Finished);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();
    f.keychain().fail_next_operation();
    resume.send(()).unwrap();

    assert!(matches!(setup.await.unwrap(), Err(StorageSetupError::SecureStorage(_))));
    assert!(f.candidate_kept());
    let config = f.connections.storage_config().await.unwrap();
    assert_eq!(config, Some(f.storage().config()));
    let f = f.reopen().await;
    assert!(!f.candidate_kept());
    f.close().await;
}

/// Ana taps Cancel while setup checks the provider. Setup undoes what it
/// wrote and fails with `Cancelled`; `coven_operations` lists it cancelled,
/// and nothing was created or kept.
#[tokio::test]
async fn cancelling_before_the_point_of_no_return_undoes_setup() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Checked);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();

    assert_eq!(f.connections.cancel_setup(), SetupCancellation::Undoing);
    resume.send(()).unwrap();

    assert!(matches!(setup.await.unwrap(), Err(StorageSetupError::Cancelled)));
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Cancelled);
    assert!(!f.created().await);
    assert!(!f.candidate_kept());
    assert_eq!(f.connections.storage_config().await.unwrap(), None);
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    f.close().await;
}

/// Ana taps Cancel right after starting setup, before it has journaled
/// itself. The cancel is kept: setup undoes itself as soon as it has
/// journaled, fails with `Cancelled`, and `coven_operations` lists it
/// cancelled, with nothing created or kept.
#[tokio::test]
async fn cancelling_before_setup_journals_itself_undoes_it() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Called);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();

    assert_eq!(f.connections.cancel_setup(), SetupCancellation::Undoing);
    resume.send(()).unwrap();

    assert!(matches!(setup.await.unwrap(), Err(StorageSetupError::Cancelled)));
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Cancelled);
    assert!(!f.created().await);
    assert!(!f.candidate_kept());
    assert_eq!(f.connections.storage_config().await.unwrap(), None);
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    f.close().await;
}

/// The bytes creation kept as the store's attempt at slot 1.
async fn kept_slot_1(f: &StoreFixture) -> Vec<u8> {
    f.database
        .read_current_attempt::<_, SyncError, _>(|chunks| {
            let mut kept = Vec::new();
            for chunk in chunks {
                kept.extend(chunk?);
            }
            Ok(kept)
        })
        .await
        .unwrap()
}

/// Creating sends slot 1, which creation decided with the creator's key copy
/// in its prefix, byte for byte, and claims Set up storage at slot 2, which
/// records Ana's S3 key as her access (§10.3); nothing follows.
#[tokio::test]
async fn creating_sends_the_kept_slot_1_and_claims_set_up_storage() {
    let f = StoreFixture::new().await;
    let kept = kept_slot_1(&f).await;
    f.setup().await.unwrap();
    assert_eq!(f.storage().read(&f.slot_path(1)).await.unwrap(), kept);
    for number in 1..=2 {
        let status = f.storage().status(&f.slot_path(number)).await.unwrap();
        assert!(status.is_some(), "slot {number}");
    }
    assert!(f.storage().status(&f.slot_path(3)).await.unwrap().is_none());
    let members = f.database.members().await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(
        members[0].access,
        Some(coven_format::MemberAccess::S3AccessKey { access_key_id: "member-key".into() })
    );
    f.close().await;
}

/// Ana's app starts setup twice: the second call is refused while the first
/// runs, so a cancel reaches the setup the app started, and the first
/// finishes.
#[tokio::test]
async fn a_second_setup_call_is_refused_while_one_runs() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Called);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();

    assert!(matches!(f.setup().await, Err(StorageSetupError::SetupRunning)));
    resume.send(()).unwrap();

    setup.await.unwrap().unwrap();
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    f.close().await;
}

/// Ana taps Cancel once setup has passed its point of no return. The cancel
/// says setup is finishing, and it does.
#[tokio::test]
async fn cancelling_past_the_point_of_no_return_lets_setup_finish() {
    let f = StoreFixture::new().await;
    assert_eq!(f.connections.cancel_setup(), SetupCancellation::NoSetup);
    let (reached, resume) = pause_at(&f, SetupStop::Claiming);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();

    assert_eq!(f.connections.cancel_setup(), SetupCancellation::Finishing);
    resume.send(()).unwrap();

    setup.await.unwrap().unwrap();
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    f.close().await;
}

/// Ana's app stops waiting for setup once it has passed its point of no
/// return. Setup keeps going to its end.
#[tokio::test]
async fn a_dropped_setup_keeps_going() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Claiming);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();
    setup.abort();
    assert!(setup.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();

    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    let config = f.connections.storage_config().await.unwrap();
    assert_eq!(config, Some(f.storage().config()));
    f.close().await;
}

/// Ana's first setup stores slot 1 but loses the reply. Setup keeps that
/// claim's path and bytes and settles it: Household is created once, with
/// Ana its one member, and no other store is said to hold slot 1 (E5).
#[tokio::test]
async fn a_setup_whose_slot_1_reply_is_lost_settles_that_claim() {
    let f = StoreFixture::new().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (go, held) = tokio::sync::oneshot::channel();
    let losing = async {
        // The first creation in the store's folder past the point of no
        // return is slot 1: its reply is lost once it is stored.
        f.storage().hold_next_creation(ObjectPrefix::all(f.id()), entered, held).await;
    };
    let result = {
        let setup = setup_acting_at(&f, SetupStop::Claiming, losing);
        tokio::pin!(setup);
        tokio::select! {
            result = &mut setup => panic!("slot 1 was never created: {result:?}"),
            entered = entering => entered.unwrap(),
        }
        f.storage().set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
        go.send(()).unwrap();
        setup.await
    };
    assert!(
        !matches!(&result, Err(StorageSetupError::Storage(error))
            if error.failure() == StorageFailure::StoreExists),
        "{result:?}"
    );
    if result.is_err() {
        f.connections.start().await.unwrap();
    }
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    let members = f.database.members().await.unwrap();
    assert_eq!(members.len(), 1, "{members:?}");
    assert!(members[0].is_self);
    f.close().await;
}

/// Ana's first setup, past its point of no return, finds the bucket claimed
/// for another store as it claims it: the claim is refused with
/// `OwnLocationRequired`, and setup undoes what it made, keeping no location or
/// credentials, claiming no slot and listing itself undone; the store creation
/// made stays on the phone, unsynced (E5, §11.6, §20.3).
#[tokio::test]
async fn a_setup_whose_claim_is_refused_undoes_what_it_made() {
    let f = StoreFixture::new().await;
    let taking = async {
        f.storage().plant_location_marker(Some(b"another store's id".to_vec())).await;
    };
    let result = setup_acting_at(&f, SetupStop::Claiming, taking).await;
    assert!(own_location_required(result.as_ref().unwrap_err()), "{result:?}");
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert!(f.connections.storage_config().await.unwrap().is_none());
    assert!(f.store_keychain().storage_credentials().unwrap().is_none());
    assert!(!f.candidate_kept());
    assert!(matches!(f.ended_setup().await, StorageSetupOutcome::Undone(UndoCause::Failed { .. })));
    assert!(f.stored_slots().await.is_empty());
    f.close().await;
}

/// A claim that lost slot 1 to another installation of the store, or found
/// the location another store's, is refused and setup undoes itself; a
/// failure that may pass (the network, a damaged object) is retried instead
/// (E5, §11.6).
#[test]
fn a_claim_another_installation_won_is_refused_and_a_passing_failure_is_retried() {
    for failure in [StorageFailure::StoreExists, StorageFailure::OwnLocationRequired] {
        assert!(refused(&SyncError::Storage(failure.into())), "{failure:?}");
    }
    for failure in [StorageFailure::Network, StorageFailure::Authentication] {
        assert!(!refused(&SyncError::Storage(failure.into())), "{failure:?}");
    }
}

/// The first setup registers the device under the name it was given; a
/// reconnect after this device lost its credentials keeps that name and
/// claims nothing (E5).
#[tokio::test]
async fn setup_names_the_first_device_and_a_reconnect_keeps_its_name() {
    let f = StoreFixture::new().await;
    f.setup().await.unwrap();
    let names = |members: Vec<coven_sync::MemberInfo>| -> Vec<String> {
        members.into_iter().flat_map(|member| member.devices).map(|device| device.name).collect()
    };
    assert_eq!(names(f.database.members().await.unwrap()), ["Ana's phone"]);
    // Setup starts sync, so the slots are read once its first pass has ended.
    f.parked().await;
    let slots = f.stored_slots().await;

    let f = f.lose_credentials().await;
    f.setup().await.unwrap();
    assert_eq!(names(f.database.members().await.unwrap()), ["Ana's phone"]);
    f.parked().await;
    let listed = f.storage().list(&ObjectPrefix::all(f.id())).await.unwrap();
    // The reconnect starts sync again, and with the clock held its pass has
    // nothing new to write. A claim or a second registration of the device
    // would write a slot, or write slot 1 again.
    assert_eq!(
        f.stored_slots().await,
        slots,
        "slots after the reconnect; storage lists {:?}",
        listed.iter().map(|object| object.path.clone()).collect::<Vec<_>>()
    );
    f.close().await;
}
