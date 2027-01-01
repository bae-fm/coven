//! Every owner of one store's storage connections, opened on in-memory
//! storage as the builder's opening opens them, and the steps tests take on
//! them.

use super::{migrations, namespaces, synced_tables, TrackingConnector};
use crate::{
    record_opened, settle_opened, settle_opened_folders, StorageConnections, StorageSetup,
    StorageSetupError, StorageSetupStep,
};
use coven_crypto::custody::{
    Custody, KeySession, Keychain, KeychainEntries, KeyringCustody, PersonEntries, StoreKeychain,
};
use coven_crypto::{CircleKey, MemberIdentity, SecretText, StoreKey, StoreKeyring};
use coven_database::test_utils::Followed;
use coven_database::{DatabaseBuilder, DbError, FileDatabase, StoreDatabase};
use coven_foundation::clock::{Clock, ClockRef, FixedClock};
use coven_foundation::files::{FileBudget, StoreDir, StoreDirAccess, StoreDirectories, StoreFiles};
use coven_foundation::id_source::{
    CircleId, IdSource, IdSourceRef, KeyId, MemberId, StoreId, UuidIds,
};
use coven_foundation::network_watch::{NetworkSource, NetworkWatch, TestNetwork};
use coven_foundation::progress::RecordingClock;
use coven_foundation::task::HeardBugs;
use coven_kept_objects::KeptObjects;
use coven_storage::providers::{OAuthExchange, OAuthFlow, StorageConnector};
use coven_storage::test_utils::{MemoryCopy, MemoryStorage, SignIn};
use coven_storage::{CloudProvider, Storage, TransferBudget, TransferLimits};
use coven_sync::{
    DeviceCredentials, Files, LastPass, NetworkFollow, OperationSteps, RestoreCodes, Retention,
    RetryOutcome, RetryWaits, SequenceState, SyncError, SyncStatus,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::OnceCell;

/// A clock held at the time a fixture's store is made.
pub fn fixture_clock() -> Arc<FixedClock> {
    Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)))
}

/// New in-memory storage on `provider`, timed by `clock`.
pub fn memory_storage(provider: CloudProvider, clock: Arc<FixedClock>) -> Arc<MemoryStorage> {
    let storage = MemoryStorage::builder()
        .provider(provider)
        .clock(clock)
        .transfer_limits(1024 * 1024, 64 * 1024);
    Arc::new(storage.build().unwrap())
}

/// A closed store that a test process makes once and its tests copy: its files
/// and its keychain's entries. Every copy is the same store, with the same ids
/// and the same keys.
struct MadeStore {
    id: StoreId,
    files: StoreFiles,
    keychain: KeychainEntries,
}

/// A store set up on in-memory storage that a test process makes once and its
/// tests copy, with what the storage held.
type MadeSyncedStore = OnceCell<(MadeStore, MemoryCopy)>;

/// One store on disk with no owner open, everything outside it, and what its
/// next opening is configured with, as an app configures its builder.
pub struct ClosedStore {
    root: tempfile::TempDir,
    /// The store's id.
    pub id: StoreId,
    /// The app's bug sink, which keeps every bug it hears of.
    pub bugs: Arc<HeardBugs>,
    /// This installation's keychain, whose operations a test can fail.
    pub keychain: Arc<Keychain>,
    /// The clock the store runs on.
    pub clock: Arc<FixedClock>,
    /// The in-memory storage setup is given.
    pub storage: Arc<MemoryStorage>,
    /// The tracking connector, which connects unless another replaces it.
    pub tracking: Arc<TrackingConnector>,
    connector: Arc<dyn StorageConnector>,
    sign_in: Option<(OAuthExchange, OAuthFlow)>,
    keys: Arc<dyn Custody<StoreKeyring>>,
    identity: Arc<dyn Custody<MemberIdentity>>,
    ids: IdSourceRef,
    network: TestNetwork,
}

impl ClosedStore {
    /// A store that will reach `storage`, created at `fixture_clock`'s time: a
    /// copy of the one this test process created, so two of them are one
    /// store on two installations.
    pub async fn new(storage: Arc<MemoryStorage>, clock: Arc<FixedClock>) -> Self {
        static CREATED: OnceCell<MadeStore> = OnceCell::const_new();
        let created = CREATED
            .get_or_init(|| async { Box::pin(Self::another(storage.clone())).await.made() })
            .await;
        Self::holding(created, storage, clock)
    }

    /// Create a store of its own that will reach `storage`, at
    /// `fixture_clock`'s time, for a test of two stores: its member, keys and
    /// slot 1, as creating a store decides them.
    pub async fn another(storage: Arc<MemoryStorage>) -> Self {
        let closed = Self::with_no_store(StoreId(UuidIds.new_id()), storage, fixture_clock());
        closed.create().await;
        closed
    }

    /// A copy of `made` that will reach `storage`.
    fn holding(made: &MadeStore, storage: Arc<MemoryStorage>, clock: Arc<FixedClock>) -> Self {
        let closed = Self::with_no_store(made.id, storage, clock);
        closed.directories().publish_store_files(made.id, &made.files).unwrap();
        closed.keychain.add_entries(&made.keychain);
        closed
    }

    /// This store's files and keychain entries, for `holding` to copy.
    fn made(&self) -> MadeStore {
        MadeStore {
            id: self.id,
            files: self.directory().read_files().unwrap(),
            keychain: self.keychain.entries(),
        }
    }

    /// An installation for the store `id`, which it doesn't hold yet.
    fn with_no_store(id: StoreId, storage: Arc<MemoryStorage>, clock: Arc<FixedClock>) -> Self {
        let keychain = Keychain::in_memory("coven-test").expect("a valid service name");
        let store_keychain = Arc::new(StoreKeychain::new(keychain.clone(), id));
        let tracking = TrackingConnector::new(storage.clone());
        Self {
            root: tempfile::tempdir().unwrap(),
            id,
            bugs: HeardBugs::shared(),
            keys: Arc::new(KeyringCustody::new(store_keychain.clone())),
            identity: Arc::new(KeyringCustody::new(store_keychain)),
            keychain,
            clock,
            storage,
            connector: tracking.clone(),
            tracking,
            sign_in: None,
            ids: Arc::new(UuidIds),
            network: TestNetwork::new(true, false),
        }
    }

    /// Connect through `connector` instead.
    pub fn connector(mut self, connector: Arc<dyn StorageConnector>) -> Self {
        self.connector = connector;
        self
    }

    /// Sign in with `sign_in`'s clients and presenter.
    pub fn sign_in(mut self, sign_in: &SignIn) -> Self {
        let exchange = OAuthExchange::new(sign_in.clients(), self.clock.clone());
        let flow = OAuthFlow::new(exchange.clone(), sign_in.presenter.clone());
        self.sign_in = Some((exchange, flow));
        self
    }

    /// Keep the store keys in `custody`.
    pub fn key_custody(mut self, custody: Arc<dyn Custody<StoreKeyring>>) -> Self {
        self.keys = custody;
        self
    }

    /// Keep the member's keys in `custody`.
    pub fn identity_custody(mut self, custody: Arc<dyn Custody<MemberIdentity>>) -> Self {
        self.identity = custody;
        self
    }

    /// The store's directory.
    pub fn directory(&self) -> StoreDir {
        self.directories().store_dir(&self.id)
    }

    fn directories(&self) -> StoreDirectories {
        StoreDirectories::new(self.root.path().to_owned(), self.bugs.clone())
    }

    async fn database(&self, directory: StoreDir, clock: ClockRef) -> StoreDatabase {
        DatabaseBuilder::new(directory, coven_sync::this_build().unwrap())
            .migration_operation(Retention::migration_operation)
            .sync_functions(coven_sync::sync_functions())
            .synced_tables(synced_tables())
            .namespaces(namespaces())
            .migrations(migrations())
            .clock(clock)
            .id_source(self.ids.clone())
            .open()
            .await
            .unwrap()
    }

    async fn create(&self) {
        let directory = self.directories().create_store_dir(self.id, self.ids.as_ref()).unwrap();
        let device = directory.settings().unwrap().device_id;
        let clock: ClockRef = self.clock.clone();
        let database = self.database(directory, clock.clone()).await;
        let member = MemberIdentity::generate(MemberId(self.ids.new_id())).unwrap();
        KeySession::open(self.identity.clone()).unwrap().persist(&member).unwrap();
        StoreKeychain::new(self.keychain.clone(), self.id).set_device_id(device).unwrap();
        let mut ring = StoreKeyring::new(StoreKey::generate(KeyId(self.ids.new_id())).unwrap());
        let (circle, key) = (CircleId(self.ids.new_id()), KeyId(self.ids.new_id()));
        ring.insert_circle_key(CircleKey::generate(circle, key).unwrap()).unwrap();
        KeySession::open(self.keys.clone()).unwrap().persist(&ring).unwrap();
        let creation = coven_sync::Creation {
            store: self.id,
            name: "Household".into(),
            device,
            device_name: "Ana's phone".into(),
            member: &member,
            person: "Ana".into(),
            circle: coven_sync::NewCircle { circle, name: "Private".into(), key },
            circles: Vec::new(),
            ring: &ring,
        };
        coven_sync::decide_creation(&database, creation, coven_sync::creation_operation)
            .await
            .unwrap();
        record_opened(&database, &clock, coven_database::RecordedLocation::None, None)
            .await
            .unwrap();
        database.close().await.unwrap();
    }

    /// Open the store's owners as the builder's opening does.
    pub async fn open(self) -> StoreFixture {
        let recorder = Arc::new(RecordingClock::new(self.clock.clone()));
        let clock: ClockRef = recorder.clone();
        let directory = self.directory();
        let device = directory.settings().unwrap().device_id;
        let database = self.database(directory.clone(), clock.clone()).await;
        let waits = Arc::new(RetryWaits::open(database.clone(), clock.clone()).await.unwrap());
        let keychain = Arc::new(StoreKeychain::new(self.keychain.clone(), self.id));
        let person = Arc::new(PersonEntries::new(self.keychain.clone(), self.id));
        let credentials = Arc::new(DeviceCredentials::new(
            keychain.clone(),
            person.clone(),
            directory.clone(),
            self.sign_in.as_ref().map(|(exchange, _)| exchange.clone()),
        ));
        let keys = Arc::new(KeySession::open(self.keys.clone()).unwrap());
        let identity = Arc::new(KeySession::open(self.identity.clone()).unwrap());
        let location = credentials.location().unwrap();
        let configured = location.is_connected();
        let finishing = settle_opened(&database, &keychain).await.unwrap();
        let folders = settle_opened_folders(&database, &keychain).await.unwrap();
        record_opened(&database, &clock, location, None).await.unwrap();
        let state = Arc::new(SequenceState::new());
        let transfers = Arc::new(TransferBudget::new(TransferLimits::default()));
        let network =
            NetworkWatch::start(&NetworkSource::Test(self.network.clone()), database.bugs())
                .unwrap();
        let objects = KeptObjects::new(database.kept_storage().unwrap(), FileBudget::for_test());
        let files = Files::new(
            FileDatabase::new(database.clone()),
            directory.clone(),
            objects.clone(),
            None,
            state.clone(),
            waits.clone(),
            self.ids.clone(),
            transfers.clone(),
            FileBudget::for_test(),
            clock.clone(),
            network.view(),
        );
        let reach = coven_storage::ComputerReach::of_store(
            None,
            None,
            None,
            waits.network_reports(),
            network.view(),
            clock.clone(),
            database.bugs().clone(),
        );
        let network_follow = NetworkFollow::start(network, waits.clone(), database.clone());
        let steps = OperationSteps::new(
            device,
            identity.clone(),
            self.ids.clone(),
            clock.clone(),
            directory.clone(),
            credentials.clone(),
            waits.clone(),
            state.clone(),
        );
        let codes = RestoreCodes::new(
            directory.clone(),
            database.clone(),
            identity.clone(),
            credentials.clone(),
            Arc::new(coven_sync::StoreIntroduction::new(
                directory.clone(),
                database.clone(),
                device,
                identity.clone(),
                person.clone(),
                state.clone(),
            )),
            objects.clone(),
            reach.clone(),
        );
        let connections = Arc::new(StorageConnections::new(
            database.clone(),
            files.clone(),
            objects,
            identity,
            person,
            credentials,
            codes.clone(),
            state,
            directory.clone(),
            waits.clone(),
            transfers,
            keys,
            self.connector.clone(),
            self.sign_in.as_ref().map(|(_, flow)| flow.clone()),
            self.sign_in.as_ref().map(|(exchange, _)| exchange.clone()),
            None,
            None,
            configured,
            None,
            reach,
            None,
            keychain,
            finishing,
            device,
            self.ids.clone(),
            clock,
        ));
        connections.resume_folder_creations(folders);
        StoreFixture {
            closed: self,
            recorder,
            directory,
            database,
            waits,
            files,
            codes,
            steps: Arc::new(steps),
            connections,
            network_follow,
        }
    }
}

/// Every owner of one store's storage connections, built as the builder's
/// opening builds them.
pub struct StoreFixture {
    closed: ClosedStore,
    /// The owners' clock: the store's time, recording the steps of a setup
    /// whose watch a test hands it.
    pub recorder: Arc<RecordingClock<StorageSetupStep>>,
    /// The store's directory.
    pub directory: StoreDir,
    /// The open database.
    pub database: StoreDatabase,
    /// The retry waits.
    pub waits: Arc<RetryWaits>,
    /// The store's files.
    pub files: Files,
    /// The restore codes.
    pub codes: RestoreCodes,
    /// The store's operation steps, which an app's write runs.
    pub steps: Arc<OperationSteps>,
    /// The storage connections.
    pub connections: Arc<StorageConnections>,
    network_follow: NetworkFollow,
}

impl StoreFixture {
    /// A new store that will reach in-memory S3 storage, not opened yet.
    pub async fn closed() -> ClosedStore {
        let clock = fixture_clock();
        ClosedStore::new(memory_storage(CloudProvider::S3, clock.clone()), clock).await
    }

    /// A new store on in-memory S3 storage, opened with no storage set up.
    pub async fn new() -> Self {
        Self::closed().await.open().await
    }

    /// A new store that will reach `storage`, opened with no storage set up.
    pub async fn on(storage: Arc<MemoryStorage>) -> Self {
        ClosedStore::new(storage, fixture_clock()).await.open().await
    }

    /// A store set up on in-memory S3 storage that syncs, its last pass ended:
    /// a copy of the one this test process set up.
    pub async fn synced_on_s3() -> Self {
        static SYNCED: MadeSyncedStore = OnceCell::const_new();
        Self::copy_synced(&SYNCED, CloudProvider::S3, async || {
            let f = Self::new().await;
            f.setup().await.unwrap();
            f
        })
        .await
    }

    /// A copy of the store set up on `provider` that `made` keeps, whose sync
    /// has started and ended a pass. The first call sets the store up with
    /// `set_up`.
    async fn copy_synced(
        made: &MadeSyncedStore,
        provider: CloudProvider,
        set_up: impl AsyncFnOnce() -> Self,
    ) -> Self {
        let (store, held) = made
            .get_or_init(|| {
                Box::pin(async {
                    let f = set_up().await;
                    f.synced().await;
                    let closed = f.close().await;
                    (closed.made(), closed.storage.copy().await)
                })
            })
            .await;
        let clock = fixture_clock();
        let storage = memory_storage(provider, clock.clone());
        storage.hold(held).await;
        let f = ClosedStore::holding(store, storage, clock).open().await;
        f.connections.start().await.unwrap();
        let passed = f.waits.retry_requested().await.unwrap().await;
        assert!(matches!(passed, RetryOutcome::Synced { .. }), "{passed:?}");
        f
    }

    /// A new store on in-memory CloudKit storage, not set up yet.
    pub async fn new_on_cloudkit() -> Self {
        let clock = fixture_clock();
        let storage = memory_storage(CloudProvider::CloudKit, clock.clone());
        ClosedStore::new(storage, clock).await.open().await
    }

    /// A store set up on in-memory CloudKit storage that syncs, its last pass
    /// ended: a copy of the one this test process set up.
    pub async fn synced_on_cloudkit() -> Self {
        static SYNCED: MadeSyncedStore = OnceCell::const_new();
        Self::copy_synced(&SYNCED, CloudProvider::CloudKit, async || {
            let f = Self::new_on_cloudkit().await;
            let progress = tokio::sync::watch::channel(None).0;
            f.connections.setup_cloudkit("container", progress).await.unwrap();
            f
        })
        .await
    }

    /// Close the store's owners in the handle's order.
    pub async fn close(self) -> ClosedStore {
        let (closed, answered) = self.close_answered().await;
        answered.unwrap();
        closed
    }

    /// `close`, for a store whose connections answer closing with a failure:
    /// that answer beside the closed store.
    pub async fn close_answered(self) -> (ClosedStore, Result<(), SyncError>) {
        let Self { closed, database, files, connections, network_follow, .. } = self;
        database.begin_close();
        network_follow.close().await;
        let answered = connections.close().await;
        files.close().await;
        drop(connections);
        database.close().await.unwrap();
        (closed, answered)
    }

    /// Close the store's owners and open them again, as the app's next
    /// launch does.
    pub async fn reopen(self) -> Self {
        self.close().await.open().await
    }

    /// Close the store, delete this device's storage credentials as the
    /// person deleting the keychain entry does, and open the store again: its
    /// location stays recorded, with no storage set up on this device.
    pub async fn lose_credentials(self) -> Self {
        let closed = self.close().await;
        StoreKeychain::new(closed.keychain.clone(), closed.id)
            .delete_storage_credentials()
            .unwrap();
        closed.open().await
    }

    /// Set the store up on the in-memory S3 storage.
    pub async fn setup(&self) -> Result<StorageSetup, StorageSetupError> {
        self.connections
            .setup_s3(
                self.closed.storage.config(),
                "member-key".into(),
                SecretText::new("secret".into()),
                tokio::sync::watch::channel(None).0,
            )
            .await
    }

    /// The store's id.
    pub fn id(&self) -> StoreId {
        self.closed.id
    }

    /// The in-memory storage.
    pub fn storage(&self) -> &Arc<MemoryStorage> {
        &self.closed.storage
    }

    /// The tracking connector.
    pub fn connector(&self) -> &Arc<TrackingConnector> {
        &self.closed.tracking
    }

    /// This installation's keychain, whose operations a test can fail.
    pub fn keychain(&self) -> &Arc<Keychain> {
        &self.closed.keychain
    }

    /// This installation's device-only entries for the store.
    pub fn store_keychain(&self) -> StoreKeychain {
        StoreKeychain::new(self.closed.keychain.clone(), self.closed.id)
    }

    /// The person's entries for the store, as this installation sees them.
    pub fn person_entries(&self) -> PersonEntries {
        PersonEntries::new(self.closed.keychain.clone(), self.closed.id)
    }

    /// The app's bug sink, which keeps every bug it hears of.
    pub fn bugs(&self) -> &Arc<HeardBugs> {
        &self.closed.bugs
    }

    /// The store's time.
    pub fn now(&self) -> SystemTime {
        self.closed.clock.now()
    }

    /// The store's clock.
    pub fn clock(&self) -> &Arc<FixedClock> {
        &self.closed.clock
    }

    /// Move the store's clock on.
    pub fn advance(&self, duration: Duration) {
        self.closed.clock.set(self.now() + duration);
    }

    /// Wait until the network follower, then the connection attempt, the
    /// sync loop and the upload worker, those running, have each parked
    /// again.
    pub async fn parked(&self) {
        self.network_follow.parked_from_now().await;
        self.connections.parked().await;
    }

    /// Stop sync, which returns once the tracking connector's client is
    /// released (E5).
    pub async fn stop(&self) {
        self.closed.tracking.counted.stop(self.connections.stop()).await;
    }

    /// Ask sync to stop, in a task of its own.
    pub fn stopping(&self) -> tokio::task::JoinHandle<Result<(), SyncError>> {
        let connections = self.connections.clone();
        tokio::spawn(async move { connections.stop().await })
    }

    /// What the last pass left, as `coven_sync_status` shows it now.
    pub async fn shown(&self) -> Option<LastPass> {
        LastPass::follow(&self.database).latest().await
    }

    /// Wait until the last pass is one `expected` accepts.
    pub async fn last_pass(
        &self,
        expected: impl FnMut(&Option<LastPass>) -> bool,
    ) -> Option<LastPass> {
        LastPass::follow(&self.database).wait_for(expected).await
    }

    /// Wait for a pass to end synced, where the last pass before it was none,
    /// a failure, or the first after setup.
    pub async fn synced(&self) {
        self.last_pass(|last| *last == Some(LastPass::Synced)).await;
    }

    /// The sync state and last synced time, followed as an app's live query
    /// follows `coven_sync_state`.
    pub fn sync_status(&self) -> Followed<SyncStatus, DbError> {
        Followed::new(self.database.subscribe(SyncStatus::live()))
    }

    /// Wait for a pass that ended synced at `at` or later, by the store's
    /// clock: where the last pass may already be synced, the test moves the
    /// clock first, and the last synced time shows the pass after.
    pub async fn synced_since(&self, at: SystemTime) {
        self.sync_status().wait_for(|status| status.last_synced >= Some(at)).await;
    }

    /// The connection made first still signs with the key setup gave it, and
    /// uploads a write.
    pub async fn assert_original_connection_uploads(&self) {
        assert!(self.connector().clients.lock().unwrap()[0].upgrade().is_some());
        let provider = self.connector().providers.lock().unwrap()[0].clone();
        let key = provider.s3_credentials().await.unwrap();
        assert_eq!(key.access_key_id, "member-key");
        self.assert_uploads().await;
    }

    /// The connection there is uploads a write.
    pub async fn assert_uploads(&self) {
        self.advance(Duration::from_secs(1));
        self.database
            .write(|sql| {
                sql.execute("INSERT INTO notes VALUES('retained','still connected')", [])?;
                Ok(())
            })
            .await
            .unwrap();
        self.synced_since(self.now()).await;
        assert!(self.database.test_queued_writes().await.unwrap().is_empty());
    }
}
