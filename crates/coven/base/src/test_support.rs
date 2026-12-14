//! What tests of one store's storage owners are built from: a database alone
//! for a test of one part, and every owner of one store on in-memory storage
//! for a test of the storage connections.

use crate::{
    record_opened, settle_opened, settle_opened_folders, StorageConnections, StorageSetup,
    StorageSetupError, StorageSetupStep,
};
use coven_crypto::custody::{KeySession, Keychain, KeyringCustody, PersonEntries, StoreKeychain};
use coven_crypto::{CircleKey, MemberIdentity, SecretText, StoreKey, StoreKeyring};
use coven_database::{
    DatabaseBuilder, FileColumn, FileDatabase, Migration, Namespace, Provenance, RowIdentity,
    StoreDatabase, SyncedTable,
};
use coven_foundation::clock::{Clock, FixedClock};
use coven_foundation::files::{FileBudget, StoreDir, StoreDirAccess, StoreDirectories};
use coven_foundation::id_source::{
    CircleId, IdSource, IdSourceRef, KeyId, MemberId, SequentialIds, StoreId, UuidIds,
};
use coven_foundation::network_watch::{NetworkSource, NetworkWatch, TestNetwork};
use coven_foundation::progress::RecordingClock;
use coven_foundation::task::HeardBugs;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::{Storage, TransferBudget, TransferLimits};
use coven_sync::{
    DeviceCredentials, Files, NetworkFollow, RestoreCodes, RetryWaits, SequenceState, SequenceSync,
};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

mod connector;
pub use connector::{Clients, TrackingConnector};

/// The synced tables of a store on in-memory storage.
pub fn synced_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("covers", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
    ]
}

/// The file namespaces of a store on in-memory storage.
pub fn namespaces() -> Vec<Namespace> {
    vec![Namespace::new("covers", Provenance::AppProvided, 1 << 30)]
}

/// The migrations of a store on in-memory storage.
pub fn migrations() -> Vec<Migration> {
    vec![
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
    ]
}

/// One store's database alone, for a test of a part of the storage
/// connections.
pub struct TestStore {
    _root: tempfile::TempDir,
    /// The store's directory.
    pub directory: StoreDir,
    /// The store's id.
    pub id: StoreId,
    /// The open database.
    pub database: StoreDatabase,
    /// The app's bug sink, which keeps every bug it hears of.
    pub bugs: Arc<HeardBugs>,
}

impl TestStore {
    /// A new store with one local table and no sync history.
    pub async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bugs = HeardBugs::shared();
        let id = StoreId(uuid::Uuid::from_u128(1));
        let directory = StoreDirectories::new(root.path().to_owned(), bugs.clone())
            .create_store_dir(id, &SequentialIds::new())
            .unwrap();
        let database = open_local(directory.clone()).await;
        Self { _root: root, directory, id, database, bugs }
    }

    /// Close the database and open it again, as the app's next launch does.
    pub async fn reopen(self) -> Self {
        let Self { _root, directory, id, database, bugs } = self;
        database.close().await.unwrap();
        let database = open_local(directory.clone()).await;
        Self { _root, directory, id, database, bugs }
    }
}

async fn open_local(directory: StoreDir) -> StoreDatabase {
    DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![])
        .migrations(vec![Migration::addition(1, "local", "SELECT 1")])
        .open()
        .await
        .unwrap()
}

/// What outlives closing a [`StoreFixture`]'s owners: the store on disk and
/// everything outside it.
struct Installation {
    root: tempfile::TempDir,
    bugs: Arc<HeardBugs>,
    id: StoreId,
    keychain: Arc<Keychain>,
    ids: IdSourceRef,
    clock: Arc<FixedClock>,
    recorder: Arc<RecordingClock<StorageSetupStep>>,
    network: TestNetwork,
    storage: Arc<MemoryStorage>,
    connector: Arc<TrackingConnector>,
}

impl Installation {
    fn directories(&self) -> StoreDirectories {
        StoreDirectories::new(self.root.path().to_owned(), self.bugs.clone())
    }

    async fn database(&self, directory: StoreDir) -> StoreDatabase {
        DatabaseBuilder::new(directory, coven_sync::BUILD)
            .migration_operation(SequenceSync::migration_operation)
            .sync_functions(coven_sync::sync_functions())
            .synced_tables(synced_tables())
            .namespaces(namespaces())
            .migrations(migrations())
            .clock(self.recorder.clone())
            .id_source(self.ids.clone())
            .open()
            .await
            .unwrap()
    }

    fn store_keychain(&self) -> Arc<StoreKeychain> {
        Arc::new(StoreKeychain::new(self.keychain.clone(), self.id))
    }

    /// Make the store, closed: its member, keys and slot 1, as creating a
    /// store decides them.
    async fn create(&self) {
        let directory = self.directories().create_store_dir(self.id, self.ids.as_ref()).unwrap();
        let device = directory.settings().unwrap().device_id;
        let database = self.database(directory).await;
        let keychain = self.store_keychain();
        let member = MemberIdentity::generate(MemberId(self.ids.new_id())).unwrap();
        KeySession::open(Arc::new(KeyringCustody::new(keychain.clone())))
            .unwrap()
            .persist(&member)
            .unwrap();
        keychain.set_device_id(device).unwrap();
        let mut ring = StoreKeyring::new(StoreKey::generate(KeyId(self.ids.new_id())).unwrap());
        let (circle, key) = (CircleId(self.ids.new_id()), KeyId(self.ids.new_id()));
        ring.insert_circle_key(CircleKey::generate(circle, key).unwrap()).unwrap();
        KeySession::open(Arc::new(KeyringCustody::new(keychain))).unwrap().persist(&ring).unwrap();
        let creation = coven_sync::Creation {
            store: self.id,
            name: "Loop".into(),
            device,
            device_name: "Test device".into(),
            member: &member,
            person: "Ana".into(),
            circle: coven_sync::NewCircle { circle, name: "Private".into(), key },
            circles: Vec::new(),
            ring: &ring,
        };
        coven_sync::decide_creation(&database, creation).await.unwrap();
        record_opened(
            &database,
            &(self.recorder.clone() as coven_foundation::clock::ClockRef),
            coven_database::RecordedLocation::None,
            None,
        )
        .await
        .unwrap();
        database.close().await.unwrap();
    }

    /// Open the store's owners as the builder's opening does.
    async fn open(self) -> StoreFixture {
        let clock: coven_foundation::clock::ClockRef = self.recorder.clone();
        let directory = self.directories().store_dir(&self.id);
        let device = directory.settings().unwrap().device_id;
        let database = self.database(directory.clone()).await;
        let waits = Arc::new(RetryWaits::open(database.clone(), clock.clone()).await.unwrap());
        let keychain = self.store_keychain();
        let person = Arc::new(PersonEntries::new(self.keychain.clone(), self.id));
        let credentials = Arc::new(DeviceCredentials::new(
            keychain.clone(),
            person.clone(),
            directory.clone(),
            None,
        ));
        let keys = Arc::new(
            KeySession::<StoreKeyring>::open(Arc::new(KeyringCustody::new(keychain.clone())))
                .unwrap(),
        );
        let identity = Arc::new(
            KeySession::<MemberIdentity>::open(Arc::new(KeyringCustody::new(keychain.clone())))
                .unwrap(),
        );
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
        let files = Files::new(
            FileDatabase::new(database.clone()),
            directory.clone(),
            None,
            state.clone(),
            waits.clone(),
            self.ids.clone(),
            transfers.clone(),
            FileBudget::for_test(),
            clock.clone(),
            network.view(),
        );
        let network_follow = NetworkFollow::start(network, waits.clone(), database.clone());
        let codes = RestoreCodes::new(
            directory.clone(),
            database.clone(),
            identity.clone(),
            credentials.clone(),
        );
        let connections = Arc::new(StorageConnections::new(
            database.clone(),
            files.clone(),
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
            None,
            None,
            None,
            None,
            configured,
            keychain,
            finishing,
            device,
            self.ids.clone(),
            clock,
        ));
        connections.resume_folder_creations(folders);
        StoreFixture {
            installation: self,
            directory,
            database,
            waits,
            files,
            codes,
            connections,
            network_follow,
        }
    }
}

/// Every owner of one store's storage connections, built as the builder's
/// opening builds them, on in-memory storage through a [`TrackingConnector`].
pub struct StoreFixture {
    installation: Installation,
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
    /// The storage connections.
    pub connections: Arc<StorageConnections>,
    network_follow: NetworkFollow,
}

impl StoreFixture {
    /// A new store opened with no storage set up.
    pub async fn new() -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let storage = Arc::new(
            MemoryStorage::builder()
                .clock(clock.clone())
                .transfer_limits(1024 * 1024, 64 * 1024)
                .build()
                .unwrap(),
        );
        let installation = Installation {
            root: tempfile::tempdir().unwrap(),
            bugs: HeardBugs::shared(),
            id: StoreId(UuidIds.new_id()),
            keychain: Keychain::in_memory("coven-test").unwrap(),
            ids: Arc::new(UuidIds),
            recorder: Arc::new(RecordingClock::new(clock.clone())),
            clock,
            network: TestNetwork::new(true, false),
            connector: TrackingConnector::new(storage.clone()),
            storage,
        };
        installation.create().await;
        installation.open().await
    }

    /// Close the store's owners and open them again, as the app's next
    /// launch does.
    pub async fn reopen(self) -> Self {
        self.close().await.open().await
    }

    async fn close(self) -> Installation {
        let Self { installation, database, files, connections, network_follow, .. } = self;
        network_follow.close().await;
        connections.close().await.unwrap();
        files.close().await;
        drop(connections);
        database.close().await.unwrap();
        installation
    }

    /// Set the store up on the in-memory S3 storage.
    pub async fn setup(&self) -> Result<StorageSetup, StorageSetupError> {
        self.connections
            .setup_s3(
                self.installation.storage.config(),
                "member-key".into(),
                SecretText::new("secret".into()),
                tokio::sync::watch::channel(None).0,
            )
            .await
    }

    /// The store's id.
    pub fn id(&self) -> StoreId {
        self.installation.id
    }

    /// The in-memory storage.
    pub fn storage(&self) -> &Arc<MemoryStorage> {
        &self.installation.storage
    }

    /// The connector.
    pub fn connector(&self) -> &Arc<TrackingConnector> {
        &self.installation.connector
    }

    /// This installation's keychain, whose operations a test can fail.
    pub fn keychain(&self) -> &Arc<Keychain> {
        &self.installation.keychain
    }

    /// The app's bug sink, which keeps every bug it hears of.
    pub fn bugs(&self) -> &Arc<HeardBugs> {
        &self.installation.bugs
    }

    /// The device's network.
    pub fn network(&self) -> &TestNetwork {
        &self.installation.network
    }

    /// The handle's clock: the fixture's time, recording the steps of a setup
    /// whose watch a test hands it.
    pub fn recorder(&self) -> &Arc<RecordingClock<StorageSetupStep>> {
        &self.installation.recorder
    }

    /// Move the store's clock on.
    pub fn advance(&self, duration: Duration) {
        let clock = &self.installation.clock;
        clock.set(clock.now() + duration);
    }

    /// Wait until the network follower, then the connection attempt, the
    /// sync loop and the upload worker, those running, have each parked
    /// again.
    pub async fn parked(&self) {
        self.network_follow.parked_from_now().await;
        self.connections.parked().await;
    }
}
