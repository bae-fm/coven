//! The whole store's test support: a group of installations that run
//! `SequenceSync` over one memory storage, and the checks tests make of them.

use crate::sequence_sync::Retention;
use crate::{DeviceCredentials, RestoreCodes, SequenceSync};
use coven_crypto::{
    custody::{
        InMemoryCustody, KeySession, Keychain, KeyringCustody, Passphrase, PassphraseCustody,
        PersonEntries, StoreKeychain,
    },
    MemberIdentity, StoreKey, StoreKeyring,
};
use coven_database::{
    DatabaseBuilder, Migration, OldWrites, RowIdentity, StoreDatabase, SyncedTable,
};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::{
    files::{StoreDirAccess, StoreDirectories, StoreFile},
    id_source::{IdSource, KeyId, MemberId, SequentialIds, StoreId, UuidIds},
};
use coven_storage::test_utils::MemoryStorage;
pub use coven_sync_base::test_support::access;
use coven_storage::Storage;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_files::Files;
use std::sync::Arc;

pub use super::sequence::{insert, pin, pins, rows};

pub struct Device {
    pub _temp: tempfile::TempDir,
    pub sync: Arc<SequenceSync>,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
    /// Holds the person's entries, and keys under `Custody::Keychain`.
    pub keychain: Arc<Keychain>,
}
impl Device {
    /// Make this device's connection sign with the S3 key `id`, as taking
    /// that key does, so an entry recording it as the member's runs (§14.3).
    pub async fn hold_key(&self, id: &str) {
        self.storage
            .set_s3_credentials(coven_storage::S3Credentials {
                access_key_id: id.into(),
                secret_access_key: coven_crypto::SecretText::new(format!("{id}-secret")),
            })
            .await
            .unwrap();
    }
    pub fn device_id(&self) -> coven_foundation::id_source::DeviceId {
        self.sync.history.device
    }
    pub fn database(&self) -> &StoreDatabase {
        &self.sync.history.database
    }
    pub fn files(&self) -> &Files {
        &self.sync.history.files
    }
}
pub struct Group {
    pub ids: Arc<SequentialIds>,
    pub store: StoreId,
    pub ring: StoreKeyring,
    pub storage: MemoryStorage,
    pub clock: Arc<coven_foundation::clock::FixedClock>,
    /// The app schema version installations open at.
    pub version: std::sync::atomic::AtomicU32,
    /// Whether a breaking migration journals the raises passes publish.
    pub raises: std::sync::atomic::AtomicBool,
    /// Whether the app also syncs `deeds`, a table whose rows only their
    /// creating member may change (§9.6).
    pub owned: std::sync::atomic::AtomicBool,
    pub joining: std::sync::atomic::AtomicBool,
    pub custody: Custody,
    /// The app's bug sink, shared by every device of the group, which a
    /// test that expects a bug takes it from.
    pub bugs: Arc<coven_foundation::task::HeardBugs>,
}
/// Where an installation keeps its store and member keys.
pub enum Custody {
    Memory,
    /// Files sealed with a passphrase, in the store directory.
    Passphrase,
    /// The installation's in-memory keychain, as the OS keychain would.
    Keychain,
}
impl Group {
    pub fn new() -> Self {
        Self::on(MemoryStorage::builder())
    }
    /// A group whose devices reach the deterministic provider `storage`
    /// builds, on the group's clock.
    pub fn on(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
        let ids = Arc::new(SequentialIds::new());
        let store = StoreId(ids.new_id());
        let ring = StoreKeyring::new(StoreKey::from_bytes(KeyId(ids.new_id()), [7; 32]));
        let clock = Arc::new(coven_foundation::clock::FixedClock::new(std::time::UNIX_EPOCH));
        Self {
            ids,
            store,
            ring,
            storage: storage.clock(clock.clone()).build().unwrap(),
            clock,
            version: 1.into(),
            raises: false.into(),
            owned: false.into(),
            joining: false.into(),
            custody: Custody::Memory,
            bugs: coven_foundation::task::HeardBugs::shared(),
        }
    }
    pub async fn device(&self, seed: u8) -> Device {
        let temp = tempfile::tempdir().unwrap();
        StoreDirectories::new(temp.path().into(), self.bugs.clone())
            .create_store_dir(self.store, self.ids.as_ref())
            .unwrap();
        let identity = MemberIdentity::new(
            MemberId(self.ids.new_id()),
            coven_format::test_utils::keys_from_seed(seed),
        );
        self.open(temp, identity).await
    }
    /// Ana's laptop: a second device of `ana`'s member, open and
    /// registered.
    pub async fn laptop(&self, ana: &Device) -> Device {
        let (temp, _) = self.directory();
        let laptop = self.open(temp, ana.identity.clone()).await;
        laptop
            .sync
            .operations()
            .administer(coven_format::admin::StoreChange::AddDevice {
                name: "Ana's laptop".into(),
                replaces: None,
            })
            .await
            .unwrap();
        laptop
    }

    /// Close `device` and open it again beside a copy of its installation,
    /// device id included, as restoring a backup with intact custody does.
    pub async fn copy(&self, device: Device) -> (Device, Device) {
        device.sync.history.database.close().await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        coven_foundation::files::copy_tree(device._temp.path(), temp.path());
        let identity = device.identity.clone();
        let original = self.open(device._temp, identity.clone()).await;
        (original, self.open(temp, identity).await)
    }
    /// Close `device` and open its installation again at the group's
    /// current schema version.
    pub async fn reopen(&self, device: Device) -> Device {
        device.sync.history.database.close().await.unwrap();
        self.open(device._temp, device.identity).await
    }
    pub async fn open(&self, temp: tempfile::TempDir, identity: MemberIdentity) -> Device {
        self.open_with(temp, identity, Some(self.ring.clone()), self.storage.for_device()).await
    }
    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(&self, identity: MemberIdentity, storage: MemoryStorage) -> Device {
        let (temp, _) = self.directory();
        self.open_with(temp, identity, None, storage).await
    }
    /// A newcomer, as [`Self::newcomer`], that reads `clock` instead of the
    /// group's.
    pub async fn newcomer_with_clock(
        &self,
        identity: MemberIdentity,
        storage: MemoryStorage,
        clock: coven_foundation::clock::ClockRef,
    ) -> Device {
        let (temp, _) = self.directory();
        self.open_with_clock(temp, identity, None, storage, clock).await
    }
    /// A new installation's unpublished directory.
    pub fn directory(&self) -> (tempfile::TempDir, coven_foundation::files::StoreDir) {
        let temp = tempfile::tempdir().unwrap();
        let directory = StoreDirectories::new(temp.path().into(), self.bugs.clone())
            .create_store_dir(self.store, self.ids.as_ref())
            .unwrap();
        (temp, directory)
    }
    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        let mut group = Self::new();
        group.storage = MemoryStorage::builder()
            .provider(coven_storage::CloudProvider::Dropbox)
            .clock(group.clock.clone())
            .build()
            .unwrap();
        group
    }
    pub async fn open_with(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
    ) -> Device {
        self.open_with_clock(temp, identity, ring, storage, self.clock.clone()).await
    }
    pub async fn open_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        clock: coven_foundation::clock::ClockRef,
    ) -> Device {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let mut database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
            .sync_functions(coven_sync_base::sync_functions());
        if self.raises.load(std::sync::atomic::Ordering::SeqCst) {
            database = database.migration_operation(Retention::migration_operation);
        }
        if self.joining.load(std::sync::atomic::Ordering::SeqCst) {
            database = database.loading_store();
        }
        let owned = self.owned.load(std::sync::atomic::Ordering::SeqCst);
        let tables = move || {
            let mut tables = vec![
                SyncedTable::new("notes", RowIdentity::SharedKey),
                SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
            ];
            if owned {
                tables.push(
                    SyncedTable::new("deeds", RowIdentity::IndependentUuid)
                        .audience_column("audience")
                        .owner_only(),
                );
            }
            tables
        };
        let database = database
            .synced_tables(tables())
            .migrations(
                [
                    Migration::addition(
                        1,
                        "notes",
                        "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                         CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
                           title TEXT NOT NULL);
                         CREATE TABLE deeds(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
                           title TEXT NOT NULL)",
                    ),
                    Migration::breaking(
                        2,
                        "titles",
                        "CREATE INDEX titles ON notes(title)",
                        coven_database::OldWrites::Drop,
                        tables(),
                    ),
                    Migration::addition(3, "colors", "ALTER TABLE notes ADD COLUMN color TEXT"),
                    Migration::breaking(
                        4,
                        "p",
                        "CREATE INDEX p ON pins(title)",
                        OldWrites::Drop,
                        tables(),
                    ),
                ]
                .into_iter()
                .take(self.version.load(std::sync::atomic::Ordering::SeqCst) as usize)
                .collect(),
            )
            .open()
            .await
            .unwrap();
        self.attach_with_clock(temp, identity, ring, storage, database, clock).await
    }

    pub async fn attach(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: StoreDatabase,
    ) -> Device {
        self.attach_with_clock(temp, identity, ring, storage, database, self.clock.clone()).await
    }
    async fn attach_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: StoreDatabase,
        clock: coven_foundation::clock::ClockRef,
    ) -> Device {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let keychain = Keychain::in_memory("sequence-test").unwrap();
        let (store_keys, member_keys) = match self.custody {
            Custody::Memory => (
                KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
                KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
            ),
            Custody::Passphrase => (
                KeySession::open(Arc::new(PassphraseCustody::new(
                    Passphrase::new("store test phrase".into()),
                    directory.owned_file(StoreFile::StoreKeys),
                    self.store,
                )))
                .unwrap(),
                KeySession::open(Arc::new(PassphraseCustody::new(
                    Passphrase::new("member test phrase".into()),
                    directory.owned_file(StoreFile::MemberKeys),
                    self.store,
                )))
                .unwrap(),
            ),
            Custody::Keychain => {
                let keys = Arc::new(StoreKeychain::new(keychain.clone(), self.store));
                (
                    KeySession::open(Arc::new(KeyringCustody::new(keys.clone()))).unwrap(),
                    KeySession::open(Arc::new(KeyringCustody::new(keys))).unwrap(),
                )
            }
        };
        if let (None, Some(ring)) = (store_keys.read().unwrap(), &ring) {
            store_keys.persist(ring).unwrap();
        }
        if member_keys.read().unwrap().is_none() {
            member_keys.persist(&identity).unwrap();
        }
        let custody = super::sequence::Custody {
            store_keys: Arc::new(store_keys),
            member_keys: Arc::new(member_keys),
            person: Arc::new(PersonEntries::new(keychain.clone(), self.store)),
        };
        let opened =
            super::sequence::open_history(&self.ids, clock, directory, database, storage, custody)
                .await;
        let sync = Arc::new(SequenceSync::over(opened.history));
        Device { _temp: temp, sync, storage: opened.storage, identity, work: opened.work, keychain }
    }
    /// Ana makes the store: from her provider account where the provider
    /// shares stores with accounts, with her S3 key on S3.
    pub async fn create(&self, ana: &Device) {
        self.create_as(ana, self.access("ana")).await.unwrap();
    }
    /// How `name` reaches this group's storage: an account where the
    /// provider shares stores with accounts, an S3 key on S3.
    pub fn access(&self, name: &str) -> coven_format::MemberAccess {
        match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => access(name),
            _ => coven_format::MemberAccess::ProviderAccount(format!("{name}@example.org")),
        }
    }
    pub async fn create_result(&self, ana: &Device) -> Result<(), SyncError> {
        self.create_as(ana, self.access("ana")).await
    }
    async fn create_as(
        &self,
        ana: &Device,
        access: coven_format::MemberAccess,
    ) -> Result<(), SyncError> {
        // Creation decides slot 1 on the device; setup claims a location that
        // holds one store, then sends it and claims Set up storage.
        if ana.sync.history.database.applied_slot().await? == 0 {
            ana.sync
                .sequence()
                .decide_creation("sequence tests", "Ana", vec![], &self.ring)
                .await?;
        }
        self.storage.claim_location(self.store).await?;
        ana.sync.operations().publish_creation().await?;
        ana.sync.operations().administer(StoreChange::SetUpStorage { access }).await
    }
    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own.
    pub async fn admit(&self, ana: &Device, ben: &Device) {
        let name = match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => "ben".to_owned(),
            _ => ben.identity.member().to_string(),
        };
        let admission = admission(ben, MemberRole::Admin, self.access(&name), "Ben");
        ana.sync.operations().administer_admission(admission).await.unwrap();
        ben.sync.pass().await.unwrap();
        ana.sync.pass().await.unwrap();
    }
}

pub async fn assert_idle_work(device: &Device) {
    let requests = device.storage.request_count();
    let received: usize = device.storage.received_buffers().await.iter().sum();
    let transferred = device.storage.transferred().await;
    device.work.take();
    let counter = coven_foundation::test_work::Counter::new();
    assert!(matches!(
        counter.run(device.sync.pass()).await.unwrap(),
        SequenceStatus::Synced { .. }
    ));
    assert_eq!(device.storage.request_count() - requests, 2);
    assert_eq!(device.storage.received_buffers().await.iter().sum::<usize>(), received);
    assert_eq!(device.storage.transferred().await, transferred);
    assert_eq!(counter.take(), coven_foundation::test_work::Counts::default());
    assert_eq!(device.work.take().commits, 0);
}

/// The admission of `device`'s member with `role` and `access`, registering the
/// device as `name`, and the member's own circle key copy (§13.2).
pub fn admission(
    device: &Device,
    role: MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_base::admitting(
        device.sync.history.store(),
        device.identity.member(),
        device.identity.keys().public_keys(),
        role,
        access,
        device.sync.history.device,
        name,
        &UuidIds,
    )
    .unwrap()
}

impl Device {
    /// What the sync state shows.
    pub fn status(&self) -> SequenceStatus {
        self.sync.history.state.subscribe().borrow().clone()
    }

    /// The slot this installation is blocked at, if any.
    pub async fn blocked(&self) -> Option<coven_sync_base::PendingRecord> {
        self.sync.history.lock().await.blocked().cloned()
    }

    /// The history this installation has applied.
    pub async fn history(&self) -> coven_sync_objects::history::History {
        self.sync.history.lock().await.history().clone()
    }

    /// The floor this installation has read, if any.
    pub async fn floor(&self) -> Option<coven_sync_objects::floor_object::FloorObject> {
        self.sync.history.lock().await.floor().cloned()
    }

    /// Whether this installation's custody holds store keys.
    pub fn holds_store_keys(&self) -> bool {
        self.sync.history.keys.read().unwrap().is_some()
    }

    /// The store keys in this installation's custody.
    pub fn ring(&self) -> StoreKeyring {
        self.sync.history.keys.read().unwrap().unwrap()
    }

    /// The floor storage holds, read as a pass reads it: against the floor
    /// this installation has not read yet.
    pub async fn read_floor(&self) -> Option<coven_sync_objects::floor_object::FloorObject> {
        let mut ring = self.ring();
        self.sync.history.read_floor(None, &mut ring, &self.identity).await.unwrap()
    }

    /// The floor storage holds, which must exist.
    pub async fn stored_floor(&self) -> coven_sync_objects::floor_object::FloorObject {
        let mut ring = self.ring();
        coven_sync_objects::floor_object::FloorObject::read(
            self.database(),
            self.sync.history.storage.as_ref(),
            &coven_storage::ObjectPath::floor(self.sync.history.store()),
            None,
            &mut ring,
            &self.identity,
        )
        .await
        .unwrap()
        .unwrap()
    }
}

impl Device {
    /// The member identity this installation's custody holds now.
    pub fn member_identity(&self) -> MemberIdentity {
        self.sync.history.member.read().unwrap().unwrap()
    }

    /// The slot this installation's session has applied through.
    pub async fn through(&self) -> u64 {
        self.sync.history.lock().await.through()
    }

    /// Read to the end of the sequence, as a pass does first.
    pub async fn read_forward(&self) {
        let mut session = self.sync.history.lock().await;
        let mut ring = self.ring();
        self.sync
            .sequence()
            .read_forward(&mut session, &mut ring, &self.identity)
            .await
            .unwrap();
    }

    /// Settle the open claim against what storage holds, with `ring`.
    pub async fn settle_open(
        &self,
        ring: &mut StoreKeyring,
    ) -> Result<Option<coven_database::ClaimSettlement>, SyncError> {
        let mut session = self.sync.history.lock().await;
        self.sync.sequence().settle_open(&mut session, ring, &self.identity).await
    }

    /// Whether `identity` may still send, as the pass checks before it sends.
    pub async fn check_binding(&self, identity: &MemberIdentity) -> Result<(), SyncError> {
        let session = self.sync.history.lock().await;
        self.sync.history.check_binding(&session, identity)
    }

    /// The person's restore codes, over this installation's custody and
    /// `keychain`, and the person's entries they keep.
    pub fn restore_codes(&self, keychain: Arc<Keychain>) -> (RestoreCodes, Arc<PersonEntries>) {
        let store = Arc::new(StoreKeychain::new(keychain.clone(), self.sync.history.store()));
        let person = Arc::new(PersonEntries::new(keychain, self.sync.history.store()));
        coven_storage::record_config(&self.sync.history.directory, &self.storage.config())
            .unwrap();
        (
            RestoreCodes::new(
                self.sync.history.directory.clone(),
                self.sync.history.database.clone(),
                self.sync.history.member.clone(),
                Arc::new(DeviceCredentials::new(
                    store,
                    person.clone(),
                    self.sync.history.directory.clone(),
                    None,
                )),
            ),
            person,
        )
    }
}

/// The private circle `device`'s member's creation or admission made, from
/// the join facts its applied state holds.
pub async fn private_circle(device: &Device) -> coven_foundation::id_source::CircleId {
    let state = device.database().store_state().await.unwrap();
    state.members[&device.identity.member()].joined.circle
}

/// Whether `record` is the body of a retained snapshot a retention pass
/// journaled.
pub fn is_live_body(record: &coven_database::OperationRecord) -> bool {
    crate::sequence_sync::sequence_retention::is_live_body(record)
}

/// Hold `device`'s next read of `path` while it reads forward, run `write`
/// meanwhile, and let the read go on.
pub async fn during_load(
    device: &Device,
    path: coven_storage::ObjectPath,
    write: impl std::future::Future<Output = ()>,
) {
    let (started, observed) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    device.storage.hold_next_read(path, started, held).await;
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
        let loading = device.read_forward();
        tokio::pin!(loading);
        tokio::select! {
            () = &mut loading => panic!("reload finished before its held snapshot read"),
            result = observed => result.unwrap(),
        }
        write.await;
        release.send(()).unwrap();
        loading.await;
    })
    .await
    .unwrap();
}

impl Group {
    /// A device of `self` whose notes and pins share the circles' keys.
    pub async fn circle_device(&self, seed: u8) -> Device {
        use coven_database::{DatabaseBuilder, Migration, RowIdentity, SyncedTable};
        let (temp, directory) = self.directory();
        let identity = MemberIdentity::new(
            MemberId(self.ids.new_id()),
            coven_format::test_utils::keys_from_seed(seed),
        );
        let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
            .synced_tables(vec![
                SyncedTable::new("notes", RowIdentity::SharedKey),
                SyncedTable::new("pins", RowIdentity::SharedKey)
                    .key_columns(["audience", "id"])
                    .audience_column("audience"),
            ])
            .migrations(vec![Migration::addition(
                1,
                "shared circle keys",
                "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                 CREATE TABLE pins(id TEXT NOT NULL,audience TEXT NOT NULL,title TEXT NOT NULL,
                    PRIMARY KEY(audience,id))",
            )])
            .open()
            .await
            .unwrap();
        self.attach(temp, identity, Some(self.ring.clone()), self.storage.for_device(), database)
            .await
    }
}
