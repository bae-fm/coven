//! The history's test support: devices over in-memory storage that open the
//! history alone, with no operation of any other part, and the history's pass.
//! A test places a store's slots, floors and snapshots in the storage the
//! devices share.

use crate::SequenceHistory;
use coven_crypto::{
    custody::{
        InMemoryCustody, KeySession, Keychain, KeyringCustody, Passphrase, PassphraseCustody,
        PersonEntries, StoreKeychain,
    },
    MemberIdentity, StoreKey, StoreKeyring,
};
use coven_database::{
    DatabaseBuilder, DbError, Migration, NewOperation, OldWrites, RowIdentity, StoreDatabase,
    SyncedTable,
};
use coven_foundation::{
    files::{StoreDir, StoreDirAccess, StoreDirectories, StoreFile},
    id_source::{IdSource, KeyId, MemberId, SequentialIds, StoreId},
};
use coven_storage::{test_utils::MemoryStorage, ObjectPath, Storage, StorageFailure};
use coven_sync_base::{RetryWaits, SequenceState, SequenceStatus, SyncError};
use coven_sync_files::{Files, TransferLimits};
use std::sync::Arc;

/// An installation that opened the history alone.
pub struct HistoryDevice {
    pub(crate) _temp: tempfile::TempDir,
    pub(crate) history: SequenceHistory,
    /// The source of the ids this installation makes.
    pub ids: coven_foundation::id_source::IdSourceRef,
    /// The installation's file transfers.
    pub files: Files,
    /// The provider this installation reaches the store through.
    pub storage: MemoryStorage,
    /// The member this installation belongs to.
    pub identity: MemberIdentity,
    /// What the installation's database has done.
    pub work: coven_database::test_utils::WorkCounter,
    /// Holds the person's entries, and keys under `Custody::Keychain`.
    pub keychain: Arc<Keychain>,
}

impl HistoryDevice {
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

    /// This installation's device id.
    pub fn device_id(&self) -> coven_foundation::id_source::DeviceId {
        self.history.device
    }

    /// The store this installation belongs to.
    pub fn store(&self) -> StoreId {
        self.history.store()
    }

    /// The installation's store database.
    pub fn database(&self) -> &StoreDatabase {
        &self.history.database
    }

    /// The installation's files.
    pub fn files(&self) -> &coven_sync_files::Files {
        &self.files
    }

    /// The store keys this device holds, as its custody reads them.
    pub fn ring(&self) -> StoreKeyring {
        self.history.keys.read().unwrap().unwrap()
    }

    /// The history this device has applied.
    pub async fn applied_history(&self) -> coven_sync_objects::history::History {
        self.history.lock().await.history().clone()
    }

    /// Slot 1 as this device decided it, the bytes its creation kept.
    pub async fn kept_slot_1(&self) -> Vec<u8> {
        self.history
            .database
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

    /// Replace the store keys this device's custody holds.
    pub fn persist_ring(&self, ring: &StoreKeyring) {
        self.history.keys.persist(ring).unwrap();
    }

    /// Whether a slot blocks this device's reading.
    pub async fn is_blocked(&self) -> bool {
        self.history.lock().await.blocked().is_some()
    }

    /// Read the announced snapshot's prefix as a reload does, and check it
    /// against its announcement.
    pub async fn snapshot_prefix(
        &self,
        announcement: &coven_format::sequence::SnapshotAnnouncement,
    ) -> Result<coven_sync_objects::snapshot_object::SnapshotObject, SyncError> {
        self.history.snapshot_prefix(announcement).await
    }

    /// Read the announced snapshot, and the member who wrote it as each of
    /// `histories` resolves its author.
    pub async fn snapshot_authors(
        &self,
        announced: coven_format::sequence::SnapshotAnnouncement,
        histories: &[&coven_sync_objects::history::History],
    ) -> Result<Vec<Result<MemberId, SyncError>>, SyncError> {
        let ring = self.ring();
        let object = self.history.snapshot_prefix(&announced).await?;
        let read = self
            .history
            .read_snapshot(announced, object, &ring, None, None)
            .await
            .map_err(|failure| failure.error)?;
        Ok(histories.iter().map(|history| read.authenticate(history)).collect())
    }

    /// Check `floor`'s signer and copies against `history`, as a reload does
    /// before it commits.
    pub async fn authenticate_floor(
        &self,
        floor: &coven_sync_objects::floor_object::FloorObject,
        history: &coven_sync_objects::history::History,
    ) -> Result<(), SyncError> {
        let mut ring = self.ring();
        self.history.authenticate_floor(floor, history, &mut ring, &self.identity).await
    }

    /// Stream the announced snapshot into staging, as a load does.
    pub async fn select_snapshot(
        &self,
        announcement: coven_format::sequence::SnapshotAnnouncement,
    ) -> Result<(), SyncError> {
        let ring = self.ring();
        self.history.select(announcement, &ring, None).await.map(drop)
    }

    /// The retry waits this device keeps.
    pub fn waits(&self) -> &Arc<RetryWaits> {
        &self.history.waits
    }

    /// The status this device shows.
    pub fn status(&self) -> SequenceStatus {
        self.history.state.subscribe().borrow().clone()
    }

    /// `SequenceSync::pass` through the history alone.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        self.history.pass().await
    }

    /// Decide this device's slot 1 in its database, as creating the store
    /// does, and rebuild the session from the applied slots as opening does.
    /// Slot 1 makes the creator's private circle, named "Private", whose
    /// first key joins `ring` in this device's custody; it returns that
    /// circle as slot 1 records it.
    pub async fn decide_creation(
        &self,
        name: &str,
        device_name: &str,
        circles: Vec<crate::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        self.history.decide_creation(&self.ids, name, device_name, circles, ring).await
    }
}

impl SequenceHistory {
    /// The floor storage holds, which must exist.
    pub async fn stored_floor(
        &self,
        identity: &MemberIdentity,
    ) -> coven_sync_objects::floor_object::FloorObject {
        let mut ring = self.keys.read().unwrap().unwrap();
        coven_sync_objects::floor_object::FloorObject::read(
            &self.database,
            self.storage.as_ref(),
            &coven_storage::ObjectPath::floor(self.store()),
            None,
            &mut ring,
            identity,
        )
        .await
        .unwrap()
        .unwrap()
    }

    /// `SequenceSync::pass` through this part.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let mut session = self.lock().await;
        let (member, _queued) = self.begin_pass().await?;
        let ring = self.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        self.check_admitted(&session, &member).await?;
        self.resume_rebuilds(&mut session, &ring, &member).await?;
        Ok(self.end_pass(&session))
    }

    /// See [`HistoryDevice::decide_creation`]. No operations engine runs here
    /// to send the slot, so the journal row only gives the claim an operation
    /// to belong to.
    pub async fn decide_creation(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        name: &str,
        device_name: &str,
        circles: Vec<crate::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        self.decide_creation_through(
            ids,
            |_| {
                Ok(coven_database::NewOperation {
                    kind: coven_database::operation_kind::SEQUENCE.into(),
                    data: Vec::new(),
                    started_by: "creation".into(),
                    pauses_writes: false,
                })
            },
            name,
            device_name,
            circles,
            ring,
        )
        .await
    }

    /// [`Self::decide_creation`], with the operation row `journal` makes from
    /// the change slot 1 carries: the operations part's, which sends the slot.
    pub async fn decide_creation_through(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        journal: impl FnOnce(
            &coven_format::admin::StoreChange,
        ) -> Result<coven_database::NewOperation, SyncError>,
        name: &str,
        device_name: &str,
        circles: Vec<crate::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let circle = crate::NewCircle {
            circle: coven_foundation::id_source::CircleId(ids.new_id()),
            name: "Private".into(),
            key: coven_foundation::id_source::KeyId(ids.new_id()),
        };
        let mut ring = ring.clone();
        ring.insert_circle_key(coven_crypto::CircleKey::generate(circle.circle, circle.key)?)?;
        self.keys.persist(&ring)?;
        let recorded = circle.clone().recorded(&ring, self.database.breaking_version().await?)?;
        crate::decide_creation(
            &self.database,
            crate::Creation {
                store: self.store(),
                name: name.into(),
                device: self.device,
                device_name: device_name.into(),
                member: &member,
                person: "Ana".into(),
                circle,
                circles,
                ring: &ring,
            },
            journal,
        )
        .await?;
        let originals = self.database.original_slots().await?;
        let identity = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let history = coven_sync_objects::history::History::restore(
            &originals,
            self.store(),
            &mut ring,
            &identity,
        )?;
        let mut session = self.lock().await;
        session.applied(history, self.database.applied_slot().await?);
        Ok(recorded)
    }
}

/// Where an installation keeps its store and member keys.
pub enum Custody {
    /// Keys in memory.
    Memory,
    /// Files sealed with a passphrase, in the store directory.
    Passphrase,
    /// The installation's in-memory keychain, as the OS keychain would.
    Keychain,
}

/// Devices of one store over one in-memory provider and a held clock.
pub struct HistoryGroup {
    /// The ids the group's installations take, in order.
    pub ids: Arc<SequentialIds>,
    /// The store the installations share.
    pub store: StoreId,
    /// The store keys the first installations hold.
    pub ring: StoreKeyring,
    /// The provider the installations share.
    pub storage: MemoryStorage,
    /// The clock every installation reads, held until a test moves it.
    pub clock: Arc<coven_foundation::clock::FixedClock>,
    /// The app schema version installations open at.
    pub version: std::sync::atomic::AtomicU32,
    /// Whether a breaking migration journals the raises passes publish, with
    /// the operation `raise_with` makes.
    pub raises: std::sync::atomic::AtomicBool,
    /// Whether the app also syncs `deeds`, a table whose rows only their
    /// creating member may change (§9.6).
    pub owned: std::sync::atomic::AtomicBool,
    /// Whether installations open as joining a store.
    pub joining: std::sync::atomic::AtomicBool,
    /// Where installations keep their keys.
    pub custody: Custody,
    /// The app's bug sink, shared by every device of the group, which a
    /// test that expects a bug takes it from.
    pub bugs: Arc<coven_foundation::task::HeardBugs>,
    /// The operation a breaking migration commits with its schema, which the
    /// part that raises supplies.
    pub(crate) raise_with: Option<fn(u32) -> Result<NewOperation, DbError>>,
}

impl Default for HistoryGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl HistoryGroup {
    /// A group on a fresh in-memory provider.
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
            raise_with: None,
        }
    }

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self::on(MemoryStorage::builder().provider(coven_storage::CloudProvider::Dropbox))
    }

    /// A new installation of a new member whose keys come from `seed`.
    pub async fn device(&self, seed: u8) -> HistoryDevice {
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

    /// Close `device` and open it again beside a copy of its installation,
    /// device id included, as restoring a backup with intact custody does.
    pub async fn copy(&self, device: HistoryDevice) -> (HistoryDevice, HistoryDevice) {
        device.history.database.close().await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        coven_foundation::files::copy_tree(device._temp.path(), temp.path());
        let identity = device.identity.clone();
        let original = self.open(device._temp, identity.clone()).await;
        (original, self.open(temp, identity).await)
    }

    /// Close `device` and open its installation again at the group's
    /// current schema version.
    pub async fn reopen(&self, device: HistoryDevice) -> HistoryDevice {
        device.history.database.close().await.unwrap();
        self.open(device._temp, device.identity).await
    }

    /// Open the installation in `temp` as `identity`, holding the store key.
    pub async fn open(&self, temp: tempfile::TempDir, identity: MemberIdentity) -> HistoryDevice {
        self.open_with(temp, identity, Some(self.ring.clone()), self.storage.for_device()).await
    }

    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(
        &self,
        identity: MemberIdentity,
        storage: MemoryStorage,
    ) -> HistoryDevice {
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
    ) -> HistoryDevice {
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

    /// Open the installation in `temp` as `identity`, holding `ring` if given, over `storage`.
    pub async fn open_with(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
    ) -> HistoryDevice {
        self.open_with_clock(temp, identity, ring, storage, self.clock.clone()).await
    }

    /// [`Self::open_with`], reading `clock` instead of the group's.
    pub async fn open_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        clock: coven_foundation::clock::ClockRef,
    ) -> HistoryDevice {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let mut database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
            .sync_functions(coven_sync_base::sync_functions());
        if let (true, Some(raise_with)) =
            (self.raises.load(std::sync::atomic::Ordering::SeqCst), self.raise_with)
        {
            database = database.migration_operation(raise_with);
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
                        OldWrites::Drop,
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

    /// Attach `database`, opened in `temp`, as an installation of `identity`.
    pub async fn attach(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: StoreDatabase,
    ) -> HistoryDevice {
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
    ) -> HistoryDevice {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        // As coven's opening does with storage set up, before any loop runs.
        coven_sync_base::record_location(
            &database,
            coven_database::RecordedLocation::Connected(coven_storage::Storage::config(&storage)),
            None,
        )
        .await
        .unwrap();
        let work = coven_database::test_utils::WorkCounter::new();
        database.test_track_work(work.clone()).await.unwrap();
        let keychain = Keychain::in_memory("sequence-test").unwrap();
        let (store_keys, member_keys) = open_key_sessions(
            &self.custody,
            &directory,
            self.store,
            &keychain,
            ring.as_ref(),
            &identity,
        );
        let device = directory.settings().unwrap().device_id;
        let state = Arc::new(SequenceState::new());
        let waits = Arc::new(RetryWaits::open(database.clone(), clock.clone()).await.unwrap());
        // The fixture's passes run as a started sync's do; uploads run only then (§17.4).
        waits.sync_started().await.unwrap();
        let transfers = Arc::new(coven_storage::TransferBudget::new(TransferLimits::default()));
        let storage = storage
            .with_device(device)
            .with_transfers(transfers.clone())
            .with_publication_gate(state.clone())
            .with_cooldown(waits.clone());
        let ids: coven_foundation::id_source::IdSourceRef = self.ids.clone();
        let files = Files::new(
            coven_database::FileDatabase::new(database.clone()),
            directory.clone(),
            Some(Arc::new(storage.clone())),
            state.clone(),
            waits.clone(),
            ids,
            transfers,
            coven_foundation::files::FileBudget::for_test(),
            clock.clone(),
            coven_foundation::network_watch::NetworkWatch::unwatched().view(),
        );
        let history = SequenceHistory::open(
            database,
            Arc::new(storage.clone()),
            directory.clone(),
            device,
            Arc::new(store_keys),
            Arc::new(member_keys),
            Arc::new(PersonEntries::new(keychain.clone(), self.store)),
            state,
            clock,
            waits,
            coven_foundation::progress::ProgressChannel::new(),
        )
        .await
        .unwrap();
        HistoryDevice {
            _temp: temp,
            history,
            ids: self.ids.clone(),
            files,
            storage,
            identity,
            work,
            keychain,
        }
    }

    /// How `name` reaches this group's storage: an account where the
    /// provider shares stores with accounts, an S3 key on S3.
    pub fn access(&self, name: &str) -> coven_format::MemberAccess {
        match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => coven_sync_base::test_support::access(name),
            _ => coven_format::MemberAccess::ProviderAccount(format!("{name}@example.org")),
        }
    }

    /// Place slot 1, as `device` decided it, in the group's storage, as
    /// publishing the creation does: the store a pass reads.
    pub async fn plant_slot_1(&self, device: &HistoryDevice) {
        let kept = device.kept_slot_1().await;
        self.storage.claim_location(self.store).await.unwrap();
        self.storage
            .plant(&ObjectPath::slot(self.store, std::num::NonZeroU64::MIN), &kept)
            .await
            .unwrap();
    }

    /// Decide `device`'s slot 1 as the group's first creator and place it in
    /// storage.
    pub async fn create(&self, device: &HistoryDevice) {
        device.decide_creation("sequence tests", "Ana", vec![], &self.ring).await.unwrap();
        self.plant_slot_1(device).await;
    }
}

/// Faults refusing every snapshot `device` would create in `store`
/// of `audiences`.
pub fn refuse_snapshots(
    store: StoreId,
    device: coven_foundation::id_source::DeviceId,
    audiences: &[coven_merge::Audience],
) -> coven_storage::test_utils::Faults {
    let refused: std::collections::BTreeMap<_, _> = audiences
        .iter()
        .flat_map(|audience| {
            (1..=8).map(move |number| {
                let path = ObjectPath::snapshot(
                    store,
                    audience.clone(),
                    device,
                    std::num::NonZeroU64::new(number).unwrap(),
                );
                (path, (StorageFailure::Network, 503))
            })
        })
        .collect();
    coven_storage::test_utils::Faults {
        create_failures: refused,
        ..coven_storage::test_utils::Faults::none()
    }
}

/// Insert a row into the app's `notes` table.
pub async fn insert(db: &StoreDatabase, id: &'static str, title: &'static str) {
    db.write(move |sql| {
        sql.execute("INSERT INTO notes VALUES(?1,?2)", (id, title))?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Insert a row into the app's `pins` table, in `circle`.
pub async fn pin(
    db: &StoreDatabase,
    id: &'static str,
    circle: coven_foundation::id_source::CircleId,
    title: &'static str,
) {
    db.write(move |sql| {
        sql.execute("INSERT INTO pins VALUES(?1,?2,?3)", (id, circle.to_string(), title))?;
        Ok(())
    })
    .await
    .unwrap();
}

async fn titles(db: &StoreDatabase, table: &'static str) -> Vec<(String, String)> {
    db.read(move |sql| {
        Ok::<_, DbError>(sql.query(
            &format!("SELECT id,title FROM {table} ORDER BY id"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    })
    .await
    .unwrap()
}

/// The app's `pins` rows, as (id, title) in id order.
pub async fn pins(db: &StoreDatabase) -> Vec<(String, String)> {
    titles(db, "pins").await
}

/// The app's `notes` rows, as (id, title) in id order.
pub async fn rows(db: &StoreDatabase) -> Vec<(String, String)> {
    titles(db, "notes").await
}

/// The store and member key sessions an installation opens over `custody`,
/// holding `ring` and `identity` when the custody holds none yet.
pub fn open_key_sessions(
    custody: &Custody,
    directory: &StoreDir,
    store: StoreId,
    keychain: &Arc<Keychain>,
    ring: Option<&StoreKeyring>,
    identity: &MemberIdentity,
) -> (KeySession<StoreKeyring>, KeySession<MemberIdentity>) {
    let (store_keys, member_keys) = match custody {
        Custody::Memory => (
            KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
            KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
        ),
        Custody::Passphrase => (
            KeySession::open(Arc::new(PassphraseCustody::new(
                Passphrase::new("store test phrase".into()),
                directory.owned_file(StoreFile::StoreKeys),
                store,
            )))
            .unwrap(),
            KeySession::open(Arc::new(PassphraseCustody::new(
                Passphrase::new("member test phrase".into()),
                directory.owned_file(StoreFile::MemberKeys),
                store,
            )))
            .unwrap(),
        ),
        Custody::Keychain => {
            let keys = Arc::new(StoreKeychain::new(keychain.clone(), store));
            (
                KeySession::open(Arc::new(KeyringCustody::new(keys.clone()))).unwrap(),
                KeySession::open(Arc::new(KeyringCustody::new(keys))).unwrap(),
            )
        }
    };
    if let (None, Some(ring)) = (store_keys.read().unwrap(), ring) {
        store_keys.persist(ring).unwrap();
    }
    if member_keys.read().unwrap().is_none() {
        member_keys.persist(identity).unwrap();
    }
    (store_keys, member_keys)
}

/// The operation a breaking migration journals for the raises passes publish.
pub type MigrationOperation = fn(u32) -> Result<coven_database::NewOperation, DbError>;

/// A store database as the groups' installations open it, at schema
/// `version`: the notes and pins every group syncs, the deeds table when
/// `owned`, and a breaking migration's journaled raises when `migration_operation` makes them.
pub async fn open_database(
    directory: coven_foundation::files::StoreDir,
    version: u32,
    migration_operation: Option<MigrationOperation>,
    owned: bool,
    joining: bool,
) -> StoreDatabase {
    let mut database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions());
    if let Some(operation) = migration_operation {
        database = database.migration_operation(operation);
    }
    if joining {
        database = database.loading_store();
    }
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
    database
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
            .take(version as usize)
            .collect(),
        )
        .open()
        .await
        .unwrap()
}
