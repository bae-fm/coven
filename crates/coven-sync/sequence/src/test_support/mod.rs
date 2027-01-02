//! The sequence part's test support: its pass, and a group of devices that
//! create a store and read, claim and send slots through `Sequence` alone,
//! with no operations engine.

use crate::Sequence;
use coven_crypto::{
    custody::{KeySession, Keychain, PersonEntries},
    MemberIdentity, StoreKey, StoreKeyring,
};
use coven_database::{
    ClaimAttempt, ClaimSettlement, ClaimWork, DatabaseBuilder, DbError, Migration, RowIdentity,
    StoreDatabase, SyncedTable,
};
use coven_format::{
    admin::StoreChange,
    sealed_key::KeyCopyPrefix,
    sealed_slot::{BoxPlace, SlotKind, SlotObjectPrefix},
    sequence::{SlotFrame, SlotHeader},
};
use coven_foundation::{
    files::{StoreDir, StoreDirAccess, StoreDirectories},
    id_source::{IdSource, KeyId, MemberId, SequentialIds, StoreId},
};
use coven_storage::{test_utils::MemoryStorage, ObjectPath, Storage, StorageFailure};
use coven_sync_base::{RetryWaits, SequenceState, SequenceStatus, SyncError};
use coven_sync_files::{Files, TransferLimits};
use coven_sync_history::test_support::Custody as CustodyKind;
use coven_sync_history::SequenceHistory;
use coven_sync_objects::slot_object;
use std::io::Cursor;
use std::sync::Arc;

mod made_store;
pub use made_store::{CopiedInstallation, MadeStore, MadeStores};

impl Sequence {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        self.read_and_send(&mut session).await?;
        Ok(history.end_pass(&session))
    }

    /// Decide this device's slot 1 in its database, as creating the store
    /// does, and rebuild the session from the applied slots as opening does.
    /// Slot 1 makes the creator's private circle, named "Private", whose
    /// first key joins `ring` in this device's custody; it returns that
    /// circle as slot 1 records it.
    pub async fn decide_creation(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        name: &str,
        device_name: &str,
        circles: Vec<coven_sync_history::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        self.history.decide_creation(ids, name, device_name, circles, ring).await
    }

    /// [`Self::decide_creation`], with the operation row `journal` makes from
    /// the change slot 1 carries.
    pub async fn decide_creation_through(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        journal: impl FnOnce(
            &coven_format::admin::StoreChange,
        ) -> Result<coven_database::NewOperation, SyncError>,
        name: &str,
        device_name: &str,
        circles: Vec<coven_sync_history::NewCircle>,
        ring: &StoreKeyring,
    ) -> Result<coven_format::admin::NewCircle, SyncError> {
        self.history.decide_creation_through(ids, journal, name, device_name, circles, ring).await
    }
}

/// Insert a note into `db`.
pub async fn insert(db: &StoreDatabase, id: &'static str, title: &'static str) {
    db.write(move |sql| {
        sql.execute("INSERT INTO notes VALUES(?1,?2)", (id, title))?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Insert a pin of `circle` into `db`.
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

/// The ids and titles of `db`'s pins, by id.
pub async fn pins(db: &StoreDatabase) -> Vec<(String, String)> {
    titles(db, "pins").await
}

/// The ids and titles of `db`'s notes, by id.
pub async fn rows(db: &StoreDatabase) -> Vec<(String, String)> {
    titles(db, "notes").await
}

/// The dependencies one installation's history opened with, from which the
/// fixtures build the facets over it.
#[derive(Clone)]
pub struct Dependencies {
    pub history: SequenceHistory,
    pub database: StoreDatabase,
    pub storage: Arc<dyn Storage>,
    pub keys: Arc<KeySession<StoreKeyring>>,
    pub member: Arc<KeySession<MemberIdentity>>,
    pub person: Arc<PersonEntries>,
    pub directory: StoreDir,
    pub device: coven_foundation::id_source::DeviceId,
    pub state: Arc<SequenceState>,
    pub clock: coven_foundation::clock::ClockRef,
    pub ids: coven_foundation::id_source::IdSourceRef,
    pub waits: Arc<RetryWaits>,
    pub files: Files,
    pub progress: coven_foundation::progress::ProgressChannel<coven_database::LoadStep>,
}

impl Dependencies {
    /// The sequence facet over these.
    pub fn sequence(&self) -> Sequence {
        Sequence::new(
            self.history.clone(),
            self.database.clone(),
            self.storage.clone(),
            self.keys.clone(),
            self.member.clone(),
            self.device,
            self.state.clone(),
            self.clock.clone(),
            self.waits.clone(),
            self.progress.clone(),
        )
    }
}

impl std::ops::Deref for SequenceDevice {
    type Target = Dependencies;

    fn deref(&self) -> &Dependencies {
        &self.dependencies
    }
}

/// An installation opened over a database: what it opened with, its storage as the
/// installation reaches it, and the count of its database's work.
pub struct Opened {
    /// The installation's history and what it opened with.
    pub dependencies: Dependencies,
    /// The provider as the installation reaches it.
    pub storage: MemoryStorage,
    /// What its database has done.
    pub work: coven_database::test_utils::WorkCounter,
}

/// Open an installation's history over `database` and `storage`, with its
/// custody opened, as the app's opening does with storage set up, before any
/// loop runs.
pub async fn open_history(
    ids: &Arc<SequentialIds>,
    clock: coven_foundation::clock::ClockRef,
    directory: StoreDir,
    database: StoreDatabase,
    storage: MemoryStorage,
    custody: Custody,
) -> Opened {
    coven_sync_base::record_location(
        &database,
        coven_database::RecordedLocation::Connected(coven_storage::Storage::config(&storage)),
        None,
    )
    .await
    .unwrap();
    let work = coven_database::test_utils::WorkCounter::new();
    database.test_track_work(work.clone()).await.unwrap();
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
    let files = Files::new(
        coven_database::FileDatabase::new(database.clone()),
        directory.clone(),
        coven_kept_objects::KeptObjects::new(
            database.kept_storage().unwrap(),
            coven_foundation::files::FileBudget::for_test(),
        ),
        Some(Arc::new(storage.clone())),
        state.clone(),
        waits.clone(),
        ids.clone(),
        transfers,
        coven_foundation::files::FileBudget::for_test(),
        coven_foundation::network_watch::NetworkWatch::unwatched().view(),
    );
    let keys = custody.store_keys;
    let member = custody.member_keys;
    let person = custody.person;
    let ids: coven_foundation::id_source::IdSourceRef = ids.clone();
    let progress = coven_foundation::progress::ProgressChannel::new();
    let reached: Arc<dyn Storage> = Arc::new(storage.clone());
    let history = SequenceHistory::open(
        database.clone(),
        reached.clone(),
        directory.clone(),
        device,
        keys.clone(),
        member.clone(),
        person.clone(),
        state.clone(),
        clock.clone(),
        waits.clone(),
        progress.clone(),
        Arc::new(coven_sync_history::AppliedHistory::unread()),
    )
    .await
    .unwrap();
    let dependencies = Dependencies {
        history,
        database,
        storage: reached,
        keys,
        member,
        person,
        directory,
        device,
        state,
        clock,
        ids,
        waits,
        files,
        progress,
    };
    Opened { dependencies, storage, work }
}

/// The keys an installation holds, as its custody opens them.
pub struct Custody {
    /// Custody of the store's keyring.
    pub store_keys: Arc<KeySession<StoreKeyring>>,
    /// Custody of the member's identity.
    pub member_keys: Arc<KeySession<MemberIdentity>>,
    /// The person's saved entries.
    pub person: Arc<PersonEntries>,
}

/// A group of installations of one store that reach one memory storage and
/// run `Sequence` alone: they read, claim and send slots, and no operation
/// of any other part runs. One member, Ana, creates the store, and her other
/// installations read it, or register themselves by landing the slot that
/// adds their device.
pub struct SequenceGroup {
    pub shared: GroupState,
    /// Where installations keep their keys.
    pub custody: CustodyKind,
}

/// What every fixture group shares: the store, its keys, the memory storage
/// its installations reach, the clock they read and the bug sink they report
/// to.
pub struct GroupState {
    pub ids: Arc<SequentialIds>,
    pub store: StoreId,
    pub ring: StoreKeyring,
    pub storage: MemoryStorage,
    pub clock: Arc<coven_foundation::clock::FixedClock>,
    /// The app's bug sink, shared by every device of the group.
    pub bugs: Arc<coven_foundation::task::HeardBugs>,
}

impl GroupState {
    /// How many ids a new group has made: its store's and its store key's.
    const NEW_IDS: u64 = 2;

    /// A new store whose storage `storage` builds, on the group's clock.
    pub fn new(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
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
            bugs: coven_foundation::task::HeardBugs::shared(),
        }
    }

    /// Let the files that snapshots have so far reach the age at which the next
    /// snapshot of an audience is one whole file (§16.2).
    pub fn age_snapshot_files(&self) {
        self.clock.advance(coven_sync_base::WHOLE_FILE_LIFE + std::time::Duration::from_secs(1));
    }

    /// A new installation's unpublished directory.
    pub fn directory(&self) -> (tempfile::TempDir, StoreDir) {
        let temp = tempfile::tempdir().unwrap();
        let directory = StoreDirectories::new(temp.path().into(), self.bugs.clone())
            .create_store_dir(self.store, self.ids.as_ref())
            .unwrap();
        (temp, directory)
    }

    /// How `name` reaches this group's storage: an account where the
    /// provider shares stores with accounts, an S3 key on S3.
    pub fn access(&self, name: &str) -> coven_format::MemberAccess {
        match coven_storage::Storage::config(&self.storage).provider() {
            coven_storage::CloudProvider::S3 => coven_sync_base::test_support::access(name),
            _ => coven_format::MemberAccess::ProviderAccount(format!("{name}@example.org")),
        }
    }

    /// The access `ben` is admitted with: on S3 the key "ben", elsewhere an
    /// account named for his member id, so each admitted member's account is
    /// their own.
    pub fn admitted_access(&self, ben: &MemberIdentity) -> coven_format::MemberAccess {
        match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => self.access("ben"),
            _ => self.access(&ben.member().to_string()),
        }
    }

    /// A member with the keys `seed` makes.
    pub fn member(&self, seed: u8) -> MemberIdentity {
        MemberIdentity::new(
            MemberId(self.ids.new_id()),
            coven_format::test_utils::keys_from_seed(seed),
        )
    }
}

impl std::ops::Deref for SequenceGroup {
    type Target = GroupState;

    fn deref(&self) -> &GroupState {
        &self.shared
    }
}

impl std::ops::DerefMut for SequenceGroup {
    fn deref_mut(&mut self) -> &mut GroupState {
        &mut self.shared
    }
}

/// One installation of a [`SequenceGroup`].
pub struct SequenceDevice {
    pub dependencies: Dependencies,
    pub _temp: tempfile::TempDir,
    pub sequence: Sequence,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
}

impl SequenceDevice {
    /// This installation's database.
    pub fn database(&self) -> &StoreDatabase {
        &self.database
    }

    /// This installation's files.
    pub fn files(&self) -> &Files {
        &self.files
    }

    /// Read to the end of the sequence, as a pass does first.
    pub async fn read_forward(&self) -> Result<(), SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await
    }

    /// Send the slot 1 a creation decided, as the attempt it kept, and
    /// settle it. Answers `StoreExists` once another device's bytes hold
    /// slot 1, and nothing when the creation is already published.
    pub async fn publish_creation(&self) -> Result<(), SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        if self.database.current_claim().await?.is_none() {
            return Ok(());
        }
        match self.sequence.publish_current(&mut session, &mut ring, &member).await? {
            ClaimSettlement::Landed => Ok(self.database.finish_claim(None).await?),
            ClaimSettlement::NotLanded => Err(StorageFailure::StoreExists.into()),
            unsettled => panic!("slot 1 neither landed nor lost to another device: {unsettled:?}"),
        }
    }

    /// Land `change` as the slot after the last one this installation has
    /// read, claimed and sent as a write is, and apply it.
    pub async fn land_change(&self, change: StoreChange) -> Result<(), SyncError> {
        self.land(|_, _, _| Ok((SlotFrame::Admin(change), SlotKind::Admin))).await
    }

    /// Land `route`'s key in a copy slot of its own, as a device sends a
    /// change's copies before its entry (§12.1).
    pub async fn land_copy(&self, route: KeyCopyPrefix) -> Result<(), SyncError> {
        self.land(|ring, path, key| {
            let copy = coven_sync_history::seal_copy(ring, path, key, BoxPlace::KeyCopy, route)?;
            Ok((SlotFrame::KeyCopy, SlotKind::KeyCopy(copy)))
        })
        .await
    }

    /// Land the frame and kind `slot` makes, from this installation's keys
    /// and the slot's path and sealing key, as the next slot, and apply it.
    async fn land(
        &self,
        slot: impl FnOnce(&StoreKeyring, &ObjectPath, KeyId) -> Result<(SlotFrame, SlotKind), SyncError>,
    ) -> Result<(), SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        let after = session.through();
        let path = history.path(coven_merge::slot(after + 1));
        let key = ring.store_key_ids().next().ok_or(StorageFailure::MemberKeysMissing)?;
        let (frame, kind) = slot(&ring, &path, key)?;
        let device = self.device;
        let (sealing, author, claimed) = (ring.clone(), member.clone(), path.clone());
        self.database
            .begin_claim(ClaimWork::Writes(0), move |claim| {
                let header = SlotHeader { device, claim, author: author.member(), after };
                let prefix =
                    SlotObjectPrefix { format: coven_format::FormatVersion::CURRENT, key, kind };
                let bytes = slot_object::seal_bounded(
                    &claimed, &header, &frame, prefix, &sealing, &author,
                )?;
                Ok::<_, SyncError>(ClaimAttempt {
                    membership: None,
                    path: claimed.clone(),
                    bytes: Cursor::new(bytes),
                })
            })
            .await?;
        match self.sequence.publish_current(&mut session, &mut ring, &member).await? {
            ClaimSettlement::Landed => Ok(()),
            unlanded => panic!("the slot did not land: {unlanded:?}"),
        }
    }
}

/// The admission of the member `identity` makes on the installation `opened`
/// opens, with `role` and `access`, registering the device as `name`, and the
/// member's own circle key copy (§13.2).
pub fn admission(
    opened: &Dependencies,
    identity: &MemberIdentity,
    role: coven_format::admin::MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (coven_format::admin::StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_base::admitting(
        opened.history.store(),
        identity.member(),
        identity.keys().public_keys(),
        role,
        access,
        opened.device,
        name,
        &coven_foundation::id_source::UuidIds,
    )
    .unwrap()
}

/// The private circle the member `identity`'s creation or admission made, from
/// the join facts `database`'s applied state holds.
pub async fn private_circle(
    database: &StoreDatabase,
    identity: &MemberIdentity,
) -> coven_foundation::id_source::CircleId {
    let state = database.store_state().await.unwrap();
    state.members[&identity.member()].joined.circle
}

/// The outcome `coven_operations` lists for `operation`, read as `O`, the
/// outcome type of its kind.
pub async fn operation_outcome<O: coven_database::types::FromSql + Send + 'static>(
    database: &StoreDatabase,
    operation: coven_database::OperationId,
) -> Result<O, SyncError> {
    Ok(database
        .read(move |sql| {
            Ok::<_, coven_database::DbError>(sql.query_row(
                "SELECT outcome FROM coven_operations WHERE operation=?1",
                [operation.0],
                |row| row.get::<_, O>(0),
            )?)
        })
        .await?)
}

impl Default for SequenceGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl SequenceGroup {
    pub fn new() -> Self {
        Self::on(MemoryStorage::builder())
    }

    /// A group whose installations reach the deterministic provider
    /// `storage` builds, on the group's clock.
    pub fn on(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
        Self { shared: GroupState::new(storage), custody: CustodyKind::Memory }
    }

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self::on(MemoryStorage::builder().provider(coven_storage::CloudProvider::Dropbox))
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> SequenceDevice {
        let (temp, _) = self.directory();
        let identity = self.member(seed);
        self.open(temp, identity).await
    }

    /// A new installation of `ana`'s member whose custody holds the store's
    /// keys. It reads what `ana` sends, and sends nothing until it has
    /// registered.
    pub async fn reader(&self, ana: &SequenceDevice) -> SequenceDevice {
        let (temp, _) = self.directory();
        self.open(temp, ana.identity.clone()).await
    }

    /// A second installation of `ana`'s member, open and registered.
    pub async fn laptop(&self, ana: &SequenceDevice) -> SequenceDevice {
        let laptop = self.reader(ana).await;
        laptop
            .land_change(StoreChange::AddDevice {
                name: "Ana's laptop".into(),
                replaces: None,
                keeps: None,
            })
            .await
            .unwrap();
        laptop
    }

    /// Close `device` and open it again beside a copy of its installation,
    /// device id included, as restoring a backup with intact custody does.
    pub async fn copy(&self, device: SequenceDevice) -> (SequenceDevice, SequenceDevice) {
        device.database().close().await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        coven_foundation::files::copy_tree(device._temp.path(), temp.path());
        let identity = device.identity.clone();
        let original = self.open(device._temp, identity.clone()).await;
        (original, self.open(temp, identity).await)
    }

    /// Close `device` and open its installation again.
    pub async fn reopen(&self, device: SequenceDevice) -> SequenceDevice {
        device.database().close().await.unwrap();
        self.open(device._temp, device.identity).await
    }

    /// An installation of `identity` in `temp` whose custody holds the
    /// store's keys.
    pub async fn open(&self, temp: tempfile::TempDir, identity: MemberIdentity) -> SequenceDevice {
        self.open_with(temp, identity, Some(self.ring.clone()), self.storage.for_device()).await
    }

    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(
        &self,
        identity: MemberIdentity,
        storage: MemoryStorage,
    ) -> SequenceDevice {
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
    ) -> SequenceDevice {
        let (temp, _) = self.directory();
        self.open_with_clock(temp, identity, None, storage, clock).await
    }

    /// An installation of `identity` in `temp` whose store custody holds
    /// `ring`, over the group's notes and pins.
    pub async fn open_with(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
    ) -> SequenceDevice {
        self.open_with_clock(temp, identity, ring, storage, self.clock.clone()).await
    }

    /// `open_with`, reading `clock`.
    pub async fn open_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        clock: coven_foundation::clock::ClockRef,
    ) -> SequenceDevice {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
            .sync_functions(coven_sync_base::sync_functions())
            .synced_tables(vec![
                SyncedTable::new("notes", RowIdentity::SharedKey),
                SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
            ])
            .migrations(vec![Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                 CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
                   title TEXT NOT NULL)",
            )])
            .open()
            .await
            .unwrap();
        self.attach_with_clock(temp, identity, ring, storage, database, clock).await
    }

    /// An installation of `identity` in `temp` over `database`, whose store
    /// custody holds `ring`.
    pub async fn attach(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: StoreDatabase,
    ) -> SequenceDevice {
        self.attach_with_clock(temp, identity, ring, storage, database, self.clock.clone()).await
    }

    pub async fn attach_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: StoreDatabase,
        clock: coven_foundation::clock::ClockRef,
    ) -> SequenceDevice {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let keychain = Keychain::in_memory("sequence-test").unwrap();
        let (store_keys, member_keys) = coven_sync_history::test_support::open_key_sessions(
            &self.custody,
            &directory,
            self.store,
            &keychain,
            ring.as_ref(),
            &identity,
        );
        let custody = Custody {
            store_keys: Arc::new(store_keys),
            member_keys: Arc::new(member_keys),
            person: Arc::new(PersonEntries::new(keychain.clone(), self.store)),
        };
        let Opened { dependencies, storage, work } =
            open_history(&self.ids, clock, directory, database, storage, custody).await;
        let sequence = dependencies.sequence();
        SequenceDevice { _temp: temp, dependencies, sequence, storage, identity, work }
    }

    /// Ana's installation in this new group, after she made the store
    /// ([`Self::create`]): a copy of the one this test process made.
    pub async fn created(&self) -> SequenceDevice {
        static CREATED: MadeStores = MadeStores::new();
        let ([ana], ()) = CREATED
            .copy_into(self, |storage| async move {
                let group = Self::on(storage);
                let ana = group.device(1).await;
                group.create(&ana).await;
                group.made([&ana], ()).await
            })
            .await;
        self.open_copy(ana).await
    }

    /// Open an installation of this group's copy of a made store.
    pub async fn open_copy(&self, copied: CopiedInstallation) -> SequenceDevice {
        let CopiedInstallation { temp, identity, ring } = copied;
        self.open_with(temp, identity, Some(ring), self.storage.for_device()).await
    }

    /// Ana makes the store: she decides slot 1, claims the storage's
    /// location and sends it.
    pub async fn create(&self, ana: &SequenceDevice) {
        self.create_result(ana).await.unwrap();
    }

    /// `create`, with the failure it meets.
    pub async fn create_result(&self, ana: &SequenceDevice) -> Result<(), SyncError> {
        if ana.database().applied_slot().await? == 0 {
            ana.sequence
                .decide_creation(&ana.ids, "sequence tests", "Ana", vec![], &self.ring)
                .await?;
        }
        self.storage.claim_location(self.store).await?;
        ana.publish_creation().await
    }
}

/// Loading's steps arrive in the order it runs them: the scan for this
/// member's keys, the store's snapshot, each circle's, installing, the slots
/// installed with them, then reading and applying the slots after them.
/// Within a step `done` never goes backwards or passes its total, which
/// never shrinks.
pub fn assert_load_order(seen: &[coven_foundation::progress::Progress<coven_database::LoadStep>]) {
    use coven_database::LoadStep;
    let rank = |step: &LoadStep| match step {
        LoadStep::FindingKeys => 0,
        LoadStep::Streaming(coven_merge::Audience::Store) => 1,
        LoadStep::Streaming(coven_merge::Audience::Circle(_)) => 2,
        LoadStep::Installing => 3,
        LoadStep::InstallingSlots => 4,
        LoadStep::Reading => 5,
        LoadStep::Applying => 6,
    };
    for progress in seen {
        assert!(progress.done <= progress.total, "{seen:?}");
    }
    for pair in seen.windows(2) {
        let [before, after] = pair else { unreachable!() };
        assert!(rank(&before.step) <= rank(&after.step), "{seen:?}");
        if before.step == after.step {
            assert!(before.done <= after.done, "{seen:?}");
            assert!(before.total <= after.total, "{seen:?}");
        }
    }
}
