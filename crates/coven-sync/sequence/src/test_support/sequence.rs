//! The sequence part's test support: its pass, and a group of devices that
//! create a store and read, claim and send slots through `Sequence` alone,
//! with no operations engine.

use super::history::Custody as CustodyKind;
use crate::sequence_sync::PassReach;
use crate::sequence_sync::Sequence;
use crate::sequence_sync::SequenceHistory;
use coven_crypto::{
    custody::{
        InMemoryCustody, KeySession, Keychain, KeyringCustody, Passphrase, PassphraseCustody,
        PersonEntries, StoreKeychain,
    },
    MemberIdentity, StoreKey, StoreKeyring,
};
use coven_database::{
    ClaimAttempt, ClaimSettlement, ClaimWork, DatabaseBuilder, DbError, Migration, RowIdentity,
    StoreDatabase, SyncedTable,
};
use coven_format::{
    admin::StoreChange,
    sealed_slot::{SlotKind, SlotObjectPrefix},
    sequence::{SlotFrame, SlotHeader},
};
use coven_foundation::{
    files::{StoreDir, StoreDirAccess, StoreDirectories, StoreFile},
    id_source::{IdSource, KeyId, MemberId, SequentialIds, StoreId},
};
use coven_storage::{test_utils::MemoryStorage, Storage, StorageFailure};
use coven_sync_base::{RetryWaits, SequenceState, SequenceStatus, SyncError};
use coven_sync_files::{Files, TransferLimits};
use coven_sync_objects::{history::History, slot_object};
use std::io::Cursor;
use std::sync::Arc;

impl Sequence {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Sequence(self).pass().await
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
        let member = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let circle = crate::NewCircle {
            circle: coven_foundation::id_source::CircleId(self.history.ids.new_id()),
            name: "Private".into(),
            key: coven_foundation::id_source::KeyId(self.history.ids.new_id()),
        };
        let mut ring = ring.clone();
        ring.insert_circle_key(coven_crypto::CircleKey::generate(circle.circle, circle.key)?)?;
        self.history.keys.persist(&ring)?;
        let recorded =
            circle.clone().recorded(&ring, self.history.database.breaking_version().await?)?;
        crate::decide_creation(
            &self.history.database,
            crate::Creation {
                store: self.history.store(),
                name: name.into(),
                device: self.history.device,
                device_name: device_name.into(),
                member: &member,
                person: "Ana".into(),
                circle,
                circles,
                ring: &ring,
            },
        )
        .await?;
        let originals = self.history.database.original_slots().await?;
        let identity = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.history.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let history = History::restore(&originals, self.history.store(), &mut ring, &identity)?;
        let mut session = self.history.lock().await;
        session.applied(history, self.history.database.applied_slot().await?);
        Ok(recorded)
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

/// An installation opened over a database: its history, its storage as the
/// installation reaches it, and the count of its database's work.
pub(crate) struct Opened {
    pub(crate) history: SequenceHistory,
    pub(crate) storage: MemoryStorage,
    pub(crate) work: coven_database::test_utils::WorkCounter,
}

/// Open an installation's history over `database` and `storage`, with its
/// custody opened, as the app's opening does with storage set up, before any
/// loop runs.
pub(crate) async fn open_history(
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
        Some(Arc::new(storage.clone())),
        state.clone(),
        waits.clone(),
        ids.clone(),
        transfers,
        coven_foundation::files::FileBudget::for_test(),
        clock.clone(),
        coven_foundation::network_watch::NetworkWatch::unwatched().view(),
    );
    let history = SequenceHistory::open(
        database,
        Arc::new(storage.clone()),
        directory,
        device,
        custody.store_keys,
        custody.member_keys,
        custody.person,
        state,
        clock,
        ids.clone(),
        waits,
        files,
    )
    .await
    .unwrap();
    Opened { history, storage, work }
}

/// The keys an installation holds, as its custody opens them.
pub(crate) struct Custody {
    pub(crate) store_keys: Arc<KeySession<StoreKeyring>>,
    pub(crate) member_keys: Arc<KeySession<MemberIdentity>>,
    pub(crate) person: Arc<PersonEntries>,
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
    pub _temp: tempfile::TempDir,
    pub sequence: Sequence,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
}

impl SequenceDevice {
    /// This installation's database.
    pub fn database(&self) -> &StoreDatabase {
        &self.sequence.history.database
    }

    /// This installation's files.
    pub fn files(&self) -> &Files {
        &self.sequence.history.files
    }

    /// Read to the end of the sequence, as a pass does first.
    pub async fn read_forward(&self) -> Result<(), SyncError> {
        let history = &self.sequence.history;
        let mut session = history.lock().await;
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await
    }

    /// Send the slot 1 a creation decided, as the attempt it kept, and
    /// settle it. Answers `StoreExists` once another device's bytes hold
    /// slot 1, and nothing when the creation is already published.
    pub async fn publish_creation(&self) -> Result<(), SyncError> {
        let history = &self.sequence.history;
        let mut session = history.lock().await;
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        if history.database.current_claim().await?.is_none() {
            return Ok(());
        }
        match self.sequence.publish_current(&mut session, &mut ring, &member).await? {
            ClaimSettlement::Landed => Ok(history.database.finish_claim(None).await?),
            ClaimSettlement::NotLanded => Err(StorageFailure::StoreExists.into()),
            unsettled => panic!("slot 1 neither landed nor lost to another device: {unsettled:?}"),
        }
    }

    /// Land `change` as the slot after the last one this installation has
    /// read, claimed and sent as a write is, and apply it.
    pub async fn land_change(&self, change: StoreChange) -> Result<(), SyncError> {
        let history = &self.sequence.history;
        let mut session = history.lock().await;
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        let after = session.through();
        let path = history.path(coven_merge::slot(after + 1));
        let key = ring.store_key_ids().next().ok_or(StorageFailure::MemberKeysMissing)?;
        let frame = SlotFrame::Admin(change);
        let device = history.device;
        let (sealing, author, claimed) = (ring.clone(), member.clone(), path.clone());
        history
            .database
            .begin_claim(ClaimWork::Writes(0), move |claim| {
                let header = SlotHeader { device, claim, author: author.member(), after };
                let prefix = SlotObjectPrefix {
                    format: coven_format::FormatVersion::CURRENT,
                    key,
                    kind: SlotKind::Admin,
                };
                let bytes = slot_object::seal_bounded(
                    &claimed, &header, &frame, prefix, &sealing, &author,
                )?;
                Ok::<_, SyncError>(ClaimAttempt {
                    path: claimed.clone(),
                    bytes: Cursor::new(bytes),
                })
            })
            .await?;
        match self.sequence.publish_current(&mut session, &mut ring, &member).await? {
            ClaimSettlement::Landed => Ok(()),
            unlanded => panic!("the change did not land: {unlanded:?}"),
        }
    }
}

/// The store and member key sessions an installation opens over `custody`,
/// holding `ring` and `identity` when the custody holds none yet.
pub(crate) fn open_key_sessions(
    custody: &CustodyKind,
    directory: &StoreDir,
    store: StoreId,
    keychain: &Arc<Keychain>,
    ring: Option<&StoreKeyring>,
    identity: &MemberIdentity,
) -> (KeySession<StoreKeyring>, KeySession<MemberIdentity>) {
    let (store_keys, member_keys) = match custody {
        CustodyKind::Memory => (
            KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
            KeySession::open(Arc::new(InMemoryCustody::empty())).unwrap(),
        ),
        CustodyKind::Passphrase => (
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
        CustodyKind::Keychain => {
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

/// The person's restore codes, over `history`'s custody and `keychain`, and
/// the person's entries they keep. `storage` is the provider the installation
/// reaches.
pub(crate) fn restore_codes(
    history: &SequenceHistory,
    storage: &MemoryStorage,
    keychain: Arc<Keychain>,
) -> (crate::RestoreCodes, Arc<PersonEntries>) {
    let store = Arc::new(StoreKeychain::new(keychain.clone(), history.store()));
    let person = Arc::new(PersonEntries::new(keychain, history.store()));
    coven_storage::record_config(&history.directory, &coven_storage::Storage::config(storage))
        .unwrap();
    (
        crate::RestoreCodes::new(
            history.directory.clone(),
            history.database.clone(),
            history.member.clone(),
            Arc::new(crate::DeviceCredentials::new(
                store,
                person.clone(),
                history.directory.clone(),
                None,
            )),
        ),
        person,
    )
}

/// The admission of the member `identity` makes on the installation `history`
/// opens, with `role` and `access`, registering the device as `name`, and the
/// member's own circle key copy (§13.2).
pub(crate) fn admission(
    history: &SequenceHistory,
    identity: &MemberIdentity,
    role: coven_format::admin::MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (coven_format::admin::StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_base::admitting(
        history.store(),
        identity.member(),
        identity.keys().public_keys(),
        role,
        access,
        history.device,
        name,
        &coven_foundation::id_source::UuidIds,
    )
    .unwrap()
}

/// The private circle the member `identity`'s creation or admission made, from
/// the join facts `database`'s applied state holds.
pub(crate) async fn private_circle(
    database: &StoreDatabase,
    identity: &MemberIdentity,
) -> coven_foundation::id_source::CircleId {
    let state = database.store_state().await.unwrap();
    state.members[&identity.member()].joined.circle
}

/// The outcome `coven_operations` lists for `operation`, read as `O`, the
/// outcome type of its kind.
pub(crate) async fn operation_outcome<O: coven_database::types::FromSql + Send + 'static>(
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

impl GroupState {
    /// Ana makes the store with `access` to its storage: she decides slot 1
    /// unless the installation has applied it, claims the storage's
    /// location, sends it, and claims Set up storage.
    pub(crate) async fn create_store(
        &self,
        sequence: &Sequence,
        operations: &crate::sequence_sync::Operations,
        access: coven_format::MemberAccess,
    ) -> Result<(), SyncError> {
        if sequence.history.database.applied_slot().await? == 0 {
            sequence.decide_creation("sequence tests", "Ana", vec![], &self.ring).await?;
        }
        self.storage.claim_location(self.store).await?;
        operations.publish_creation().await?;
        operations.administer(coven_format::admin::StoreChange::SetUpStorage { access }).await
    }

    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own. Neither device has passed yet.
    pub(crate) async fn admit_as_admin(
        &self,
        operations: &crate::sequence_sync::Operations,
        ben: &SequenceHistory,
        ben_identity: &MemberIdentity,
    ) {
        let admission = admission(
            ben,
            ben_identity,
            coven_format::admin::MemberRole::Admin,
            self.admitted_access(ben_identity),
            "Ben",
        );
        operations.administer_admission(admission).await.unwrap();
    }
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
            .land_change(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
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

    pub(crate) async fn attach_with_clock(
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
        let (store_keys, member_keys) = open_key_sessions(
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
        let Opened { history, storage, work } =
            open_history(&self.ids, clock, directory, database, storage, custody).await;
        SequenceDevice { _temp: temp, sequence: Sequence::new(history), storage, identity, work }
    }

    /// Ana makes the store: she decides slot 1, claims the storage's
    /// location and sends it.
    pub async fn create(&self, ana: &SequenceDevice) {
        self.create_result(ana).await.unwrap();
    }

    /// `create`, with the failure it meets.
    pub async fn create_result(&self, ana: &SequenceDevice) -> Result<(), SyncError> {
        if ana.database().applied_slot().await? == 0 {
            ana.sequence.decide_creation("sequence tests", "Ana", vec![], &self.ring).await?;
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
