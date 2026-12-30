//! The whole store's test support: a group of installations that run
//! `SequenceSync` over one memory storage, and the checks tests make of them.

use crate::SequenceSync;
use coven_crypto::{
    custody::{Keychain, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::StoreDatabase;
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::{
    files::StoreDirectories,
    id_source::{IdSource, MemberId},
};
use coven_storage::test_utils::MemoryStorage;
use coven_storage::Storage;
pub use coven_sync_base::test_support::access;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_history::test_support::open_key_sessions;
use coven_sync_keys::RestoreCodes;
use coven_sync_retention::Retention;
use std::sync::Arc;

pub use coven_sync_retention::test_support::insert_large_note;
pub use coven_sync_sequence::test_support::{insert, pin, pins, rows, GroupState};
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};

pub struct Device {
    pub dependencies: coven_sync_sequence::test_support::Dependencies,
    pub _temp: tempfile::TempDir,
    pub sync: Arc<SequenceSync>,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
    /// Holds the person's entries, and keys under `Custody::Keychain`.
    pub keychain: Arc<Keychain>,
}
impl std::ops::Deref for Device {
    type Target = coven_sync_sequence::test_support::Dependencies;

    fn deref(&self) -> &Self::Target {
        &self.dependencies
    }
}

impl Device {
    /// The invites facet, with the app's write steps over this installation.
    pub fn invites(&self) -> coven_sync_invites::test_support::AppInvites {
        coven_sync_invites::test_support::AppInvites {
            invites: self.sync.invites().clone(),
            opened: self.dependencies.clone(),
        }
    }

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
        self.device
    }
    pub fn database(&self) -> &StoreDatabase {
        &self.database
    }
}
pub struct Group {
    /// The store, keys, storage, clock and bug sink every fixture group has.
    pub shared: GroupState,
    /// The app schema version installations open at.
    pub version: std::sync::atomic::AtomicU32,
    /// Whether a breaking migration journals the raises passes publish.
    pub raises: std::sync::atomic::AtomicBool,
    /// Whether the app also syncs `deeds`, a table whose rows only their
    /// creating member may change (§9.6).
    pub owned: std::sync::atomic::AtomicBool,
    pub joining: std::sync::atomic::AtomicBool,
    pub custody: Custody,
}

impl std::ops::Deref for Group {
    type Target = GroupState;

    fn deref(&self) -> &GroupState {
        &self.shared
    }
}

impl std::ops::DerefMut for Group {
    fn deref_mut(&mut self) -> &mut GroupState {
        &mut self.shared
    }
}
pub use coven_sync_history::test_support::Custody;
impl Group {
    pub fn new() -> Self {
        Self::on(MemoryStorage::builder())
    }
    /// A group whose devices reach the deterministic provider `storage`
    /// builds, on the group's clock.
    pub fn on(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
        Self {
            shared: GroupState::new(storage),
            version: 1.into(),
            raises: false.into(),
            owned: false.into(),
            joining: false.into(),
            custody: Custody::Memory,
        }
    }
    pub async fn device(&self, seed: u8) -> Device {
        let (temp, _) = self.directory();
        let identity = self.member(seed);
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
        device.database.close().await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        coven_foundation::files::copy_tree(device._temp.path(), temp.path());
        let identity = device.identity.clone();
        let original = self.open(device._temp, identity.clone()).await;
        (original, self.open(temp, identity).await)
    }
    /// Close `device` and open its installation again at the group's
    /// current schema version.
    pub async fn reopen(&self, device: Device) -> Device {
        device.database.close().await.unwrap();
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
    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self::on(MemoryStorage::builder().provider(coven_storage::CloudProvider::Dropbox))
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
        let database = coven_sync_history::test_support::open_database(
            directory,
            self.version.load(std::sync::atomic::Ordering::SeqCst),
            self.raises.load(std::sync::atomic::Ordering::SeqCst).then_some(
                Retention::migration_operation
                    as coven_sync_history::test_support::MigrationOperation,
            ),
            self.owned.load(std::sync::atomic::Ordering::SeqCst),
            self.joining.load(std::sync::atomic::Ordering::SeqCst),
        )
        .await;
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
        let (store_keys, member_keys) = open_key_sessions(
            &self.custody,
            &directory,
            self.store,
            &keychain,
            ring.as_ref(),
            &identity,
        );
        let custody = coven_sync_sequence::test_support::Custody {
            store_keys: Arc::new(store_keys),
            member_keys: Arc::new(member_keys),
            person: Arc::new(PersonEntries::new(keychain.clone(), self.store)),
        };
        let opened = coven_sync_sequence::test_support::open_history(
            &self.ids, clock, directory, database, storage, custody,
        )
        .await;
        let dependencies = opened.dependencies;
        let sync = Arc::new(SequenceSync::over(
            dependencies.history.clone(),
            dependencies.database.clone(),
            dependencies.storage.clone(),
            dependencies.directory.clone(),
            dependencies.device,
            dependencies.keys.clone(),
            dependencies.member.clone(),
            dependencies.state.clone(),
            dependencies.clock.clone(),
            dependencies.ids.clone(),
            dependencies.waits.clone(),
            dependencies.files.clone(),
            dependencies.progress.clone(),
        ));
        Device {
            dependencies,
            _temp: temp,
            sync,
            storage: opened.storage,
            identity,
            work: opened.work,
            keychain,
        }
    }
    /// Ana's installation in this new group, after she made the store
    /// ([`Self::create`]): a copy of the one this test process made.
    pub async fn created(&self) -> Device {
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
    /// Ana's and Ben's installations in this new group, after she made the
    /// store and admitted him ([`Self::admit`]): copies of the ones this test
    /// process made.
    pub async fn admitted(&self) -> (Device, Device) {
        static ADMITTED: MadeStores = MadeStores::new();
        let ([ana, ben], ()) = ADMITTED
            .copy_into(self, |storage| async move {
                let group = Self::on(storage);
                let (ana, ben) = (group.device(1).await, group.device(2).await);
                group.create(&ana).await;
                group.admit(&ana, &ben).await;
                group.made([&ana, &ben], ()).await
            })
            .await;
        (self.open_copy(ana).await, self.open_copy(ben).await)
    }
    /// Open an installation of this group's copy of a made store, at the
    /// group's schema version.
    pub async fn open_copy(&self, copied: CopiedInstallation) -> Device {
        let CopiedInstallation { temp, identity, ring } = copied;
        self.open_with(temp, identity, Some(ring), self.storage.for_device()).await
    }
    /// Ana makes the store: from her provider account where the provider
    /// shares stores with accounts, with her S3 key on S3.
    pub async fn create(&self, ana: &Device) {
        self.create_as(ana, self.access("ana")).await.unwrap();
    }
    pub async fn create_result(&self, ana: &Device) -> Result<(), SyncError> {
        self.create_as(ana, self.access("ana")).await
    }
    async fn create_as(
        &self,
        ana: &Device,
        access: coven_format::MemberAccess,
    ) -> Result<(), SyncError> {
        coven_sync_operations::test_support::create_store(
            self,
            ana.sync.sequence(),
            ana.sync.operations(),
            access,
        )
        .await
    }
    /// Ana admits `ben` as an admin, with access of the store's kind.
    pub async fn admit(&self, ana: &Device, ben: &Device) {
        coven_sync_operations::test_support::admit_as_admin(
            self,
            ana.sync.operations(),
            ben,
            &ben.identity,
        )
        .await;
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
    coven_sync_sequence::test_support::admission(device, &device.identity, role, access, name)
}

impl Device {
    /// What the sync state shows.
    pub fn status(&self) -> SequenceStatus {
        self.state.subscribe().borrow().clone()
    }

    /// The slot this installation is blocked at, if any.
    pub async fn blocked(&self) -> Option<coven_sync_base::PendingRecord> {
        self.history.lock().await.blocked().cloned()
    }

    /// The history this installation has applied.
    pub async fn history(&self) -> coven_sync_objects::history::History {
        self.history.lock().await.history().clone()
    }

    /// The floor this installation has read, if any.
    pub async fn floor(&self) -> Option<coven_sync_objects::floor_object::FloorObject> {
        self.history.lock().await.floor().cloned()
    }

    /// Whether this installation's custody holds store keys.
    pub fn holds_store_keys(&self) -> bool {
        self.keys.read().unwrap().is_some()
    }

    /// The store keys in this installation's custody.
    pub fn ring(&self) -> StoreKeyring {
        self.keys.read().unwrap().unwrap()
    }

    /// The floor storage holds, read as a pass reads it: against the floor
    /// this installation has not read yet.
    pub async fn read_floor(&self) -> Option<coven_sync_objects::floor_object::FloorObject> {
        let mut ring = self.ring();
        self.history.read_floor(None, &mut ring, &self.identity).await.unwrap()
    }

    /// The floor storage holds, which must exist.
    pub async fn stored_floor(&self) -> coven_sync_objects::floor_object::FloorObject {
        self.history.stored_floor(&self.identity).await
    }
}

impl Device {
    /// Retry an operation and run the whole pass, as the app's retry does
    /// through a write.
    pub async fn retry_pending_operation(
        &self,
        id: coven_database::OperationId,
    ) -> Result<SequenceStatus, SyncError> {
        self.history.retry_operation(id).await?;
        self.sync.pass().await
    }

    /// Retain the sequence as a pass does once the grace period has passed:
    /// the floor, and the deletion of the slots below it.
    pub async fn retain_sequence(&self) -> Result<(), SyncError> {
        let mut session = self.history.lock().await;
        let mut ring = self.sync.sequence().ring(&mut session, &self.identity).await?;
        self.sync.retention().retain_sequence(&mut session, &mut ring, &self.identity).await
    }

    /// Load `floor` as a pass that meets it does, with the session locked.
    pub async fn reload_floor(
        &self,
        floor: coven_sync_objects::floor_object::FloorObject,
    ) -> Result<(), SyncError> {
        let mut session = self.history.lock().await;
        let mut ring = self.sync.sequence().ring(&mut session, &self.identity).await?;
        self.history.reload_floor(&mut session, floor, &mut ring, &self.identity, None).await
    }
}

/// Decide Ana's slot 1 in her database, as creating the store does, and let
/// her owner see it.
pub async fn decide_for(group: &Group, ana: &Device) -> Result<(), SyncError> {
    ana.sync
        .sequence()
        .decide_creation_through(
            &ana.ids,
            coven_sync_operations::creation_operation,
            "sequence tests",
            "Ana",
            vec![],
            &group.ring,
        )
        .await
        .map(drop)
}

impl Device {
    /// The retry waits this installation keeps.
    pub fn waits(&self) -> &Arc<coven_sync_base::RetryWaits> {
        &self.waits
    }

    /// The store this installation belongs to.
    pub fn store(&self) -> coven_foundation::id_source::StoreId {
        self.history.store()
    }

    /// Slot 1 as this device decided it, the bytes its creation kept.
    pub async fn kept_slot_1(&self) -> Vec<u8> {
        self.database()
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
        self.keys.persist(ring).unwrap();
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
}

impl Device {
    /// Open the owner again over this installation's own handles, as the
    /// app's opening does, without the history this installation applied.
    pub async fn open_owner(&self) -> Result<SequenceSync, SyncError> {
        let held = &self.dependencies;
        SequenceSync::open(
            held.database.clone(),
            held.storage.clone(),
            held.directory.clone(),
            held.device,
            held.keys.clone(),
            held.member.clone(),
            held.person.clone(),
            Arc::new(coven_sync_base::SequenceState::new()),
            held.clock.clone(),
            held.ids.clone(),
            held.waits.clone(),
            held.files.clone(),
        )
        .await
    }

    /// The member identity this installation's custody holds now.
    pub fn member_identity(&self) -> MemberIdentity {
        self.member.read().unwrap().unwrap()
    }

    /// The slot a join's scan of the sequence has read through.
    pub async fn scanned(&self) -> coven_merge::Slot {
        self.history.lock().await.copy_scan().next
    }

    /// The slot this installation's session has applied through.
    pub async fn through(&self) -> u64 {
        self.history.lock().await.through()
    }

    /// Read to the end of the sequence, as a pass does first.
    pub async fn read_forward(&self) {
        let mut session = self.history.lock().await;
        let mut ring = self.ring();
        self.sync.sequence().read_forward(&mut session, &mut ring, &self.identity).await.unwrap();
    }

    /// Settle the open claim against what storage holds, with `ring`.
    pub async fn settle_open(
        &self,
        ring: &mut StoreKeyring,
    ) -> Result<Option<coven_database::ClaimSettlement>, SyncError> {
        let mut session = self.history.lock().await;
        self.sync.sequence().settle_open(&mut session, ring, &self.identity).await
    }

    /// Whether `identity` may still send, as the pass checks before it sends.
    pub async fn check_binding(&self, identity: &MemberIdentity) -> Result<(), SyncError> {
        let session = self.history.lock().await;
        self.history.check_binding(&session, identity)
    }

    /// The person's restore codes, over this installation's custody and
    /// `keychain`, and the person's entries they keep.
    pub fn restore_codes(&self, keychain: Arc<Keychain>) -> (RestoreCodes, Arc<PersonEntries>) {
        coven_sync_keys::test_support::restore_codes(self, &self.storage, keychain)
    }
}

/// The private circle `device`'s member's creation or admission made, from
/// the join facts its applied state holds.
pub async fn private_circle(device: &Device) -> coven_foundation::id_source::CircleId {
    coven_sync_sequence::test_support::private_circle(device.database(), &device.identity).await
}

/// Whether `record` is the body of a retained snapshot a retention pass
/// journaled.
pub fn is_live_body(record: &coven_database::OperationRecord) -> bool {
    coven_sync_retention::is_live_body(record)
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

/// Raise and snapshot, at `version`, the circle `ben`'s admission made, the one
/// circle of his below the store's version: retention keeps what a rebuild of
/// a circle below the store would read until he does (§16.6).
pub async fn raise_admitted_circle(ben: &Device, version: u32) {
    let audience = coven_merge::Audience::Circle(private_circle(ben).await);
    ben.sync.operations().raise_schema(audience.clone(), version).await.unwrap();
    ben.sync.operations().snapshot(audience).await.unwrap();
}

/// Faults refusing every snapshot `device` would create of `audiences`.
pub fn refuse_snapshots(
    group: &Group,
    device: &Device,
    audiences: &[coven_merge::Audience],
) -> coven_storage::test_utils::Faults {
    coven_sync_history::test_support::refuse_snapshots(group.store, device.device_id(), audiences)
}
