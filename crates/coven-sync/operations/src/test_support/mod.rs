//! The operations part's test support: its pass, and a group of devices that
//! create a store, administer changes and admit members through `Operations`
//! and the parts below it alone, with no rotation, access, invite or retention
//! step of any part above.

use crate::Operations;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::OperationId;
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::files::StoreDirectories;
use coven_foundation::id_source::{CircleId, KeyId};
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::operation_outcome::SettledByPass;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_history::Session;
use coven_sync_sequence::test_support::{
    CopiedInstallation, GroupState, MadeStores, SequenceDevice, SequenceGroup,
};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

impl Operations {
    /// The pass's steps through the operations part and the parts below it.
    /// The owed copies come after the steps of every part above this one
    /// (key rotation replaces member keys that the copies seal to), so the
    /// parts above name them in their own steps and not here.
    pub async fn pass_steps(
        &self,
        session: &mut Session,
    ) -> Result<Option<(StoreKeyring, MemberIdentity)>, SyncError> {
        let (mut ring, member) = self.begin_pass(session).await?;
        if !self.history.registered(session) {
            return Ok(None);
        }
        self.send_owed_copies(session, &mut ring, &member).await?;
        Ok(Some((ring, member)))
    }

    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        self.pass_steps(&mut session).await?;
        Ok(history.end_pass(&session))
    }

    /// Retry an operation and run this part's pass, as the app's retry does
    /// through a write.
    pub async fn retry_pending_operation(
        &self,
        id: OperationId,
    ) -> Result<SequenceStatus, SyncError> {
        self.history.retry_operation(id).await?;
        self.pass().await
    }
}

/// A group of installations of one store that reach one memory storage and
/// run `Operations` and the parts below it: they create the store, administer
/// changes, admit members and run operations, and no step of rotation,
/// provider access, invites or retention runs. Ana creates the store.
pub struct OperationsGroup {
    pub base: SequenceGroup,
    /// The app schema version installations open at.
    pub version: AtomicU32,
    /// What a breaking migration journals as the raises passes publish, once
    /// [`Self::journal_raises`] sets it: the retention part's, which this part
    /// cannot name. No raises are journaled before.
    raises: std::sync::Mutex<Option<coven_sync_history::test_support::MigrationOperation>>,
    /// Whether the app also syncs `deeds`, a table whose rows only their
    /// creating member may change (§9.6).
    pub owned: AtomicBool,
}

impl std::ops::Deref for OperationsGroup {
    type Target = GroupState;

    fn deref(&self) -> &GroupState {
        &self.base.shared
    }
}

impl std::ops::DerefMut for OperationsGroup {
    fn deref_mut(&mut self) -> &mut GroupState {
        &mut self.base.shared
    }
}

/// One installation of an [`OperationsGroup`].
pub struct OperationsDevice {
    pub inner: SequenceDevice,
    pub operations: Operations,
}

impl std::ops::Deref for OperationsDevice {
    type Target = SequenceDevice;

    fn deref(&self) -> &SequenceDevice {
        &self.inner
    }
}

impl Default for OperationsGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl OperationsGroup {
    pub fn new() -> Self {
        Self::on(MemoryStorage::builder())
    }

    /// Make a breaking migration of installations opened from now on journal
    /// the raises `operation` makes.
    pub fn journal_raises(&self, operation: coven_sync_history::test_support::MigrationOperation) {
        *self.raises.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(operation);
    }

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self::on(MemoryStorage::builder().provider(coven_storage::CloudProvider::Dropbox))
    }

    /// A group whose installations reach the deterministic provider
    /// `storage` builds, on the group's clock.
    pub fn on(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
        Self {
            base: SequenceGroup::on(storage),
            version: 1.into(),
            raises: std::sync::Mutex::new(None),
            owned: false.into(),
        }
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> OperationsDevice {
        let (temp, _) = self.directory();
        let identity = self.member(seed);
        self.open(temp, identity).await
    }

    /// Close `device` and open its installation again at the group's current
    /// schema version.
    pub async fn reopen(&self, device: OperationsDevice) -> OperationsDevice {
        device.database().close().await.unwrap();
        self.open(device.inner._temp, device.inner.identity).await
    }

    /// An installation of `identity` in `temp` whose custody holds the
    /// store's keys.
    pub async fn open(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
    ) -> OperationsDevice {
        self.open_with(temp, identity, Some(self.ring.clone()), self.storage.for_device()).await
    }

    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(
        &self,
        identity: MemberIdentity,
        storage: MemoryStorage,
    ) -> OperationsDevice {
        let (temp, _) = self.directory();
        self.open_with(temp, identity, None, storage).await
    }

    /// An installation of `identity` in `temp` whose store custody holds
    /// `ring`, over the group's notes and pins at its schema version.
    pub async fn open_with(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
    ) -> OperationsDevice {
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
    ) -> OperationsDevice {
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let raises = *self.raises.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let database = coven_sync_history::test_support::open_database(
            directory,
            self.version.load(Ordering::SeqCst),
            raises,
            self.owned.load(Ordering::SeqCst),
            false,
        )
        .await;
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
        database: coven_database::StoreDatabase,
    ) -> OperationsDevice {
        self.attach_with_clock(temp, identity, ring, storage, database, self.clock.clone()).await
    }

    async fn attach_with_clock(
        &self,
        temp: tempfile::TempDir,
        identity: MemberIdentity,
        ring: Option<StoreKeyring>,
        storage: MemoryStorage,
        database: coven_database::StoreDatabase,
        clock: coven_foundation::clock::ClockRef,
    ) -> OperationsDevice {
        let inner =
            self.base.attach_with_clock(temp, identity, ring, storage, database, clock).await;
        let operations = operations(&inner.dependencies, inner.sequence.clone());
        OperationsDevice { inner, operations }
    }

    /// Ana's installation in this new group, after she made the store
    /// ([`Self::create`]): a copy of the one this test process made.
    pub async fn created(&self) -> OperationsDevice {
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
    pub async fn admitted(&self) -> (OperationsDevice, OperationsDevice) {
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
    pub async fn open_copy(&self, copied: CopiedInstallation) -> OperationsDevice {
        let CopiedInstallation { temp, identity, ring } = copied;
        self.open_with(temp, identity, Some(ring), self.storage.for_device()).await
    }

    /// Ana makes the store: she decides slot 1, claims the storage's location,
    /// sends it and sets up storage with her access.
    pub async fn create(&self, ana: &OperationsDevice) {
        self.create_result(ana).await.unwrap();
    }

    /// `create`, with the failure it meets.
    pub async fn create_result(&self, ana: &OperationsDevice) -> Result<(), SyncError> {
        create_store(self, &ana.sequence, &ana.operations, self.access("ana")).await
    }

    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own.
    pub async fn admit(&self, ana: &OperationsDevice, ben: &OperationsDevice) {
        admit_as_admin(self, &ana.operations, ben, &ben.identity).await;
        ben.operations.pass().await.unwrap();
        ana.operations.pass().await.unwrap();
    }
}

/// The operations facet over `sequence`, which `dependencies` opened.
pub fn operations(
    dependencies: &coven_sync_sequence::test_support::Dependencies,
    sequence: coven_sync_sequence::Sequence,
) -> Operations {
    Operations::new(
        dependencies.history.clone(),
        sequence,
        dependencies.database.clone(),
        dependencies.storage.clone(),
        dependencies.keys.clone(),
        dependencies.member.clone(),
        dependencies.directory.clone(),
        dependencies.device,
        dependencies.waits.clone(),
        dependencies.clock.clone(),
    )
}

/// The private circle `device`'s member's creation or admission made, from the
/// join facts its applied state holds.
pub async fn private_circle(device: &OperationsDevice) -> CircleId {
    coven_sync_sequence::test_support::private_circle(device.database(), &device.identity).await
}

/// The admission of `device`'s member with `role` and `access`, registering the
/// device as `name`, and the member's own circle key copy (§13.2).
pub fn admission(
    device: &OperationsDevice,
    role: MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_sequence::test_support::admission(device, &device.identity, role, access, name)
}

impl Operations {
    /// Journal an admin change in a write of the device's own, as the app's
    /// write step does, and ask for a pass.
    pub async fn journal(&self, change: StoreChange) -> OperationId {
        let (device, state) = (self.device, self.history.shown_state());
        let held = self.member.read().unwrap().unwrap();
        self.database
            .write_as(move |sql| {
                crate::admin_journal::journal_change(&sql, device, &held, state, |_, _| Ok(change))
            })
            .await
            .unwrap()
            .expect("the change journals")
    }

    /// The operation's outcome, as `coven_operations` lists it.
    pub async fn outcome(&self, operation: OperationId) -> Option<coven_sync_base::ChangeOutcome> {
        self.database
            .read(move |sql| {
                Ok::<_, coven_database::DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations WHERE operation=?1",
                    [operation.0],
                    |row| row.get::<_, Option<coven_sync_base::ChangeOutcome>>(0),
                )?)
            })
            .await
            .unwrap()
    }

    /// Journal the making of a circle as the app's write step does, without a
    /// pass: the circle and the operation that makes it.
    pub async fn journal_circle(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        name: &str,
    ) -> Result<(CircleId, OperationId), SyncError> {
        let (device, state) = (self.device, self.history.shown_state());
        let held = self.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        let circle = CircleId(ids.new_id());
        let key = KeyId(ids.new_id());
        let name = name.to_owned();
        let operation = self
            .database
            .write_as(move |sql| {
                crate::admin_journal::journal_circle(&sql, device, &held, state, circle, key, name)
            })
            .await?;
        Ok((circle, operation))
    }

    /// The outcome a change's operation settled with, as its rejection if it
    /// was refused.
    pub async fn settled_change(&self, operation: OperationId) -> Result<(), SyncError> {
        let outcome: coven_sync_base::FreshChangeOutcome = self
            .database
            .read(move |sql| {
                Ok::<_, coven_database::DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations WHERE operation=?1",
                    [operation.0],
                    |row| row.get(0),
                )?)
            })
            .await?;
        outcome.settled()
    }

    /// Make a circle as the app's write step does, and run the pass that lands
    /// it, returning its rejection as the error.
    pub async fn create_circle(
        &self,
        ids: &coven_foundation::id_source::IdSourceRef,
        name: &str,
    ) -> Result<CircleId, SyncError> {
        let (circle, operation) = self.journal_circle(ids, name).await?;
        self.pass().await?;
        self.settled_change(operation).await?;
        Ok(circle)
    }

    /// Journal the replacement of another active member's public pair with
    /// `keys` as the app's write step does, without a pass (§10.1, §12.3).
    /// `None` when the step journaled nothing.
    pub async fn journal_member_keys_replacement_for(
        &self,
        member: coven_foundation::id_source::MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<Option<OperationId>, SyncError> {
        let (device, state) = (self.device, self.history.shown_state());
        let held = self.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        self.database
            .write_as(move |sql| {
                crate::admin_journal::journal_member_keys_replacement(
                    &sql, device, &held, state, member, keys,
                )
            })
            .await
    }

    /// Replace another active member's public pair with `keys` as the app's
    /// write step does, and run the pass that lands it (§10.1, §12.3).
    pub async fn replace_member_keys_for(
        &self,
        member: coven_foundation::id_source::MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        self.journal_member_keys_replacement_for(member, keys).await?;
        self.pass().await?;
        Ok(())
    }
}

/// Ana makes the store with `access` to its storage: she decides slot 1 unless
/// the installation has applied it, claims the storage's location, sends it,
/// and claims Set up storage.
pub async fn create_store(
    state: &GroupState,
    sequence: &coven_sync_sequence::Sequence,
    operations: &Operations,
    access: coven_format::MemberAccess,
) -> Result<(), SyncError> {
    if operations.database.applied_slot().await? == 0 {
        sequence
            .decide_creation_through(
                &(state.ids.clone() as coven_foundation::id_source::IdSourceRef),
                crate::creation_operation,
                "sequence tests",
                "Ana",
                vec![],
                &state.ring,
            )
            .await?;
    }
    state.storage.claim_location(state.store).await?;
    operations.publish_creation().await?;
    operations.administer(StoreChange::SetUpStorage { access }).await
}

/// Ana admits `ben` as an admin, with access of the store's kind: on S3 the key
/// "ben", elsewhere an account named for his member id, so each admitted
/// member's account is their own. Neither device has passed yet.
pub async fn admit_as_admin(
    state: &GroupState,
    operations: &Operations,
    opened: &coven_sync_sequence::test_support::Dependencies,
    ben_identity: &MemberIdentity,
) {
    let admission = coven_sync_sequence::test_support::admission(
        opened,
        ben_identity,
        MemberRole::Admin,
        state.admitted_access(ben_identity),
        "Ben",
    );
    operations.administer_admission(admission).await.unwrap();
}

/// The bytes of the bodies `database`'s device captured to upload, read from
/// `coven_library_bytes`.
pub async fn captured_bytes(database: &coven_database::StoreDatabase) -> i64 {
    database
        .read(|sql| {
            Ok::<_, coven_database::DbError>(sql.query_row(
                "SELECT bytes FROM coven_library_bytes WHERE part='captures'",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}
