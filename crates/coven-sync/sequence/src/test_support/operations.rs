//! The operations part's test support: its pass, and a group of devices that
//! create a store, administer changes and admit members through `Operations`
//! and the parts below it alone, with no rotation, access, invite or retention
//! step of any part above.

use super::group::open_database;
use super::sequence::{GroupState, SequenceDevice, SequenceGroup};
use crate::sequence_sync::sequence_operations::SequenceOperation;
use crate::sequence_sync::Operations;
use crate::sequence_sync::PassReach;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::OperationId;
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::files::StoreDirectories;
use coven_foundation::id_source::{CircleId, KeyId, UuidIds};
use coven_storage::test_utils::MemoryStorage;
use coven_storage::Storage;
use coven_sync_base::operation_outcome::SettledByPass;
use coven_sync_base::{SequenceStatus, SyncError};
use std::sync::atomic::{AtomicU32, Ordering};

impl Operations {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Operations(self).pass().await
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

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self::on(MemoryStorage::builder().provider(coven_storage::CloudProvider::Dropbox))
    }

    fn on(storage: coven_storage::test_utils::MemoryStorageBuilder) -> Self {
        Self { base: SequenceGroup { shared: GroupState::new(storage) }, version: 1.into() }
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> OperationsDevice {
        let (temp, _) = self.directory();
        let identity = self.member(seed);
        self.open(temp, identity).await
    }

    /// Ana's laptop: a second device of `ana`'s member, open and registered.
    pub async fn laptop(&self, ana: &OperationsDevice) -> OperationsDevice {
        let (temp, _) = self.directory();
        let laptop = self.open(temp, ana.identity.clone()).await;
        laptop
            .operations
            .administer(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
            .await
            .unwrap();
        laptop
    }

    /// Close `device` and open it again beside a copy of its installation,
    /// device id included, as restoring a backup with intact custody does.
    pub async fn copy(&self, device: OperationsDevice) -> (OperationsDevice, OperationsDevice) {
        device.database().close().await.unwrap();
        let temp = tempfile::tempdir().unwrap();
        coven_foundation::files::copy_tree(device.inner._temp.path(), temp.path());
        let identity = device.identity.clone();
        let original = self.open(device.inner._temp, identity.clone()).await;
        (original, self.open(temp, identity).await)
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
        let directory =
            StoreDirectories::new(temp.path().into(), self.bugs.clone()).store_dir(&self.store);
        let database =
            open_database(directory, self.version.load(Ordering::SeqCst), false, false, false)
                .await;
        let inner = self
            .base
            .attach_with_clock(temp, identity, ring, storage, database, self.clock.clone())
            .await;
        let operations = Operations::new(inner.sequence.history.clone(), inner.sequence.clone());
        OperationsDevice { inner, operations }
    }

    /// How `name` reaches this group's storage: an account where the provider
    /// shares stores with accounts, an S3 key on S3.
    pub fn access(&self, name: &str) -> coven_format::MemberAccess {
        match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => coven_sync_base::test_support::access(name),
            _ => coven_format::MemberAccess::ProviderAccount(format!("{name}@example.org")),
        }
    }

    /// Ana makes the store: she decides slot 1, claims the storage's location,
    /// sends it and sets up storage with her access.
    pub async fn create(&self, ana: &OperationsDevice) {
        self.create_result(ana).await.unwrap();
    }

    /// `create`, with the failure it meets.
    pub async fn create_result(&self, ana: &OperationsDevice) -> Result<(), SyncError> {
        if ana.database().applied_slot().await? == 0 {
            ana.sequence.decide_creation("sequence tests", "Ana", vec![], &self.ring).await?;
        }
        self.storage.claim_location(self.store).await?;
        ana.operations.publish_creation().await?;
        ana.operations.administer(StoreChange::SetUpStorage { access: self.access("ana") }).await
    }

    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own.
    pub async fn admit(&self, ana: &OperationsDevice, ben: &OperationsDevice) {
        let name = match self.storage.config().provider() {
            coven_storage::CloudProvider::S3 => "ben".to_owned(),
            _ => ben.identity.member().to_string(),
        };
        let admission = admission(ben, MemberRole::Admin, self.access(&name), "Ben");
        ana.operations.administer_admission(admission).await.unwrap();
        ben.operations.pass().await.unwrap();
        ana.operations.pass().await.unwrap();
    }
}

/// The private circle `device`'s member's creation or admission made, from the
/// join facts its applied state holds.
pub async fn private_circle(device: &OperationsDevice) -> CircleId {
    let state = device.database().store_state().await.unwrap();
    state.members[&device.identity.member()].joined.circle
}

/// The admission of `device`'s member with `role` and `access`, registering the
/// device as `name`, and the member's own circle key copy (§13.2).
pub fn admission(
    device: &OperationsDevice,
    role: MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_base::admitting(
        device.operations.history.store(),
        device.identity.member(),
        device.identity.keys().public_keys(),
        role,
        access,
        device.operations.history.device,
        name,
        &UuidIds,
    )
    .unwrap()
}

impl Operations {
    /// Journal an admin change in a write of the device's own, as the app's
    /// write step does, and ask for a pass.
    pub async fn journal(&self, change: StoreChange) -> OperationId {
        let history = &self.history;
        let (device, state) = (history.device, history.state.clone());
        let held = history.member.read().unwrap().unwrap();
        history
            .database
            .write_as(move |sql| {
                crate::sequence_sync::admin_journal::journal_change(
                    &sql,
                    device,
                    &held,
                    state,
                    |_, _| Ok(change),
                )
            })
            .await
            .unwrap()
            .expect("the change journals")
    }

    /// The operation's outcome, as `coven_operations` lists it.
    pub async fn outcome(&self, operation: OperationId) -> Option<coven_sync_base::ChangeOutcome> {
        self.history
            .database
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

    /// Make a circle as the app's write step does, and run the pass that lands
    /// it, returning its rejection as the error.
    pub async fn create_circle(&self, name: &str) -> Result<CircleId, SyncError> {
        let history = &self.history;
        let circle = CircleId(history.ids.new_id());
        let key = KeyId(history.ids.new_id());
        let (device, state) = (history.device, history.state.clone());
        let held =
            history.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        let name = name.to_owned();
        let operation = history
            .database
            .write_as(move |sql| {
                let operation = sql.journal_step(|journal| {
                    crate::sequence_sync::registered(&journal.store_state()?, device, &held)?;
                    SequenceOperation::circle(circle, name, key).start(journal, "key")
                })?;
                sql.after_commit(move || state.request_pass());
                Ok::<_, SyncError>(operation)
            })
            .await?;
        self.pass().await?;
        let outcome: coven_sync_base::FreshChangeOutcome = history
            .database
            .read(move |sql| {
                Ok::<_, coven_database::DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations WHERE operation=?1",
                    [operation.0],
                    |row| row.get(0),
                )?)
            })
            .await?;
        outcome.settled()?;
        Ok(circle)
    }

    /// Replace another active member's public pair with `keys`, expecting the
    /// pair the applied state binds to them now (§10.1, §12.3).
    pub async fn replace_member_keys_for(
        &self,
        member: coven_foundation::id_source::MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        let expected = self
            .history
            .database
            .store_state()
            .await?
            .active_member(&member)
            .map(|member| member.keys);
        let expected = expected.ok_or(SyncError::Rejected(
            coven_sync_base::OperationRejection::TargetGone(coven_sync_base::EntryTarget::Member(
                member,
            )),
        ))?;
        self.administer(StoreChange::ReplaceMemberKeys { member, expected, keys }).await
    }
}
