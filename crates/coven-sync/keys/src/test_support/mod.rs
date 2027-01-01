//! The keys part's test support: its pass, and a group of devices that make a
//! store, admit members and make circles through `Keys` and the parts below
//! it, with no invite, retention or sync loop.

use crate::Keys;
use crate::RestoreCodes;
use coven_crypto::{
    custody::{Keychain, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::StoreDatabase;
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::{CircleId, MemberId};
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_files::Files;
use coven_sync_history::Session;
use coven_sync_operations::Operations;
use coven_sync_sequence::test_support::{Dependencies, MadeStores, SequenceDevice, SequenceGroup};
use coven_sync_sequence::Sequence;
use std::sync::Arc;

impl Keys {
    /// The pass's steps through the keys part and the parts below it. The
    /// owed copies, the operations part's, run after the member keys because
    /// they seal to the keys that step replaces.
    pub async fn pass_steps(&self, session: &mut Session) -> Result<(), SyncError> {
        let (mut ring, member) = self.operations.begin_pass(session).await?;
        if !self.history.registered(session) {
            return Ok(());
        }
        self.resume_access(session, &mut ring, &member).await?;
        let member = self.member_key_steps(session, &mut ring).await?;
        self.operations.send_owed_copies(session, &mut ring, &member).await
    }

    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        self.pass_steps(&mut session).await?;
        Ok(history.end_pass(&session))
    }
}

/// A group of installations of one store that run `Keys` and the parts below
/// it. One member, Ana, creates the store and admits the others.
pub struct KeysGroup {
    sequence: SequenceGroup,
}

impl Default for KeysGroup {
    fn default() -> Self {
        Self::new()
    }
}

impl std::ops::Deref for KeysGroup {
    type Target = SequenceGroup;

    fn deref(&self) -> &SequenceGroup {
        &self.sequence
    }
}

impl std::ops::DerefMut for KeysGroup {
    fn deref_mut(&mut self) -> &mut SequenceGroup {
        &mut self.sequence
    }
}

/// The keys facet over `sequence` and `operations`, which `dependencies`
/// opened.
pub fn keys(dependencies: &Dependencies, sequence: Sequence, operations: Operations) -> Keys {
    Keys::new(
        dependencies.history.clone(),
        sequence,
        operations,
        dependencies.database.clone(),
        dependencies.storage.clone(),
        dependencies.member.clone(),
        dependencies.state.clone(),
        dependencies.ids.clone(),
        dependencies.waits.clone(),
    )
}

/// One installation of a [`KeysGroup`].
pub struct KeysDevice {
    pub dependencies: Dependencies,
    pub _temp: tempfile::TempDir,
    pub keys: Keys,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
}

impl std::ops::Deref for KeysDevice {
    type Target = Dependencies;

    fn deref(&self) -> &Dependencies {
        &self.dependencies
    }
}

impl KeysDevice {
    fn over(device: SequenceDevice) -> Self {
        let SequenceDevice { dependencies, _temp, sequence, storage, identity, work } = device;
        let operations =
            coven_sync_operations::test_support::operations(&dependencies, sequence.clone());
        let keys = keys(&dependencies, sequence, operations);
        Self { _temp, dependencies, keys, storage, identity, work }
    }

    fn into_sequence(self) -> SequenceDevice {
        SequenceDevice {
            dependencies: self.dependencies,
            _temp: self._temp,
            sequence: self.keys.sequence,
            storage: self.storage,
            identity: self.identity,
            work: self.work,
        }
    }

    /// This installation's database.
    pub fn database(&self) -> &StoreDatabase {
        &self.database
    }

    /// This installation's files.
    pub fn files(&self) -> &Files {
        &self.files
    }

    /// `SequenceSync::pass` through the keys part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        self.keys.pass().await
    }

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(&self, name: &str) -> Result<CircleId, SyncError> {
        let (circle, operation) = self.keys.operations.journal_circle(&self.ids, name).await?;
        self.pass().await?;
        self.keys.operations.settled_change(operation).await?;
        Ok(circle)
    }

    /// Publish a prepared public pair for another active member, journaled
    /// by the app's write step, then run a pass that settles it, returning
    /// its rejection as the error.
    pub async fn replace_member_keys_for(
        &self,
        member: MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        let journaled =
            self.keys.operations.journal_member_keys_replacement_for(member, keys).await?;
        let Some(operation) = journaled else {
            return Ok(());
        };
        self.pass().await?;
        self.keys.operations.settled_change(operation).await
    }

    /// The person's restore codes, over this installation's custody and
    /// `keychain`, and the person's entries they keep.
    pub fn restore_codes(&self, keychain: Arc<Keychain>) -> (RestoreCodes, Arc<PersonEntries>) {
        restore_codes(self, &self.storage, keychain)
    }
}

impl KeysGroup {
    pub fn new() -> Self {
        Self { sequence: SequenceGroup::new() }
    }

    /// A group on a provider that shares the store with accounts.
    pub fn shared() -> Self {
        Self { sequence: SequenceGroup::shared() }
    }

    /// A new installation of a new member whose custody holds the store's
    /// keys.
    pub async fn device(&self, seed: u8) -> KeysDevice {
        KeysDevice::over(self.sequence.device(seed).await)
    }

    /// A new installation of `identity` whose store custody holds no key yet,
    /// reaching storage through `storage` (§13).
    pub async fn newcomer(&self, identity: MemberIdentity, storage: MemoryStorage) -> KeysDevice {
        KeysDevice::over(self.sequence.newcomer(identity, storage).await)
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
    ) -> KeysDevice {
        KeysDevice::over(self.sequence.attach(temp, identity, ring, storage, database).await)
    }

    /// Close `device` and open its installation again.
    pub async fn reopen(&self, device: KeysDevice) -> KeysDevice {
        KeysDevice::over(self.sequence.reopen(device.into_sequence()).await)
    }

    /// Ana's installation in this new group, after she made the store
    /// ([`Self::create`]): a copy of the one this test process made.
    pub async fn created(&self) -> KeysDevice {
        static CREATED: MadeStores = MadeStores::new();
        let ([ana], ()) = CREATED
            .copy_into(self, |storage| async move {
                let group = Self { sequence: SequenceGroup::on(storage) };
                let ana = group.device(1).await;
                group.create(&ana).await;
                group.made([&ana], ()).await
            })
            .await;
        KeysDevice::over(self.sequence.open_copy(ana).await)
    }

    /// Ana's and Ben's installations in this new group, after she made the
    /// store and admitted him ([`Self::admit`]): copies of the ones this test
    /// process made.
    pub async fn admitted(&self) -> (KeysDevice, KeysDevice) {
        static ADMITTED: MadeStores = MadeStores::new();
        let ([ana, ben], ()) = ADMITTED
            .copy_into(self, |storage| async move {
                let group = Self { sequence: SequenceGroup::on(storage) };
                let (ana, ben) = (group.device(1).await, group.device(2).await);
                group.create(&ana).await;
                group.admit(&ana, &ben).await;
                group.made([&ana, &ben], ()).await
            })
            .await;
        (
            KeysDevice::over(self.sequence.open_copy(ana).await),
            KeysDevice::over(self.sequence.open_copy(ben).await),
        )
    }

    /// Ana makes the store: she decides slot 1, claims the storage's
    /// location, sends it, and records her access to the storage.
    pub async fn create(&self, ana: &KeysDevice) {
        coven_sync_operations::test_support::create_store(
            self,
            &ana.keys.sequence,
            &ana.keys.operations,
            self.access("ana"),
        )
        .await
        .unwrap();
    }

    /// Ana admits `ben` as an admin, with access of the store's kind.
    pub async fn admit(&self, ana: &KeysDevice, ben: &KeysDevice) {
        coven_sync_operations::test_support::admit_as_admin(
            self,
            &ana.keys.operations,
            ben,
            &ben.identity,
        )
        .await;
        ben.pass().await.unwrap();
        ana.pass().await.unwrap();
    }
}

/// The admission of `device`'s member with `role` and `access`, registering
/// the device as `name`, and the member's own circle key copy (§13.2).
pub fn admission(
    device: &KeysDevice,
    role: MemberRole,
    access: coven_format::MemberAccess,
    name: &str,
) -> (StoreChange, coven_format::sealed_key::CopyBox) {
    coven_sync_sequence::test_support::admission(device, &device.identity, role, access, name)
}

/// The person's restore codes, over `opened`'s custody and `keychain`, and
/// the person's entries they keep. `storage` is the provider the installation
/// reaches.
pub fn restore_codes(
    opened: &coven_sync_sequence::test_support::Dependencies,
    storage: &coven_storage::test_utils::MemoryStorage,
    keychain: Arc<coven_crypto::custody::Keychain>,
) -> (crate::RestoreCodes, Arc<coven_crypto::custody::PersonEntries>) {
    let store = Arc::new(coven_crypto::custody::StoreKeychain::new(
        keychain.clone(),
        opened.history.store(),
    ));
    let person =
        Arc::new(coven_crypto::custody::PersonEntries::new(keychain, opened.history.store()));
    coven_storage::record_config(&opened.directory, &coven_storage::Storage::config(storage))
        .unwrap();
    (
        crate::RestoreCodes::new(
            opened.directory.clone(),
            opened.database.clone(),
            opened.member.clone(),
            Arc::new(crate::DeviceCredentials::new(
                store,
                person.clone(),
                opened.directory.clone(),
                None,
            )),
            Arc::new(crate::StoreIntroduction::new(
                opened.directory.clone(),
                opened.database.clone(),
                opened.device,
                opened.member.clone(),
                person.clone(),
                opened.state.clone(),
            )),
            coven_kept_objects::KeptObjects::new(
                opened.database.kept_storage().unwrap(),
                coven_foundation::files::FileBudget::for_test(),
            ),
            coven_storage::ComputerReach::of_reader(opened.database.bugs().clone()),
        ),
        person,
    )
}
