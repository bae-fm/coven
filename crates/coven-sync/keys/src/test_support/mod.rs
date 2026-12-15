//! The keys part's test support: its pass, and a group of devices that make a
//! store, admit members and make circles through `Keys` and the parts below
//! it, with no invite, retention or sync loop.

use crate::Keys;
use crate::RestoreCodes;
use coven_crypto::{
    custody::{Keychain, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::{OperationId, StoreDatabase};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::{CircleId, MemberId};
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::{SequenceStatus, SyncError};
use coven_sync_files::Files;
use coven_sync_operations::Operations;
use coven_sync_sequence::test_support::{SequenceDevice, SequenceGroup};
use std::sync::Arc;

impl Keys {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = &self.history;
        let mut session = history.lock().await;
        let (member, queued) = history.begin_pass().await?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        history.check_admitted(&session, &member).await?;
        self.sequence.settle_open(&mut session, &mut ring, &member).await?;
        history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let Some(queued) = &queued {
            let sent =
                self.sequence.send_writes(&mut session, &mut ring, &member, queued.through()).await;
            history.settle_send(&session, &member, queued, sent).await?;
        }
        self.operations.resume_administration(&mut session, &mut ring, &member).await?;
        if history.registered(&session) {
            self.resume_access(&mut session, &mut ring, &member).await?;
            self.resume_member_keys(&mut session, &mut ring).await?;
            let member = history.pass_member()?;
            self.rotate_exposed(&mut session, &mut ring, &member).await?;
            self.operations.send_owed_copies(&mut session, &mut ring, &member).await?;
        }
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

/// One installation of a [`KeysGroup`].
pub struct KeysDevice {
    pub _temp: tempfile::TempDir,
    pub keys: Keys,
    pub storage: MemoryStorage,
    pub identity: MemberIdentity,
    pub work: coven_database::test_utils::WorkCounter,
}

impl KeysDevice {
    fn over(device: SequenceDevice) -> Self {
        let SequenceDevice { _temp, sequence, storage, identity, work } = device;
        let operations = Operations::new(sequence.history.clone(), sequence.clone());
        let keys = Keys::new(sequence.history.clone(), sequence, operations);
        Self { _temp, keys, storage, identity, work }
    }

    fn into_sequence(self) -> SequenceDevice {
        SequenceDevice {
            _temp: self._temp,
            sequence: self.keys.sequence,
            storage: self.storage,
            identity: self.identity,
            work: self.work,
        }
    }

    /// This installation's database.
    pub fn database(&self) -> &StoreDatabase {
        &self.keys.history.database
    }

    /// This installation's files.
    pub fn files(&self) -> &Files {
        &self.keys.history.files
    }

    /// `SequenceSync::pass` through the keys part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        self.keys.pass().await
    }

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(&self, name: &str) -> Result<CircleId, SyncError> {
        let (circle, operation) = self.keys.operations.journal_circle(name).await?;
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
        restore_codes(&self.keys.history, &self.storage, keychain)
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
            &ben.keys.history,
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
    coven_sync_sequence::test_support::admission(
        &device.keys.history,
        &device.identity,
        role,
        access,
        name,
    )
}

/// The person's restore codes, over `history`'s custody and `keychain`, and
/// the person's entries they keep. `storage` is the provider the installation
/// reaches.
pub fn restore_codes(
    history: &coven_sync_history::SequenceHistory,
    storage: &coven_storage::test_utils::MemoryStorage,
    keychain: Arc<coven_crypto::custody::Keychain>,
) -> (crate::RestoreCodes, Arc<coven_crypto::custody::PersonEntries>) {
    let store =
        Arc::new(coven_crypto::custody::StoreKeychain::new(keychain.clone(), history.store()));
    let person = Arc::new(coven_crypto::custody::PersonEntries::new(keychain, history.store()));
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
