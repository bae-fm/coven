//! The keys part's test support: its pass, and a group of devices that make a
//! store, admit members and make circles through `Keys` and the parts below
//! it, with no invite, retention or sync loop.

use super::sequence::{SequenceDevice, SequenceGroup};
use crate::sequence_sync::Keys;
use crate::sequence_sync::Operations;
use crate::sequence_sync::PassReach;
use crate::RestoreCodes;
use coven_crypto::{
    custody::{Keychain, PersonEntries},
    MemberIdentity, StoreKeyring,
};
use coven_database::{OperationId, StoreDatabase};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::{CircleId, MemberId};
use coven_storage::test_utils::MemoryStorage;
use coven_sync_base::{
    operation_outcome::SettledByPass, FreshChangeOutcome, SequenceStatus, SyncError,
};
use coven_sync_files::Files;
use std::sync::Arc;

impl Keys {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Keys(self).pass().await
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

    /// The app's write steps over this installation's own fields.
    fn steps(&self) -> crate::OperationSteps {
        super::invites::operation_steps(&self.keys.history)
    }

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(&self, name: &str) -> Result<CircleId, SyncError> {
        let steps = self.steps();
        let name = name.to_owned();
        let (circle, operation) =
            self.keys.history.database.write_as(move |sql| steps.create_circle(&sql, name)).await?;
        self.pass().await?;
        let outcome: FreshChangeOutcome = self.settled(operation).await?;
        outcome.settled()?;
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
        let steps = self.steps();
        let journaled = self
            .keys
            .history
            .database
            .write_as(move |sql| steps.replace_member_keys_for(&sql, member, keys))
            .await?;
        let Some(operation) = journaled else {
            return Ok(());
        };
        self.pass().await?;
        let outcome: FreshChangeOutcome = self.settled(operation).await?;
        outcome.settled()
    }

    async fn settled<O: coven_database::types::FromSql + Send + 'static>(
        &self,
        operation: OperationId,
    ) -> Result<O, SyncError> {
        super::sequence::operation_outcome(&self.keys.history.database, operation).await
    }

    /// The person's restore codes, over this installation's custody and
    /// `keychain`, and the person's entries they keep.
    pub fn restore_codes(&self, keychain: Arc<Keychain>) -> (RestoreCodes, Arc<PersonEntries>) {
        super::sequence::restore_codes(&self.keys.history, &self.storage, keychain)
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
        self.create_store(&ana.keys.sequence, &ana.keys.operations, self.access("ana"))
            .await
            .unwrap();
    }

    /// Ana admits `ben` as an admin, with access of the store's kind.
    pub async fn admit(&self, ana: &KeysDevice, ben: &KeysDevice) {
        self.admit_as_admin(&ana.keys.operations, &ben.keys.history, &ben.identity).await;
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
    super::sequence::admission(&device.keys.history, &device.identity, role, access, name)
}
