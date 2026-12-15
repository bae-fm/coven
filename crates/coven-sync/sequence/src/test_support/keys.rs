//! The keys part's test support: its pass, and a group of devices that make a
//! store, admit members and make circles through `Keys` and the parts below
//! it, with no invite, retention or sync loop.

use super::sequence::{SequenceDevice, SequenceGroup};
use crate::sequence_sync::admin_journal::{journal_change, registered};
use crate::sequence_sync::sequence_operations::SequenceOperation;
use crate::sequence_sync::Keys;
use crate::sequence_sync::Operations;
use crate::sequence_sync::PassReach;
use crate::{DeviceCredentials, RestoreCodes};
use coven_crypto::{
    custody::{Keychain, PersonEntries, StoreKeychain},
    MemberIdentity, StoreKeyring,
};
use coven_database::{OperationId, StoreDatabase};
use coven_format::admin::{MemberRole, StoreChange};
use coven_foundation::id_source::{CircleId, KeyId, MemberId, UuidIds};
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

    /// Make a circle as the app's write step does, and run the pass that
    /// lands it, returning its rejection as the error.
    pub async fn create_circle(&self, name: &str) -> Result<CircleId, SyncError> {
        let history = &self.keys.history;
        let circle = CircleId(history.ids.new_id());
        let key = KeyId(history.ids.new_id());
        let (device, held, state) =
            (history.device, history.member.read()?.unwrap(), history.state.clone());
        let name = name.to_owned();
        let operation = history
            .database
            .write_as(move |sql| {
                let operation = sql.journal_step(|journal| {
                    registered(&journal.store_state()?, device, &held)?;
                    SequenceOperation::circle(circle, name, key).start(journal, "key")
                })?;
                sql.after_commit(move || state.request_pass());
                Ok::<_, SyncError>(operation)
            })
            .await?;
        self.pass().await?;
        self.settled::<FreshChangeOutcome>(operation).await?.settled()?;
        Ok(circle)
    }

    /// Publish a prepared public pair for another active member, journaled as
    /// the app's write step does, then run a pass that settles it, returning
    /// its rejection as the error.
    pub async fn replace_member_keys_for(
        &self,
        member: MemberId,
        keys: coven_crypto::MemberPublicKeys,
    ) -> Result<(), SyncError> {
        let history = &self.keys.history;
        let (device, held, state) =
            (history.device, history.member.read()?.unwrap(), history.state.clone());
        let journaled = history
            .database
            .write_as(move |sql| {
                journal_change(&sql, device, &held, state, |applied, author| {
                    if member == author {
                        return Err(SyncError::Rejected(
                            coven_sync_base::OperationRejection::NotAllowed,
                        ));
                    }
                    let expected = applied
                        .active_member(&member)
                        .ok_or(SyncError::Rejected(
                            coven_sync_base::OperationRejection::TargetGone(
                                coven_sync_base::EntryTarget::Member(member),
                            ),
                        ))?
                        .keys;
                    Ok(StoreChange::ReplaceMemberKeys { member, expected, keys })
                })
            })
            .await?;
        let Some(operation) = journaled else {
            return Ok(());
        };
        self.pass().await?;
        self.settled::<FreshChangeOutcome>(operation).await?.settled()
    }

    async fn settled<O: coven_database::types::FromSql + Send + 'static>(
        &self,
        operation: OperationId,
    ) -> Result<O, SyncError> {
        Ok(self
            .keys
            .history
            .database
            .read(move |sql| {
                Ok::<_, coven_database::DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations WHERE operation=?1",
                    [operation.0],
                    |row| row.get::<_, O>(0),
                )?)
            })
            .await?)
    }

    /// The person's restore codes, over this installation's custody and
    /// `keychain`, and the person's entries they keep.
    pub fn restore_codes(&self, keychain: Arc<Keychain>) -> (RestoreCodes, Arc<PersonEntries>) {
        let history = &self.keys.history;
        let store = Arc::new(StoreKeychain::new(keychain.clone(), history.store()));
        let person = Arc::new(PersonEntries::new(keychain, history.store()));
        coven_storage::record_config(
            &history.directory,
            &coven_storage::Storage::config(&self.storage),
        )
        .unwrap();
        (
            RestoreCodes::new(
                history.directory.clone(),
                history.database.clone(),
                history.member.clone(),
                Arc::new(DeviceCredentials::new(
                    store,
                    person.clone(),
                    history.directory.clone(),
                    None,
                )),
            ),
            person,
        )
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
        if ana.database().applied_slot().await.unwrap() == 0 {
            ana.keys
                .sequence
                .decide_creation("sequence tests", "Ana", vec![], &self.ring)
                .await
                .unwrap();
        }
        self.storage.claim_location(self.store).await.unwrap();
        ana.keys.operations.publish_creation().await.unwrap();
        ana.keys
            .operations
            .administer(StoreChange::SetUpStorage { access: self.access("ana") })
            .await
            .unwrap();
    }

    /// Ana admits `ben` as an admin, with access of the store's kind: on S3
    /// the key "ben", elsewhere an account named for his member id, so each
    /// admitted member's account is their own.
    pub async fn admit(&self, ana: &KeysDevice, ben: &KeysDevice) {
        let name = match coven_storage::Storage::config(&self.storage).provider() {
            coven_storage::CloudProvider::S3 => "ben".to_owned(),
            _ => ben.identity.member().to_string(),
        };
        let admission = admission(ben, MemberRole::Admin, self.access(&name), "Ben");
        ana.keys.operations.administer_admission(admission).await.unwrap();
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
    coven_sync_base::admitting(
        device.keys.history.store(),
        device.identity.member(),
        device.identity.keys().public_keys(),
        role,
        access,
        device.keys.history.device,
        name,
        &UuidIds,
    )
    .unwrap()
}
