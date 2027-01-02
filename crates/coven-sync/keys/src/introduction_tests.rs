use super::*;
use crate::test_support::{KeysDevice, KeysGroup};
use coven_crypto::{custody::Keychain, AccessKeys, ComputerKeys, MemberKeys, SecretBytes};
use coven_database::{DeviceStop, Removal, ToldStop};
use coven_storage::{KeeperStopKind, RestoreStorage};
use coven_sync_base::SequenceStatus;
use std::num::NonZeroU64;

/// A device of a store that the computer with `computer` keeps, the
/// introduction of its connections, and the person's entries with a saved
/// restore code.
struct Installation {
    device: KeysDevice,
    computer: ComputerKeys,
    keychain: Arc<Keychain>,
    person: Arc<PersonEntries>,
    introduction: StoreIntroduction,
}

impl Installation {
    async fn new() -> Self {
        let group = KeysGroup::new();
        let device = group.device(1).await;
        let computer = ComputerKeys::generate().unwrap();
        coven_storage::record_config(&device.directory, &StorageConfig::kept_by(computer.public()))
            .unwrap();
        let keychain = Keychain::in_memory("introduction").unwrap();
        let person = Arc::new(PersonEntries::new(keychain.clone(), device.directory.id()));
        person.set_restore_code(&SecretBytes::new(b"saved".to_vec())).unwrap();
        let introduction = StoreIntroduction::new(
            device.directory.clone(),
            device.database.clone(),
            device.device,
            device.member.clone(),
            person.clone(),
            device.state.clone(),
        );
        Self { device, computer, keychain, person, introduction }
    }

    /// The store's location with `addresses`.
    fn location(&self, addresses: Option<AddressList>) -> StorageConfig {
        StorageConfig::OwnComputer { key: self.computer.public(), addresses }
    }

    /// Save a restore code for the store at `location`.
    fn save_code(&self, location: StorageConfig) {
        let identity = self.device.member.read().unwrap().unwrap();
        let code = crate::location_code(self.device.directory.id(), &identity, location).unwrap();
        let name = coven_sync_history::SavedName {
            name: "Household".into(),
            named_at: coven_merge::slot(1),
        };
        coven_sync_history::save(&self.person, &code, &name).unwrap();
    }

    /// The location in the saved restore code.
    fn saved(&self) -> StorageConfig {
        let bytes = self.person.restore_code().unwrap().unwrap();
        coven_sync_history::read_saved_code(self.device.directory.id(), bytes.as_bytes()).unwrap().1
    }

    fn recorded_location(&self) -> StorageConfig {
        coven_storage::recorded_config(&self.device.directory).unwrap().unwrap()
    }

    /// The computer answers `kind`, decided by slot 7.
    async fn stopped(&self, kind: KeeperStopKind) {
        let slot = NonZeroU64::new(7).unwrap();
        self.introduction.stopped(KeeperStop { kind, slot }).await.unwrap();
    }

    async fn recorded(&self) -> Option<ToldStop> {
        self.device.database.told_stop().await.unwrap()
    }
}

/// A device whose member's replacement pair has no known end shows a
/// statement of the current pair and then one of the replacement, each for
/// the access pair of its connection.
#[tokio::test]
async fn a_device_shows_both_pairs_of_an_open_replacement() {
    let installation = Installation::new().await;
    let identity = installation.device.member.read().unwrap().unwrap();
    let next = MemberKeys::generate().unwrap();
    installation.device.member.persist(&identity.with_candidate(next.clone())).unwrap();
    let access = AccessKeys::generate().unwrap().public();
    let computer = installation.computer.public();
    let keeper = coven_crypto::Keeper::Computer(&computer);
    let shown = installation.introduction.statements(keeper, &access).await.unwrap();
    let pairs: Vec<_> = shown.iter().map(|statement| statement.signing).collect();
    assert_eq!(pairs, [identity.keys().public_keys().signing, next.public_keys().signing]);
    let store = installation.device.directory.id();
    for statement in shown {
        assert_eq!(statement.device, installation.device.device);
        statement.verify(store, &installation.computer.public(), &access).unwrap();
        let other = AccessKeys::generate().unwrap().public();
        statement.verify(store, &installation.computer.public(), &other).unwrap_err();
    }
}

/// The computer answers that the device was removed. The device records the
/// stop with its slot and stops, and the person's saved restore code stays
/// for their other devices.
#[tokio::test]
async fn a_removed_device_records_what_it_was_told() {
    let installation = Installation::new().await;
    installation.stopped(KeeperStopKind::DeviceRemoved).await;
    let told = installation.recorded().await.unwrap();
    assert_eq!(told.stop, DeviceStop::Removed(Removal::Device));
    assert_eq!(told.slot.get(), 7);
    assert!(matches!(installation.device.state.status(), SequenceStatus::Stopped(_)));
    assert!(installation.person.restore_code().unwrap().is_some());
}

/// The computer answers that the member was removed: the person has left the
/// store, and their saved restore code goes.
#[tokio::test]
async fn a_removed_member_leaves_no_restore_code() {
    let installation = Installation::new().await;
    installation.stopped(KeeperStopKind::MemberRemoved).await;
    let told = installation.recorded().await.unwrap();
    assert_eq!(told.stop, DeviceStop::Removed(Removal::Member));
    assert!(installation.person.restore_code().unwrap().is_none());
}

fn list(number: u64) -> AddressList {
    AddressList::for_test(number, Some("mac.example.com:4710"), &[&format!("10.0.0.{number}:4710")])
}

/// Two connections deliver lists 2 and 1, in this order. The device's record
/// and the person's saved restore code have list 2.
#[tokio::test]
async fn the_latest_list_that_the_computer_tells_is_recorded_and_saved() {
    let installation = Installation::new().await;
    installation.save_code(installation.location(None));
    for number in [2, 1] {
        installation.introduction.told(&list(number)).await.unwrap();
        let latest = installation.location(Some(list(2)));
        assert_eq!(installation.recorded_location(), latest);
        assert_eq!(installation.saved(), latest);
    }
}

/// The keychain refuses the rewrite of the saved code. The connection and the
/// device's own record go on, and the next connection, which tells the list
/// that the device has, rewrites the code.
#[tokio::test]
async fn a_rewrite_of_the_saved_code_that_fails_is_tried_at_the_next_connection() {
    let installation = Installation::new().await;
    let before = installation.location(Some(list(1)));
    installation.save_code(before.clone());
    installation.keychain.fail_next_operation();
    installation.introduction.told(&list(2)).await.unwrap();
    let latest = installation.location(Some(list(2)));
    assert_eq!(installation.recorded_location(), latest);
    assert_eq!(installation.saved(), before);
    installation.introduction.told(&list(2)).await.unwrap();
    assert_eq!(installation.saved(), latest);
}

/// Another device of the person replaced the member's keys and saved the code
/// with them. This device hears a later list: the code keeps those keys.
#[tokio::test]
async fn the_saved_code_keeps_the_keys_that_another_device_saved() {
    let installation = Installation::new().await;
    let replaced = coven_format::codes::RestoreCode {
        store: installation.device.directory.id(),
        member: installation.device.member.read().unwrap().unwrap().member(),
        member_keys: MemberKeys::generate().unwrap(),
        storage: RestoreStorage::location_only(installation.location(Some(list(1))))
            .encode()
            .unwrap(),
    };
    let name =
        coven_sync_history::SavedName { name: "Household".into(), named_at: coven_merge::slot(1) };
    coven_sync_history::save(&installation.person, &replaced, &name).unwrap();
    installation.introduction.told(&list(2)).await.unwrap();
    let bytes = installation.person.restore_code().unwrap().unwrap();
    let (saved, location) =
        coven_sync_history::read_saved_code(installation.device.directory.id(), bytes.as_bytes())
            .unwrap();
    assert_eq!(location, installation.location(Some(list(2))));
    assert_eq!(
        saved.code.member_keys.public_keys().signing,
        replaced.member_keys.public_keys().signing
    );
}
