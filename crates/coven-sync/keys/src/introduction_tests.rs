use super::*;
use crate::test_support::{KeysDevice, KeysGroup};
use coven_crypto::{custody::Keychain, AccessKeys, ComputerKeys, MemberKeys, SecretBytes};
use coven_database::{DeviceStop, Removal, ToldStop};
use coven_storage::ComputerStopKind;
use coven_sync_base::SequenceStatus;
use std::num::NonZeroU64;

/// A device of a store that the computer with `computer` keeps, the
/// introduction of its connections, and the person's entries with a saved
/// restore code.
struct Installation {
    device: KeysDevice,
    computer: ComputerKeys,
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
        let person = Arc::new(PersonEntries::new(
            Keychain::in_memory("introduction").unwrap(),
            device.directory.id(),
        ));
        person.set_restore_code(&SecretBytes::new(b"saved".to_vec())).unwrap();
        let introduction = StoreIntroduction::new(
            device.directory.clone(),
            device.database.clone(),
            device.device,
            device.member.clone(),
            person.clone(),
            device.state.clone(),
        );
        Self { device, computer, person, introduction }
    }

    /// The computer answers `kind`, decided by slot 7.
    async fn stopped(&self, kind: ComputerStopKind) {
        let slot = NonZeroU64::new(7).unwrap();
        self.introduction.stopped(ComputerStop { kind, slot }).await.unwrap();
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
    let shown = installation.introduction.statements(&access).await.unwrap();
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
    installation.stopped(ComputerStopKind::DeviceRemoved).await;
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
    installation.stopped(ComputerStopKind::MemberRemoved).await;
    let told = installation.recorded().await.unwrap();
    assert_eq!(told.stop, DeviceStop::Removed(Removal::Member));
    assert!(installation.person.restore_code().unwrap().is_none());
}

/// The name and the addresses that the computer tells replace the recorded
/// ones, and its key stays.
#[tokio::test]
async fn what_the_computer_tells_of_itself_is_recorded() {
    let installation = Installation::new().await;
    let address: ComputerAddress = "ana-mac.local:4711".parse().unwrap();
    installation.introduction.told("Ana's Mac", std::slice::from_ref(&address)).await.unwrap();
    assert_eq!(
        coven_storage::recorded_config(&installation.device.directory).unwrap(),
        Some(StorageConfig::OwnComputer {
            key: installation.computer.public(),
            name: Some("Ana's Mac".into()),
            addresses: vec![address],
        })
    );
}
