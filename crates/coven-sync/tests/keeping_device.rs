//! Which device keeps the store, as each device's app reads it (§10.1).
#![cfg(feature = "test-utils")]
use coven_database::{DbError, Removal};
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::MemberAccess;
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::*;
use coven_sync::test_support::operations::create_store;
use coven_sync::test_support::sequence::MadeStores;
use coven_sync::SyncError;

/// The devices that `coven_devices` says keep the store, which `members()`
/// says too.
async fn keeping(device: &Device) -> Vec<DeviceId> {
    let rows: Vec<(DeviceId, bool)> = device
        .database()
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT device,keeps_store FROM coven_devices ORDER BY device",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    let members = device.database().members().await.unwrap();
    let mut listed: Vec<_> = members
        .into_iter()
        .flat_map(|member| member.devices)
        .map(|device| (device.id, device.keeps_store))
        .collect();
    listed.sort();
    assert_eq!(listed, rows);
    rows.into_iter().filter(|(_, keeps)| *keeps).map(|(device, _)| device).collect()
}

/// Ana's computer, which keeps the store, and Ben's phone: copies of the ones
/// this test process made.
async fn household() -> (Group, Device, Device) {
    static KEPT: MadeStores = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], ()) = KEPT
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = (group.device(1).await, group.device(2).await);
            let key = coven_crypto::ComputerKeys::generate().unwrap().public();
            let access = MemberAccess::KeepingComputer { key };
            create_store(&group, ana.sync.sequence(), ana.sync.operations(), access.clone())
                .await
                .unwrap();
            let admitted = admission(&ben, MemberRole::Member, access, "Ben's phone");
            ana.sync.operations().administer_admission(admitted).await.unwrap();
            ben.sync.pass().await.unwrap();
            group.made([&ana, &ben], ()).await
        })
        .await;
    let (ana, ben) = (group.open_copy(ana).await, group.open_copy(ben).await);
    (group, ana, ben)
}

/// Snapshot the store and let the grace pass, so that retention deletes each
/// slot the snapshot covers.
async fn retain(group: &Group, ana: &Device) {
    let covered = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let path = ObjectPath::slot(group.store, covered.try_into().unwrap());
    assert!(group.storage.status(&path).await.unwrap().is_none());
}

/// Ben's phone stops at its own removal, which it finds in the floor's
/// history, and still says that Ana's computer keeps the store (§14.1).
#[tokio::test]
async fn a_device_that_a_reload_stopped_at_its_removal_names_the_keeping_device() {
    let (group, ana, ben) = household().await;
    assert_eq!(keeping(&ben).await, [ana.device_id()]);
    let removal = StoreChange::RemoveDevice { device: ben.device_id() };
    ana.sync.operations().administer(removal).await.unwrap();
    retain(&group, &ana).await;
    assert!(matches!(ben.sync.pass().await, Err(SyncError::Removed(Removal::Device))));
    let state = ben.database().store_state().await.unwrap();
    assert!(state.devices[&ben.device_id()].removed());
    assert_eq!(keeping(&ben).await, [ana.device_id()]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Retention deletes a rename's slot before Ben's phone reads it. The phone
/// loads the store's snapshot, and says that Ana's computer keeps the store.
#[tokio::test]
async fn a_device_that_loaded_a_snapshot_names_the_keeping_device() {
    let (group, ana, ben) = household().await;
    let rename = StoreChange::RenameStore { name: "Family".into() };
    ana.sync.operations().administer(rename).await.unwrap();
    assert_eq!(keeping(&ana).await, [ana.device_id()]);
    retain(&group, &ana).await;
    ben.sync.pass().await.unwrap();
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.store.unwrap().name, "Family");
    assert_eq!(keeping(&ben).await, [ana.device_id()]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// No device keeps a store that is on a provider.
#[tokio::test]
async fn no_device_keeps_a_store_on_a_provider() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    for device in [&ana, &ben] {
        assert!(keeping(device).await.is_empty());
        device.database().close().await.unwrap();
    }
}
