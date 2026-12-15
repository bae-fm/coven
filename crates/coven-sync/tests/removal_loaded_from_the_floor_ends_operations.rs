//! A device's removal that reaches it in the floor's snapshot ends its
//! journaled operations (§14.1).
#![cfg(feature = "test-utils")]
use coven_database::Removal;
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::*;
use coven_sync::{ChangeOutcome, DeviceStop, SyncError};

/// Ana and Ben, an admin, each with a device; Ben's has applied his
/// admission.
async fn household() -> (Group, Device, Device) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    (group, ana, ben)
}

/// The outcome of an operation a stop for good ended: nothing refused it.
fn stopped(stop: DeviceStop) -> Option<ChangeOutcome> {
    Some(ChangeOutcome::Stopped(stop))
}

async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ben journals a rename with his device offline, and Ana removes the
/// device. Retention deletes the removal's slot before Ben reads it, so the
/// removal reaches him in the floor's snapshot; loading it ends his
/// journaled rename, stopped, in that transaction (§14.1).
#[tokio::test]
async fn a_removal_loaded_from_the_floor_ends_this_devices_operations() {
    let (group, ana, ben) = household().await;
    let rename =
        ben.sync.operations().journal(StoreChange::RenameStore { name: "Ben's".into() }).await;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveDevice { device: ben.device_id() })
        .await
        .unwrap();
    let removal = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let path = ObjectPath::slot(group.store, removal.try_into().unwrap());
    assert!(group.storage.status(&path).await.unwrap().is_none());
    assert!(matches!(ben.sync.pass().await, Err(SyncError::Removed(Removal::Device))));
    assert_eq!(
        ben.sync.operations().outcome(rename).await,
        stopped(DeviceStop::Removed(Removal::Device))
    );
    assert!(ben.database().operations().await.unwrap().is_empty());
    close(&[&ana, &ben]).await;
}
