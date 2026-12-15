//! A member who replaces their own keys keeps the operations their device
//! journaled (§12.3).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_sync::test_support::group::*;
use coven_sync::ChangeOutcome;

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

async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ben replaces his own keys while a rename of his is journaled. The
/// binding names the candidate his phone recorded before keeping it, so the
/// phone goes on, and the rename lands.
#[tokio::test]
async fn replacing_ones_own_keys_ends_no_operation() {
    let (_group, ana, ben) = household().await;
    let rename =
        ben.sync.operations().journal(StoreChange::RenameStore { name: "Ben's".into() }).await;
    ben.sync.keys().replace_member_keys().await.unwrap();
    assert_eq!(ben.sync.operations().outcome(rename).await, None);
    ben.sync.pass().await.unwrap();
    assert!(matches!(ben.sync.operations().outcome(rename).await, Some(ChangeOutcome::Landed(_))));
    close(&[&ana, &ben]).await;
}
