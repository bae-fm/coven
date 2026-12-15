//! A copy of an installation that history stops ends its journaled operations
//! and invites (§19.3).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_sync::test_support::group::*;
use coven_sync::ChangeOutcome;
use coven_sync::{DeviceStop, SyncError};

/// The outcome of an operation a stop for good ended: nothing refused it.
fn stopped(stop: DeviceStop) -> Option<ChangeOutcome> {
    Some(ChangeOutcome::Stopped(stop))
}

async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ana creates an invite for `name` with a key of their own.
async fn s3_invite(ana: &Device, name: &str) {
    ana.sync
        .invites()
        .create_invite(
            coven_format::admin::MemberRole::Member,
            coven_sync::InviteAccess::S3AccessKey {
                access_key_id: format!("{}-key", name.to_lowercase()),
                secret_access_key: coven_crypto::SecretText::new("secret".into()),
            },
            coven_sync::InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
}

/// Ana's phone is restored from a backup, so two copies share its device
/// id, and the copy has an invite open and a rename journaled. The original
/// claims a slot; the copy reads it, a slot signed by its own id that it never
/// attempted, and stops for good (§19.3). No slot applies that stop, yet it
/// ends the copy's operations and invites as one would: none would ever run.
#[tokio::test]
async fn a_copy_stopped_by_history_ends_its_operations_and_invites() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    s3_invite(&ana, "Carol").await;
    let (ana, copy) = group.copy(ana).await;
    let rename =
        copy.sync.operations().journal(StoreChange::RenameStore { name: "Copied".into() }).await;
    insert(&ana.database(), "a", "from the original").await;
    ana.sync.pass().await.unwrap();
    assert!(matches!(copy.sync.pass().await, Err(SyncError::DeviceIdInUse(_))));
    assert_eq!(copy.sync.operations().outcome(rename).await, stopped(DeviceStop::Copied));
    assert!(copy.database().read(coven_sync::Invite::list).await.unwrap().is_empty());
    assert!(copy
        .database()
        .operations()
        .await
        .unwrap()
        .iter()
        .all(|record| record.kind != "invite"));
    close(&[&ana, &copy]).await;
}
