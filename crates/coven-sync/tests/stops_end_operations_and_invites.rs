//! A stop that no applied slot shows, of a copy or of a device that heard it
//! from the computer that keeps the store, ends the installation's journaled
//! operations and invites (§14.1, §19.3).
#![cfg(feature = "test-utils")]
use coven_database::{Removal, ToldStop};
use coven_format::admin::StoreChange;
use coven_storage::{test_utils::Faults, StorageFailure};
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
    ana.invites()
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
    insert(ana.database(), "a", "from the original").await;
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

/// The computer that keeps the store tells Ana's phone that she removed it.
/// The phone never read the slot that did, so the rename whose claim got no
/// answer may have landed: it ends saying so. The rename after it, which
/// never claimed a slot, and the invite end as they do for any stop, and the
/// phone goes on saying how it stopped (§14.1, §19.3).
#[tokio::test]
async fn a_stop_the_keeping_computer_told_says_which_operation_may_have_landed() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    s3_invite(&ana, "Carol").await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let slot = ana.history.path(coven_merge::slot(next));
    ana.storage
        .set_faults(Faults {
            create_failures: [(slot, (StorageFailure::Network, 500))].into(),
            ..Faults::none()
        })
        .await;
    let rename = |name: &str| StoreChange::RenameStore { name: name.into() };
    let claimed = ana.sync.operations().journal(rename("Claimed")).await;
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.sync.operations().outcome(claimed).await, None);
    let waiting = ana.sync.operations().journal(rename("Waiting")).await;
    let stop = DeviceStop::Removed(Removal::Device);
    let told = ToldStop { stop, slot: coven_merge::slot(next + 1) };
    ana.database().end_for_told(told).await.unwrap();
    let outcomes = ana.sync.operations();
    assert_eq!(outcomes.outcome(claimed).await, Some(ChangeOutcome::StoppedUnread(stop)));
    assert_eq!(outcomes.outcome(waiting).await, stopped(stop));
    assert!(ana.database().read(coven_sync::Invite::list).await.unwrap().is_empty());
    assert_eq!(ana.database().told_stop().await.unwrap(), Some(told));
    assert!(matches!(ana.sync.pass().await, Err(SyncError::Removed(Removal::Device))));
    close(&[&ana]).await;
}
