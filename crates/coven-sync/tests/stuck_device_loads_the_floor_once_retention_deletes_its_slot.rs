//! A device stuck on a circle key loads the floor once retention deletes the
//! slot it waits at (§6.1, §12.1, §16.4).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::Storage;
use coven_sync::test_support::group::*;
use coven_sync::{PendingRecord, PendingSubject, SyncError};

/// §6.1, §12.1, §16.4: Ben's new phone stops at Carol's Gifts write, whose
/// key it has no copy of, and goes quiet. Carol's pass sends the copy, Carol
/// snapshots Gifts and the store, and Ana's retention deletes the slot the
/// phone waits at. The phone loads the floor past the deleted slot, opening
/// the copy the floor's history holds, with no fresh restore.
#[tokio::test]
async fn a_device_stuck_on_a_circle_key_loads_the_floor_once_retention_deletes_its_slot() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.sync.invites().create_circle("Gifts".into()).await.unwrap();
    carol
        .sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    pin(carol.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
    carol.sync.pass().await.unwrap();
    let write = carol.through().await;
    ana.sync.pass().await.unwrap();
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.sync
        .invites()
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();
    let phone = group.newcomer(replacement, group.storage.for_device()).await;
    assert!(matches!(phone.sync.pass().await, Err(SyncError::KeyUnavailable { .. })));
    assert_eq!(phone.database().applied_slot().await.unwrap(), write - 1);

    carol.sync.pass().await.unwrap();
    carol.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    carol.sync.operations().snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let stuck = coven_storage::ObjectPath::slot(group.store, write.try_into().unwrap());
    assert!(group.storage.status(&stuck).await.unwrap().is_none(), "retention deleted the stop");

    phone.sync.pass().await.unwrap();
    assert_eq!(
        pins(phone.database()).await,
        [("00000000-0000-4000-8000-000000000001".into(), "scarf".into())]
    );
    assert!(phone.database().applied_slot().await.unwrap() > write);
    assert!(phone
        .database()
        .pending::<PendingRecord>()
        .await
        .unwrap()
        .iter()
        .all(|record| record.subject != PendingSubject::Slot(coven_merge::slot(write))));
    for device in [&ana, &ben, &carol, &phone] {
        device.database().close().await.unwrap();
    }
}
