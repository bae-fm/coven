//! A slot stopped on a circle key that no member holds is recorded with no
//! holder (§12.1, §19.1).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_sync::test_support::group::*;
use coven_sync::{PendingReason, PendingRecord, PendingSubject, SyncError};

/// §12.1, §19.1: Ana removes Carol, Gifts' only other member, before Ben writes
/// to Gifts. Ana, outside Gifts, then replaces Ben's keys. Ben's new phone
/// applies the removal and stops at Ben's Gifts write: no member holds the
/// Gifts key to send it a copy, so its record lists no holder, and no copy ever
/// comes.
#[tokio::test]
async fn a_key_nobody_holds_is_recorded_with_no_holder() {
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
    carol.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: carol.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    pin(ben.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
    ben.sync.pass().await.unwrap();
    let write = ben.through().await;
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
    let stuck = coven_merge::slot(write);
    let pending = phone.database().pending::<PendingRecord>().await.unwrap();
    let blocked = pending
        .iter()
        .find(|record| record.subject == PendingSubject::Slot(stuck))
        .expect("the stuck slot has a record");
    assert!(
        matches!(&blocked.reason, PendingReason::KeyUnavailable { holders: Some(h), .. } if h.is_empty()),
        "{blocked:?}"
    );
    for device in [&ana, &ben, &carol, &phone] {
        device.database().close().await.unwrap();
    }
}
