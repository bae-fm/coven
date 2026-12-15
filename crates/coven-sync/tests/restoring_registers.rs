//! A restored device registers itself, unless its member's keys were replaced
//! or the member was removed (§13.1, §13.2).

#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_sync::test_support::group::{insert, rows, Group};
use coven_sync::{SequenceStatus, SyncError};

#[tokio::test]
async fn a_restored_device_opens_its_copy_loads_the_sequence_and_registers() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(ana.database(), "a", "before restore").await;
    ana.sync.pass().await.unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    assert!(!laptop.holds_store_keys());
    assert!(matches!(laptop.sync.pass().await.unwrap(), SequenceStatus::Synced { through: 3 }));
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    laptop.sync.operations().register_device("Ana's laptop".into(), None).await.unwrap();
    insert(laptop.database(), "b", "from the laptop").await;
    laptop.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(rows(ana.database()).await.len(), 2);
    assert_eq!(rows(ana.database()).await, rows(laptop.database()).await);
    assert!(laptop.holds_store_keys());
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn an_old_restore_code_cannot_register_after_its_keys_were_replaced() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let replacement = coven_format::test_utils::keys_from_seed(9).public_keys();
    ben.sync
        .operations()
        .administer(StoreChange::ReplaceMemberKeys {
            member: ana.identity.member(),
            expected: ana.identity.keys().public_keys(),
            keys: replacement,
        })
        .await
        .unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    let count = laptop.storage.request_count();
    let result = laptop.sync.operations().register_device("Ana's laptop".into(), None).await;
    assert!(
        matches!(result, Err(SyncError::MemberKeysReplaced { member, .. }) if member == ana.identity.member()),
        "{result:?}"
    );
    assert!(laptop.database().current_claim().await.unwrap().is_none());
    assert_eq!(
        laptop.storage.request_count() - count,
        2,
        "only the next-slot read and the floor read"
    );
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ana removes Ben, and her next entry goes out under a store key his pair
/// was never given. A phone of Ben's that never applied the removal still
/// keeps his code; a new installation restoring from it applies the removal
/// and fails with `Removed`, not on the later slot it can't open (§13.1).
#[tokio::test]
async fn a_removed_members_code_fails_at_restore() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.ring().store_key_ids().count() > 1, "rotated");
    ana.sync
        .operations()
        .administer(StoreChange::RenameStore { name: "Family".into() })
        .await
        .unwrap();
    let laptop = group.newcomer(ben.identity.clone(), group.storage.for_device()).await;
    let result = laptop.sync.sequence().unlock().await;
    assert!(
        matches!(result, Err(SyncError::Removed(coven_database::Removal::Member))),
        "{result:?}"
    );
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}
