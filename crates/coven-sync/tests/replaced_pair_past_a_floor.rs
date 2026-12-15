//! A restore from the code of a replaced pair fails as replaced, whether it
//! reads the slots or a floor written past the replacement (§12.3, §13.1).

#![cfg(feature = "test-utils")]
use coven_sync::test_support::group::Group;
use coven_sync::SyncError;

/// §12.3 and §13.1: Ana replaces her own pair, and her store's history
/// ages until retention writes a floor past the replacement. A restore from
/// her old code reads that floor, whose copies for her are sealed to her new
/// pair only, and fails as replaced, as it does when it reads the slots
/// from the first and finds the replacement there.
#[tokio::test]
async fn a_replaced_pair_restores_as_replaced_past_a_floor() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let old = ana.identity.clone();
    ana.sync.keys().replace_member_keys().await.unwrap();
    for day in 1..=3 {
        group.clock.set(
            std::time::UNIX_EPOCH
                + coven_sync_base::GRACE * day
                + std::time::Duration::from_secs(1),
        );
        ana.sync.pass().await.unwrap();
    }
    let floor = coven_storage::ObjectPath::floor(group.store);
    assert!(
        coven_storage::Storage::status(&group.storage, &floor).await.unwrap().is_some(),
        "retention wrote a floor"
    );
    let laptop = group.newcomer(old.clone(), group.storage.for_device()).await;
    let restored = laptop.sync.sequence().unlock().await;
    assert!(
        matches!(&restored, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == old.member()),
        "{restored:?}"
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
