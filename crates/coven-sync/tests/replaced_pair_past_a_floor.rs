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

/// §13.1: a phone holds Ben's member id with a pair history never bound, and
/// the store's floor was written before Ana admitted Ben, so only the slot of
/// his admission names him. Each scan of the phone reports the replacement.
#[tokio::test]
async fn a_second_scan_reports_a_replacement_only_a_slot_above_the_floor_shows() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    // A day past the grace period, retention writes the store's first floor.
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let ben = group.device(2).await;
    // The admission alone, with no pass after it to write a later floor.
    coven_sync::test_support::operations::admit_as_admin(
        &group,
        ana.sync.operations(),
        &ben,
        &ben.identity,
    )
    .await;
    let other = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    let phone = group.newcomer(other.clone(), group.storage.for_device()).await;
    for identity in [&ben.identity, &other] {
        let routing = coven_sync_objects::floor_object::routed_keys(
            phone.database(),
            &phone.storage,
            &coven_storage::ObjectPath::floor(group.store),
            identity,
        )
        .await
        .unwrap()
        .expect("retention wrote a floor");
        assert!(routing.keys.is_empty() && !routing.routed_past, "the floor names Ben");
    }
    for scan in ["first", "second"] {
        let unlocked = phone.sync.sequence().unlock().await;
        assert!(
            matches!(&unlocked, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == other.member()),
            "{scan} scan: {unlocked:?}"
        );
    }
    for device in [&ana, &ben, &phone] {
        device.database().close().await.unwrap();
    }
}
