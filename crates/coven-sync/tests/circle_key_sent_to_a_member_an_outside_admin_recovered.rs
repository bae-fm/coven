//! A circle member sends the circle's key to a member whose keys an admin
//! outside the circle replaced (§12.1).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_sync::test_support::group::*;

/// §12.1: Ben's circle has Carol too. Ana, an admin outside it, replaces
/// Ben's keys and can send him only the store key. Carol's next pass sends him
/// the circle's key, which his new phone opens.
#[tokio::test]
async fn a_circle_member_sends_the_circle_key_to_a_member_an_outside_admin_recovered() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    let circle = ben.sync.invites().create_circle("Ben's".into()).await.unwrap();
    ben.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: carol.identity.member() })
        .await
        .unwrap();
    carol.sync.pass().await.unwrap();
    assert_eq!(carol.ring().circle_key_ids(circle).count(), 1);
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

    let phone = group.newcomer(replacement.clone(), group.storage.for_device()).await;
    phone.sync.pass().await.unwrap();
    assert_eq!(phone.ring().circle_key_ids(circle).count(), 0);

    carol.sync.pass().await.unwrap();
    assert!(carol.database().operations().await.unwrap().is_empty());
    phone.sync.pass().await.unwrap();
    // Replacing Ben's keys exposed the circle's key to his retired sealing
    // key, so Carol's pass rotated it and sealed the new key to his new one.
    // The older key reaches him only by the copy this pass owed him.
    let held = |device: &Device| {
        let ring = device.ring();
        let mut ids: Vec<_> = ring.circle_key_ids(circle).collect();
        ids.sort();
        ids
    };
    assert_eq!(held(&carol).len(), 2);
    assert_eq!(held(&phone), held(&carol));

    // The copy is in the sequence now: another pass sends none.
    let through = carol.through().await;
    carol.sync.pass().await.unwrap();
    assert_eq!(carol.through().await, through);
    for device in [&ana, &ben, &carol, &phone] {
        device.database().close().await.unwrap();
    }
}
