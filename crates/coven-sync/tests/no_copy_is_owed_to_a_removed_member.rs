//! A member no longer in a circle is owed no copy of its key (§12.1).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync::test_support::group::*;

/// §12.1: a member no longer in the circle is sent nothing, whatever sealing
/// key they now have.
#[tokio::test]
async fn no_copy_is_owed_to_a_removed_member() {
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
    ana.sync.pass().await.unwrap();
    let keys = coven_format::test_utils::keys_from_seed(12).public_keys();
    ana.sync.invites().replace_member_keys_for(ben.identity.member(), keys).await.unwrap();
    carol.sync.pass().await.unwrap();
    // Ben's copy for his new key is already there; take him out of the circle
    // and replace his keys again, so the new key has none.
    carol.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
    ana.sync.pass().await.unwrap();
    let again = coven_format::test_utils::keys_from_seed(13).public_keys();
    ana.sync.invites().replace_member_keys_for(ben.identity.member(), again).await.unwrap();
    carol.sync.pass().await.unwrap();
    let history = carol.history().await;
    let ring = carol.ring();
    let owed = history.owed_copies(&ring, carol.identity.member());
    assert!(owed.iter().all(|route| route.member != ben.identity.member()), "{}", owed.len());
    assert!(!history.state.reads_circle(circle, &ben.identity.member()));
    assert!(history.copies.iter().all(|copy| {
        copy.route().sealing != again.sealing || copy.route().audience != Audience::Circle(circle)
    }));
    for device in [&ana, &ben, &carol] {
        device.database().close().await.unwrap();
    }
}
