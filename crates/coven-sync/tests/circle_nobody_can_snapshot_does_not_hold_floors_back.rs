//! A circle nobody can snapshot does not hold the floors back (§16.4).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync_base::GRACE;

/// A join approved and never opened leaves a circle only its joiner could
/// snapshot, and a removal leaves nobody who can. The circle has no part and
/// no snapshot, so floors go on advancing without it (§16.4).
#[tokio::test]
async fn a_circle_nobody_can_snapshot_does_not_hold_floors_back() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let never_opened = ben.sync.invites().create_circle("Never opened".into()).await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    insert(ana.database(), "a", "store data").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    assert!(floor.header.first.get() > 1);
    let history = ana.history().await;
    let named: Vec<_> = floor
        .header
        .snapshots
        .iter()
        .map(|slot| history.announcements[slot].snapshot.audience.clone())
        .collect();
    assert_eq!(named, [Audience::Store]);
    assert!(history.introduced_audiences().contains(&Audience::Circle(never_opened)));
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
