//! A circle that only the member who joined it can raise is raised by that
//! member's rebuild of it (§18.3).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync::test_support::group::*;

/// Ben is added to Garden and Orchard after his app migrated; Ana can raise
/// only Garden, since Cy removed her from Orchard, and Cy has not migrated.
/// Ben raises Orchard by his rebuild of it, and loads Ana's raise of Garden
/// (§18.3).
#[tokio::test]
async fn a_circle_only_the_joined_member_can_raise_is_raised_by_his_rebuild() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let cy = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &cy).await;
    let garden = ana.sync.invites().create_circle("Garden".into()).await.unwrap();
    let orchard = ana.sync.invites().create_circle("Orchard".into()).await.unwrap();
    ben.sync.pass().await.unwrap();
    cy.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    for circle in [garden, orchard] {
        ana.sync
            .operations()
            .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
            .await
            .unwrap();
    }
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: orchard, member: cy.identity.member() })
        .await
        .unwrap();
    // Cy, who has not migrated, removes Ana from Orchard, and Ana reads that
    // before she migrates.
    cy.sync.pass().await.unwrap();
    cy.sync.keys().remove_circle_member(orchard, ana.identity.member()).await.unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let waiting = |ben: &Device| {
        let database = ben.database().clone();
        async move { database.rebuilds_waiting().await.unwrap().into_keys().collect::<Vec<_>>() }
    };
    let both = waiting(&ben).await;
    assert_eq!(both.len(), 2, "{both:?}");

    let ana = group.reopen(ana).await;
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.reached(&Audience::Circle(orchard)), 2);
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(state.schema[&Audience::Circle(orchard)].snapshot.device, ben.device_id());
    for device in [&ana, &ben, &cy] {
        device.database().close().await.unwrap();
    }
}
