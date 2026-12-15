//! A breaking migration journals its raise, and passes publish it for every
//! audience its member can read (§18.3).
#![cfg(feature = "test-utils")]
use coven_merge::Audience;
use coven_sync::test_support::group::*;

/// A breaking migration journals its raise with the schema; passes publish
/// it for every audience it captured, and a member that migrated later
/// takes the published raise instead of raising again (§18.3).
#[tokio::test]
async fn a_breaking_migration_raises_its_captured_audiences_through_passes() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "before the raise").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    assert!(ana
        .database()
        .operations()
        .await
        .unwrap()
        .iter()
        .any(|record| record.kind == "schema-raise"));
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    for device in [&ana, &ben] {
        let state = device.database().store_state().await.unwrap();
        assert_eq!(state.schema[&Audience::Store].number, 2);
        assert!(device.database().raise_captures().await.unwrap().is_empty());
        assert!(device
            .database()
            .operations()
            .await
            .unwrap()
            .iter()
            .all(|record| record.kind != "schema-raise"));
    }
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana is in Gifts and the store; Ben only in the store. Ben, migrating first,
/// raises the store alone, since he can't read Gifts. Ana, migrating later,
/// raises Gifts with a snapshot of her own, and every device ends with both
/// audiences at version 2 (§18.3).
#[tokio::test]
async fn a_raise_covers_every_readable_audience_and_a_member_raises_a_circle_others_cannot_read() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let gifts = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    insert(&ana.database(), "a", "before the raise").await;
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", gifts, "gift").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);

    for _ in 0..2 {
        ben.sync.pass().await.unwrap();
    }
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Store].number, 2);
    assert!(
        !state.schema.contains_key(&Audience::Circle(gifts))
            || state.schema[&Audience::Circle(gifts)].number < 2,
        "Ben, who cannot read Gifts, raised only the store"
    );

    for _ in 0..2 {
        ana.sync.pass().await.unwrap();
    }
    for _ in 0..2 {
        ben.sync.pass().await.unwrap();
    }
    for device in [&ana, &ben] {
        let state = device.database().store_state().await.unwrap();
        assert_eq!(state.schema[&Audience::Store].number, 2);
        assert_eq!(state.schema[&Audience::Circle(gifts)].number, 2);
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
