//! A claim that meets another device's slot at its own settles against what
//! storage holds (§5.1, §16.4).

#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{access, insert, rows, Group};
use coven_sync_objects::floor_object::FloorObject;

#[tokio::test]
async fn administrative_contention_reuses_the_claim_number() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let counter = ana.database().claim_counter().await.unwrap();
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    ana.hold_key("ana-new").await;
    ben.hold_key("ben-new").await;
    let first = ana.sync.operations().administer(StoreChange::SetAccess {
        member: ana.identity.member(),
        access: access("ana-new"),
    });
    let second = async {
        observed.await.unwrap();
        ben.sync
            .operations()
            .administer(StoreChange::SetAccess {
                member: ben.identity.member(),
                access: access("ben-new"),
            })
            .await
            .unwrap();
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(first, second);
    result.unwrap();
    assert_eq!(ana.database().claim_counter().await.unwrap(), counter + 1);
    ben.sync.pass().await.unwrap();
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        ben.database().applied_slot().await.unwrap()
    );
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn a_stale_create_below_the_floor_is_removed_and_reclaimed_above_it() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "ana", "waiting").await;
    let stale = ana.database().applied_slot().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, stale.try_into().unwrap());
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let retention = async {
        observed.await.unwrap();
        insert(&ben.database(), "ben", "first claimant").await;
        ben.sync.pass().await.unwrap();
        ben.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
        group.clock.set(
            std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1),
        );
        ben.sync.pass().await.unwrap();
        assert!(group.storage.status(&path).await.unwrap().is_none());
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(ana.sync.pass(), retention);
    result.unwrap();
    assert!(
        group.storage.status(&path).await.unwrap().is_none(),
        "a settled stale attempt must not leave recreated bytes below the floor"
    );
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    assert_eq!(rows(&ana.database()).await.len(), 2);
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

/// Ana's writes and Ben's snapshot both go for the slot after the last one
/// either has read. Ben's snapshot lands its slots, and his retention writes
/// a floor whose `at` is past every slot Ana has read. Ana's create then finds
/// the slot taken. Settling it, she reads the slots through the floor's `at`
/// before she checks the floor, accepts it, applies Ben's slots and claims the
/// next one (§5.1, §16.4).
#[tokio::test]
async fn a_lost_claim_accepts_a_floor_past_the_slots_it_has_read() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let contested = ana.database().applied_slot().await.unwrap() + 1;
    assert_eq!(ben.database().applied_slot().await.unwrap() + 1, contested);
    insert(&ana.database(), "ana", "waiting").await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let retention = async {
        observed.await.unwrap();
        ben.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
        group.clock.set(
            std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1),
        );
        ben.sync.pass().await.unwrap();
        let floor = FloorObject::read(
            ben.database(),
            &group.storage,
            &ObjectPath::floor(group.store),
            None,
            &mut group.ring.clone(),
            &ben.identity,
        )
        .await
        .unwrap()
        .expect("retention wrote a floor");
        // The floor keeps the contested slot, and its `at` is past every
        // slot Ana has read.
        assert!(
            floor.header.first.get() <= contested && floor.header.at >= contested,
            "{:?}",
            floor.header
        );
        resume.send(()).unwrap();
        floor.header.at
    };
    let (result, at) = tokio::join!(ana.sync.pass(), retention);
    result.unwrap();
    // Her writes land in the slot after the floor's.
    assert_eq!(ana.database().applied_slot().await.unwrap(), at + 1);
    assert!(ana.database().current_claim().await.unwrap().is_none());
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    assert_eq!(rows(&ben.database()).await, [("ana".into(), "waiting".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
