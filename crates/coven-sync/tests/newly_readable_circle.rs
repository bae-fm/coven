//! A circle that becomes readable to a device starts from the newest snapshot
//! a floor names, or from slot zero, and reports a snapshot storage lost
//! (§15.7, §16.4, §16.5).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync::test_support::group::*;
use coven_sync_base::PendingReason;
use coven_sync_base::PendingRecord;
use coven_sync_base::Prerequisite;
use coven_sync_base::SequenceStatus;
use coven_sync_sequence::test_support::MadeStores;

/// Ana's circle Gifts holds a pin she hasn't sent, and Ben, an admin, isn't
/// in the circle: a copy of the store this test process made.
async fn gifts_before_ben() -> (Group, Device, Device, CircleId) {
    static GIFTS: MadeStores<CircleId> = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], gifts) = GIFTS
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = (group.device(1).await, group.device(2).await);
            group.create(&ana).await;
            group.admit(&ana, &ben).await;
            let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
            pin(ana.database(), PIN_1, gifts, "before Ben").await;
            group.made([&ana, &ben], gifts).await
        })
        .await;
    let (ana, ben) = (group.open_copy(ana).await, group.open_copy(ben).await);
    (group, ana, ben, gifts)
}

/// Ana adds Ben to Gifts after retention deleted its earlier history and
/// before she announces Gifts' first snapshot. The floor that follows names
/// that later snapshot; Ben, below the addition, starts Gifts there and reaches
/// the common target at its coverage (§16.5, "Newly reading a circle").
#[tokio::test]
async fn a_newly_readable_circle_starts_from_the_floor_snapshot_announced_after_it() {
    let (group, ana, ben, gifts) = gifts_before_ben().await;
    insert(ana.database(), "a", "store").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let before = ben.database().applied_slot().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    let added = ana.database().applied_slot().await.unwrap();
    pin(ana.database(), PIN_2, gifts, "after Ben").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    assert_eq!(floor.header.first.get(), before);
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    ben.sync.pass().await.unwrap();
    assert!(ben.database().applied_slot().await.unwrap() > added);
    assert_eq!(
        pins(ben.database()).await,
        [(PIN_1.into(), "before Ben".into()), (PIN_2.into(), "after Ben".into())]
    );
    assert_eq!(rows(ben.database()).await.len(), 1);
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana adds Ben to Gifts, announces a newer Gifts snapshot, and her pass
/// writes a floor naming it, so the floor's `at` passes the addition. Ben's
/// reload of Gifts starts from its earlier snapshot and targets the
/// addition; the floor it reads before committing is checked against the
/// history through the floor's `at`, not the target, and accepted (§16.4,
/// §16.5).
#[tokio::test]
async fn a_newly_readable_circle_accepts_a_floor_written_past_the_addition() {
    let (_group, ana, ben, gifts) = gifts_before_ben().await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    let added = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.stored_floor().await.header.at > added);
    ben.sync.pass().await.unwrap();
    assert_eq!(pins(ben.database()).await, [(PIN_1.into(), "before Ben".into())]);
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Without a floor no slot is deleted, so a circle that never had a snapshot
/// loads from slot zero when it becomes readable.
#[tokio::test]
async fn a_newly_readable_circle_without_snapshot_or_floor_loads_every_slot() {
    let (_group, ana, ben, gifts) = gifts_before_ben().await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert!(pins(ben.database()).await.is_empty());
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(pins(ben.database()).await, [(PIN_1.into(), "before Ben".into())]);
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

const PIN_1: &str = "00000000-0000-4000-8000-000000000001";

const PIN_2: &str = "00000000-0000-4000-8000-000000000002";

/// Ben is added to Gifts, whose announced snapshot storage no longer has.
/// His pass reports the snapshot as missing, and goes on reporting it; Gifts
/// stays unwritable for him while the store still takes his writes (§15.7).
#[tokio::test]
async fn a_newly_readable_circle_whose_snapshot_is_missing_reports_it() {
    let (group, ana, ben, gifts) = gifts_before_ben().await;
    ana.sync.pass().await.unwrap();
    let announced = ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    ben.sync.pass().await.unwrap();
    let snapshot = ana.history().await.announcements[&announced].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    group
        .storage
        .set_faults(Faults {
            read_failures: [(path.clone(), StorageFailure::NotFound)].into(),
            ..Faults::none()
        })
        .await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(ben.sync.pass().await.is_err());
        let SequenceStatus::Blocked(record) = ben.status() else {
            panic!("the slot adding Ben blocks on the missing snapshot");
        };
        assert!(
            matches!(
                &record.reason,
                PendingReason::Storage { failure, .. } if *failure == StorageFailure::NotFound
            ),
            "{record:?}"
        );
        let pending = ben.database().pending::<PendingRecord>().await.unwrap();
        assert!(
            pending.iter().any(|record| matches!(
                &record.reason,
                PendingReason::Waits(Prerequisite::Reload(Audience::Circle(c))) if *c == gifts
            )),
            "{pending:?}"
        );
    }
    let gifts_write = ben
        .database()
        .write(move |sql| {
            sql.execute("INSERT INTO pins VALUES(?1,?2,'fresh')", (PIN_2, gifts.to_string()))?;
            Ok(())
        })
        .await;
    assert!(
        matches!(gifts_write, Err(coven_database::DbError::AudienceReloading(Audience::Circle(c))) if c == gifts),
        "{gifts_write:?}"
    );
    insert(ben.database(), "store", "still writable").await;
    // Once storage serves the snapshot again, the next pass loads Gifts.
    group.storage.set_faults(Faults::none()).await;
    ben.sync.pass().await.unwrap();
    assert_eq!(pins(ben.database()).await, [(PIN_1.into(), "before Ben".into())]);
    assert!(ben.database().pending::<PendingRecord>().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
