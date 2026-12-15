//! A gap below the floor's `at` is the gap's damage, not the floor's (§6.1).

#![cfg(feature = "test-utils")]
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{insert, rows, Group};
use coven_sync::{PendingSubject, SyncError};

/// A gap below the floor's `at` is the gap's damage, not the floor's: Ben
/// reports the missing slot's path, applies the slot before it and stops
/// there (§6.1, `gap_report_wins`). Checked against the slots before the gap,
/// the honest floor names an announcement Ben can't reach.
#[tokio::test]
async fn a_gap_below_the_floor_s_at_reports_the_gap() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    for id in ["a", "b", "c"] {
        insert(ana.database(), id, "written").await;
        ana.sync.pass().await.unwrap();
    }
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    let gap = applied + 2;
    let floor = ben.read_floor().await.unwrap();
    assert!(floor.header.first.get() <= applied + 1 && floor.header.at >= gap);
    let path = ObjectPath::slot(group.store, gap.try_into().unwrap());
    group.storage.delete(&path).await.unwrap();

    let result = ben.sync.pass().await;
    assert!(
        matches!(&result, Err(SyncError::Damaged(object)) if object.path == path.as_str()),
        "{result:?}"
    );
    let blocked = ben.blocked().await;
    assert_eq!(
        blocked.map(|record| record.subject),
        Some(PendingSubject::Slot(coven_merge::slot(gap)))
    );
    assert_eq!(ben.database().applied_slot().await.unwrap(), gap - 1);
    assert_eq!(rows(ben.database()).await, [("a".into(), "written".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
