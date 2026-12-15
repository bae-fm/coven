//! An old app restoring from a snapshot at a newer schema needs an update and
//! refuses nothing (§18.3).

#![cfg(feature = "test-utils")]
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{insert, private_circle, Group};
use coven_sync::{PendingReason, PendingRecord, RequiredUpdate, SyncError};

/// Ana's update raises the store to version 2, and the floor moves past the
/// raise, so her laptop, restored on the old app, starts from a snapshot at
/// version 2, which it can't read. That needs an update, as a slot at a newer schema
/// does, and refuses nothing: the snapshot is what the store holds, and the
/// updated app loads it (§18.3).
#[tokio::test]
async fn an_old_app_starting_from_a_newer_snapshot_needs_an_update() {
    let group = Group::new();
    group.raises.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(ana.database(), "a", "before the raise").await;
    ana.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&coven_merge::Audience::Store), 2);
    // Past the grace period, the floor names a snapshot after the raise, and
    // the slots it covers go, the raise's own among them. Her private
    // circle, raised with the store, needs its own snapshot too.
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync
        .operations()
        .snapshot(coven_merge::Audience::Circle(private_circle(&ana).await))
        .await
        .unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    group.version.store(1, std::sync::atomic::Ordering::SeqCst);
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    let failed = laptop.sync.pass().await.unwrap_err();
    let update = RequiredUpdate::AppSchema { version: 2 };
    assert!(
        matches!(&failed, SyncError::UpdateRequired(required) if *required == update)
            || matches!(&failed, SyncError::Pending(record)
                if record.reason == PendingReason::UpdateRequired(update)),
        "{failed:?}"
    );
    let pending = laptop.database().pending::<PendingRecord>().await.unwrap();
    assert!(
        pending.iter().all(|record| !matches!(record.reason, PendingReason::Refused(_))),
        "{pending:?}"
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
