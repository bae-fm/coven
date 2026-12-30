//! Which app files a snapshot of several files names (§17.10).

use super::{deleted_snapshot_bodies::made_device_only, *};
use coven_merge::Audience;

/// Ana's device, with the app of [`file_database`].
async fn ana() -> (RetentionGroup, RetentionDevice) {
    let group = RetentionGroup::new();
    let ana = file_device(&group, 1).await;
    group.create(&ana).await;
    (group, ana)
}

/// Ana's snapshot has a file of the slots since the last one. Returns how many
/// files it has.
async fn snapshot(ana: &RetentionDevice) -> usize {
    let slot = ana.operations.snapshot(Audience::Store).await.unwrap();
    ana.history.lock().await.history().announcements[&slot].files().len()
}

/// The first snapshot passes grace, and Ana's passes write a floor and delete
/// what nothing names.
async fn retain(group: &RetentionGroup, ana: &RetentionDevice) {
    group.clock.advance(coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    for _ in 0..4 {
        ana.retention.pass().await.unwrap();
    }
}

async fn stored(group: &RetentionGroup, object: &ObjectPath) -> bool {
    group.storage.status(object).await.unwrap().is_some()
}

async fn close(ana: RetentionDevice) {
    ana.files().close().await;
    ana.database().close().await.unwrap();
}

/// The snapshot's whole file names two recordings. Its second file has the slot
/// that took the first recording's row away, and after it Ana makes the second
/// one device-only. No load gives the first name, so those bytes go, and the
/// bytes of the second stay.
#[tokio::test]
async fn a_recording_that_a_later_file_of_the_snapshot_drops_goes() {
    let (group, ana) = ana().await;
    let (_, dropped) = stored_recording(&group, &ana, "dropped").await;
    let (file, named) = stored_recording(&group, &ana, "named").await;
    ana.retention.pass().await.unwrap();
    assert_eq!(snapshot(&ana).await, 1);
    delete_recording(&ana, "dropped").await;
    ana.retention.pass().await.unwrap();
    assert_eq!(snapshot(&ana).await, 2);
    let _copy = made_device_only(&ana, file).await;

    retain(&group, &ana).await;
    assert!(!stored(&group, &dropped).await);
    assert!(stored(&group, &named).await);
    close(ana).await;
}

/// Each of a snapshot's three files names a recording, storage lost the second
/// file, and Ana makes the recordings device-only. The names in the other two count, and the bytes that the second
/// one named go.
#[tokio::test]
async fn a_missing_file_of_a_snapshot_names_nothing_and_the_others_count() {
    let (group, ana) = ana().await;
    let mut recordings = Vec::new();
    for (id, files) in [("one", 1), ("two", 2), ("three", 3)] {
        recordings.push(stored_recording(&group, &ana, id).await);
        ana.retention.pass().await.unwrap();
        assert_eq!(snapshot(&ana).await, files);
    }
    let missing = {
        let session = ana.history.lock().await;
        let (_, newest) = session.history().newest_usable(&Audience::Store).unwrap();
        let mut ids = newest.ids();
        ids.nth(1).unwrap()
    };
    let path = coven_sync_objects::snapshot_object::path(group.store, &missing).unwrap();
    group.storage.delete(&path).await.unwrap();
    let mut copies = Vec::new();
    for (file, _) in &recordings {
        copies.push(made_device_only(&ana, *file).await);
    }

    retain(&group, &ana).await;
    let mut left = Vec::new();
    for (_, object) in &recordings {
        left.push(stored(&group, object).await);
    }
    assert_eq!(left, [true, false, true]);
    assert!(ana.database().snapshot_absent(missing).await.unwrap());
    close(ana).await;
}
