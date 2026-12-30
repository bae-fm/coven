//! The history that the files of a snapshot have together (§16.5, §16.8).

use super::*;
use coven_format::{admin::StoreChange, snapshot_rows::KeptSlot};
use coven_merge::{Audience, Slot};
use coven_sync_base::test_support::{assert_lean_agrees, LeanCase};
use coven_sync_objects::{history::History, test_support::Projection};

async fn history_of(device: &RetentionDevice) -> History {
    device.history.lock().await.history().clone()
}

/// `device` writes a note and takes a snapshot of the store.
async fn note_and_snapshot(device: &RetentionDevice, id: &'static str) -> Slot {
    insert(&device.database, id, "a note").await;
    device.operations.pass().await.unwrap();
    device.operations.snapshot(Audience::Store).await.unwrap()
}

/// Once grace has passed, `device` moves the floor on, and forgets the
/// announcement at `announced`.
async fn forget(group: &RetentionGroup, device: &RetentionDevice, announced: Slot) {
    group.clock.advance(coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    for _ in 0..2 {
        device.retention.pass().await.unwrap();
    }
    assert!(!history_of(device).await.announcements.contains_key(&announced));
}

/// The admin and key-copy slots that `device` keeps, with the answers.
async fn entries(device: &RetentionDevice) -> Vec<KeptSlot> {
    let mut kept = device.database.kept_slots().await.unwrap();
    kept.retain(|kept| !matches!(kept, KeptSlot::Announcement(_)));
    kept
}

/// Ana forgot her first announcement before she wrote a whole file, and her
/// laptop forgot the announcement of that file before it wrote the last one. Her
/// phone loads the snapshot, and Ben read each slot. Their histories differ by
/// forgotten announcements alone, and give the same answers, the refusal of a
/// reset among them. Gives the case for the model.
async fn history_of_files() -> LeanCase {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    let laptop = group.laptop(&ana).await;
    let first = note_and_snapshot(&ana, "a").await;
    note_and_snapshot(&ana, "b").await;
    // Each device refuses a reset that names an ordinary announcement.
    ana.land_change(StoreChange::Reset { announcement: first }).await.unwrap();
    for device in [&laptop, &ben] {
        device.operations.pass().await.unwrap();
    }
    forget(&group, &ana, first).await;
    group.age_snapshot_files();
    let whole = note_and_snapshot(&ana, "c").await;
    ana.operations.create_circle(&ana.dependencies.ids, "Garden").await.unwrap();
    note_and_snapshot(&ana, "d").await;
    for device in [&laptop, &ben] {
        device.operations.pass().await.unwrap();
    }
    forget(&group, &laptop, whole).await;
    let last = note_and_snapshot(&laptop, "e").await;

    ana.retention.pass().await.unwrap();
    let phone = group.laptop(&ana).await;
    ben.operations.pass().await.unwrap();
    let (loaded, read) = (history_of(&phone).await, history_of(&ben).await);
    let files = loaded.announcements[&last].files();
    assert_eq!(files[0].after, 0);
    assert_eq!(files[0].device, ana.device);
    assert_eq!(files.last().unwrap().device, laptop.device);

    assert!(!loaded.announcements.contains_key(&first), "the whole file's writer forgot it");
    assert!(loaded.announcements.contains_key(&whole), "a later file has it");
    let forgettable = read.forgettable(last, &Default::default());
    for (slot, announcement) in &read.announcements {
        match loaded.announcements.get(slot) {
            Some(had) => assert_eq!(had, announcement),
            None => assert!(forgettable.contains(slot), "{slot:?}"),
        }
    }
    assert!(loaded.announcements.keys().all(|slot| read.announcements.contains_key(slot)));
    let kept = entries(&phone).await;
    assert!(kept.iter().any(|kept| matches!(kept, KeptSlot::Admin(admin) if !admin.applied)));
    assert_eq!(kept, entries(&ben).await);
    assert_eq!(loaded.state, read.state);
    assert_eq!(loaded.boundaries, read.boundaries);

    let ring = phone.dependencies.keys.read().unwrap().unwrap();
    let writer = ana.identity.member();
    let through = phone.database.applied_slot().await.unwrap();
    assert_eq!(ben.database.applied_slot().await.unwrap(), through);
    let projection = Projection::new(&read, &ring);
    let input = projection.input(&loaded, &ring, writer, through);
    let answers = projection.result(&loaded, &ring, writer);
    assert_eq!(input, projection.input(&read, &ring, writer, through));
    assert_eq!(answers, projection.result(&read, &ring, writer));
    for device in [ana, ben, laptop, phone] {
        device.database.close().await.unwrap();
    }
    LeanCase::new(input, answers)
}

#[tokio::test]
async fn files_whose_writers_forgot_announcements_give_the_history_of_the_slots() {
    history_of_files().await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_history_of_files_matches_lean() {
    assert_lean_agrees(vec![history_of_files().await]);
}
