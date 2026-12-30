//! A device restored from a floor opens the copies the floor carries, starts
//! from the snapshot it names, and streams a snapshot larger than its input
//! budget without retaining it (§16.2, §21.1).

#![cfg(feature = "test-utils")]
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{insert, insert_large_note, rows, Device, Group};
use coven_sync::{DamagedObject, Refusal, SyncError};
use coven_sync_objects::snapshot_object;
use coven_sync_sequence::test_support::MadeStores;

#[tokio::test]
async fn a_restored_device_opens_the_floor_copies_when_old_slots_are_deleted() {
    let group = Group::new();
    let ana = group.created().await;
    insert_large_note(ana.database(), "large").await;
    insert(ana.database(), "a", "covered by the snapshot").await;
    ana.sync.pass().await.unwrap();
    let covered = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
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
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, covered.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    laptop.sync.operations().register_device("Ana's laptop".into(), None).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(
        ana.database().applied_slot().await.unwrap(),
        laptop.database().applied_slot().await.unwrap()
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// The floor names a snapshot as soon as it is announced, and a new device
/// starts from it even while `first` is still slot 1: it reads only the
/// slots after the snapshot's coverage.
#[tokio::test]
async fn a_restored_device_starts_from_a_fresh_snapshot_while_every_slot_is_kept() {
    let group = Group::new();
    let ana = group.created().await;
    for (id, title) in [("a", "one"), ("b", "two"), ("c", "three")] {
        insert(ana.database(), id, title).await;
        ana.sync.pass().await.unwrap();
    }
    let announced = ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    let covers = ana.history().await.announcements[&announced].covers;
    insert(ana.database(), "d", "after the snapshot").await;
    ana.sync.pass().await.unwrap();
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_some());
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    let read: Vec<_> = laptop
        .storage
        .request_trace()
        .into_iter()
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, _) => path.slot_number(),
            _ => None,
        })
        .collect();
    assert!(
        read.iter().all(|slot| slot.get() > covers),
        "read {read:?} at or below coverage {covers}"
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ana's notes, about 3 MiB of them, so the store snapshot is larger than a
/// lowered input budget.
async fn large_notes(db: &coven_database::StoreDatabase) {
    db.write(|sql| {
        for row in 0..96 {
            let title = format!("{row:04}").repeat(8 * 1024);
            sql.execute("INSERT INTO notes VALUES(?1,?2)", (format!("{row:04}"), title))?;
        }
        Ok(())
    })
    .await
    .unwrap();
}

/// Ana's store snapshot of her large notes, past the grace period, so the
/// floor names it and every slot it covers is deleted: a copy of the store
/// this test process made.
async fn floor_snapshot_of_large_notes(group: &Group) -> Device {
    static LARGE_NOTES: MadeStores = MadeStores::new();
    let past_grace =
        std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    let ([ana], ()) = LARGE_NOTES
        .copy_into(group, |storage| async move {
            let group = Group::on(storage);
            let ana = group.created().await;
            large_notes(ana.database()).await;
            ana.sync.pass().await.unwrap();
            ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
            group.clock.set(past_grace);
            ana.sync.pass().await.unwrap();
            group.made([&ana], ()).await
        })
        .await;
    group.clock.set(past_grace);
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    group.open_copy(ana).await
}

/// The store snapshot the floor names, and its size.
async fn floor_store_snapshot(group: &Group, ana: &Device) -> (ObjectPath, u64) {
    let floor = ana.stored_floor().await;
    let history = ana.history().await;
    let announcement = &history.announcements[&floor.header.snapshots[0]];
    let path = snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    (path, size)
}

/// A newcomer whose input budget, 1 MiB, is a third of the snapshot.
async fn small_budget_newcomer(group: &Group, ana: &Device) -> Device {
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.database().set_input_budget(1024 * 1024).await.unwrap();
    laptop
}

/// A snapshot larger than the input budget streams through it in one pass:
/// its sealed body is never retained, and only its staged records grow while
/// it streams (§16.2, §21.1).
#[tokio::test]
async fn a_restored_device_loads_a_floor_snapshot_larger_than_its_input_budget() {
    let group = Group::new();
    let ana = floor_snapshot_of_large_notes(&group).await;
    let (path, size) = floor_store_snapshot(&group, &ana).await;
    let laptop = small_budget_newcomer(&group, &ana).await;
    assert!(
        size > 3 * 1024 * 1024
            && size > 3 * laptop.database().input_budget().await.unwrap().maximum
    );
    // Every input write from here on samples what it retains.
    let database = laptop.database().clone();
    database.input_peak().await.unwrap();
    let (observed, held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    group.storage.hold_body_at(path.clone(), size / 2, observed, resume).await;
    let restoring = laptop.sync.pass();
    tokio::pin!(restoring);
    tokio::select! {
        result = &mut restoring => panic!("the restore ended with the body held: {result:?}"),
        held = held => held.unwrap(),
    }
    // Halfway through the body, about half its records are staged and
    // none of its sealed bytes are retained.
    assert!(database.staged_snapshot_records().await.unwrap() > 0);
    assert!(database.input_budget().await.unwrap().retained < 4096);
    release.send(()).unwrap();
    restoring.await.unwrap();
    assert_eq!(rows(laptop.database()).await.len(), 96);
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    assert_eq!(database.staged_snapshot_records().await.unwrap(), 0);
    // The body streamed once, from the end of its prefix.
    let bodies: Vec<_> = group
        .storage
        .reads()
        .await
        .into_iter()
        .filter(|(read, start, _)| *read == path && *start > 64)
        .collect();
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    // What any input write retained stayed below one chunk and the kept
    // slots, which are all that can be in flight beside the snapshot.
    let mut slots = 0;
    for number in 1..=ana.database().applied_slot().await.unwrap() {
        if let Some(slot) = group
            .storage
            .status(&ObjectPath::slot(group.store, number.try_into().unwrap()))
            .await
            .unwrap()
        {
            slots += slot.size;
        }
    }
    let peak = database.input_peak().await.unwrap();
    assert!(
        peak <= coven_format::chunks::CHUNK_SIZE as u64 + slots,
        "{peak} > {} + {slots}",
        coven_format::chunks::CHUNK_SIZE
    );
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// A body interrupted halfway fails the pass and leaves nothing staged;
/// the next pass streams it again from the start (§16.2).
#[tokio::test]
async fn an_interrupted_snapshot_stream_stages_nothing_and_starts_over() {
    let group = Group::new();
    let ana = floor_snapshot_of_large_notes(&group).await;
    let (path, size) = floor_store_snapshot(&group, &ana).await;
    let laptop = small_budget_newcomer(&group, &ana).await;
    let mut faults = coven_storage::test_utils::Faults::none();
    faults
        .body_failures
        .insert(path.clone(), coven_storage::test_utils::BodyFailure::Interrupted(size / 2));
    group.storage.set_faults(faults).await;
    let result = laptop.sync.pass().await;
    assert!(
        matches!(&result, Err(SyncError::Storage(error)) if error.failure() == coven_storage::StorageFailure::Network),
        "{result:?}"
    );
    assert_eq!(laptop.database().staged_snapshot_records().await.unwrap(), 0);
    assert!(rows(laptop.database()).await.is_empty());
    group.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    assert_eq!(laptop.database().staged_snapshot_records().await.unwrap(), 0);
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// A changed byte in the body, whose chunk then fails to open, is refused
/// for the announced digest once the body has streamed, and installs and
/// stages nothing (§16.2).
#[tokio::test]
async fn a_tampered_snapshot_body_is_refused_for_its_digest() {
    let group = Group::new();
    let ana = floor_snapshot_of_large_notes(&group).await;
    let (path, size) = floor_store_snapshot(&group, &ana).await;
    let laptop = small_budget_newcomer(&group, &ana).await;
    group.storage.corrupt_byte(&path, size as usize / 2).await.unwrap();
    let result = laptop.sync.pass().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(DamagedObject { failure: Refusal::WrongIdentity { .. }, .. }))
        ),
        "{result:?}"
    );
    assert_eq!(laptop.database().staged_snapshot_records().await.unwrap(), 0);
    assert!(rows(laptop.database()).await.is_empty());
    assert_eq!(laptop.database().applied_slot().await.unwrap(), 0);
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
