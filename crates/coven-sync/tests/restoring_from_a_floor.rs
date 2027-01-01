//! A device restored from a floor opens the copies the floor carries, starts
//! from the snapshot it names, and streams a snapshot larger than its input
//! budget without retaining it (§16.2, §21.1).

#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_storage::{
    test_utils::{Faults, MemoryRequest},
    ObjectPath, ObjectPrefix, Storage, StorageFailure,
};
use coven_sync::test_support::group::{insert, pin, pins, rows, Device, Group};
use coven_sync::{DamagedObject, Refusal, SyncError};
use coven_sync_objects::snapshot_object;
use coven_sync_sequence::test_support::MadeStores;

#[tokio::test]
async fn a_restored_device_opens_the_floor_copies_when_old_slots_are_deleted() {
    let group = Group::new();
    let ana = group.created().await;
    insert(ana.database(), "a", "covered by the snapshot").await;
    ana.sync.pass().await.unwrap();
    let covered = ana.database().applied_slot().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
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
    laptop.sync.operations().register_device("Ana's laptop".into(), None, None).await.unwrap();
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
    let announced = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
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
            MemoryRequest::Read(path, _) => path.slot_number(),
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
            // The slots of the notes reach the step, so this pass writes the
            // snapshot.
            ana.sync.pass().await.unwrap();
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

/// The whole file of the store snapshot the floor names, and its size.
async fn floor_store_snapshot(group: &Group, ana: &Device) -> (ObjectPath, u64) {
    let floor = ana.stored_floor().await;
    let history = ana.history().await;
    let announcement = &history.announcements[&floor.header.snapshots[0]];
    let whole = announcement.files().iter().find(|file| file.after == 0).unwrap();
    let path = snapshot_object::path(group.store, &announcement.id(whole)).unwrap();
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
    coven_database::test_support::assert_no_staging(&database).await;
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
    coven_database::test_support::assert_no_staging(laptop.database()).await;
    assert!(rows(laptop.database()).await.is_empty());
    group.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    coven_database::test_support::assert_no_staging(laptop.database()).await;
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
    coven_database::test_support::assert_no_staging(laptop.database()).await;
    assert!(rows(laptop.database()).await.is_empty());
    assert_eq!(laptop.database().applied_slot().await.unwrap(), 0);
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ana's store with a note and a pin in a circle, and the snapshots of both that
/// its floor names.
async fn store_and_circle_snapshots(group: &Group) -> (Device, CircleId) {
    static SNAPSHOTS: MadeStores<CircleId> = MadeStores::new();
    let ([ana], gifts) = SNAPSHOTS
        .copy_into(group, |storage| async move {
            let group = Group::on(storage);
            let ana = group.created().await;
            let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
            insert(ana.database(), "note", "a note").await;
            pin(ana.database(), "00000000-0000-4000-8000-000000000001", gifts, "scarf").await;
            ana.sync.pass().await.unwrap();
            ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
            ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            ana.sync.pass().await.unwrap();
            assert_eq!(ana.stored_floor().await.header.snapshots.len(), 2);
            group.made([&ana], gifts).await
        })
        .await;
    (group.open_copy(ana).await, gifts)
}

/// Ana's new laptop loads what her Mac has.
async fn restores_from(group: &Group, ana: &Device) {
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    assert_eq!(pins(laptop.database()).await, pins(ana.database()).await);
    laptop.database().close().await.unwrap();
}

/// §16.4: after the store's key is replaced, a floor that names Gifts' next
/// snapshot would have copies of the new key alone, and the store's snapshot
/// still has the old one. The floor stays as it is, and a new device starts from
/// it, until a store snapshot has the new key.
#[tokio::test]
async fn a_floor_waits_for_a_store_snapshot_under_the_store_s_new_key() {
    let group = Group::new();
    let (ana, gifts) = store_and_circle_snapshots(&group).await;
    let before = ana.stored_floor().await.header;
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.stored_floor().await.header, before, "no floor under the new key");
    restores_from(&group, &ana).await;

    let store = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.stored_floor().await.header.snapshots[0], store);
    restores_from(&group, &ana).await;
    ana.database().close().await.unwrap();
}

/// §16.4: the floor's Gifts announcement is in a slot under the store's old key,
/// and its store snapshot has the new one. A new device finds the old key's copy
/// in the store snapshot's history.
#[tokio::test]
async fn a_circle_s_announcement_may_have_an_older_store_key_than_the_floor() {
    let group = Group::new();
    let (ana, _) = store_and_circle_snapshots(&group).await;
    let circle = ana.stored_floor().await.header.snapshots[1];
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let store = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.stored_floor().await.header.snapshots, [store, circle]);
    restores_from(&group, &ana).await;
    ana.database().close().await.unwrap();
}

/// §16.2: the store's key is replaced after Ana's store snapshot is uploaded and
/// before it is announced. Announced under the new key, it would still be sealed
/// with the old one, so Ana takes it again.
#[tokio::test]
async fn a_store_snapshot_uploaded_before_the_store_s_key_changes_is_taken_again() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert(ana.database(), "note", "a note").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    let announcement = ObjectPath::slot(group.store, (ana.through().await + 1).try_into().unwrap());
    ana.storage
        .set_faults(Faults {
            create_failures: [(announcement, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.sync.operations().snapshot(Audience::Store).await.is_err());
    ana.storage.set_faults(Faults::none()).await;
    let waiting = ana.database().operations().await.unwrap()[0].id;
    ben.sync.keys().rotate_key(Audience::Store).await.unwrap();
    ana.retry_pending_operation(waiting).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.stored_floor().await.header.snapshots.len(), 1);
    restores_from(&group, &ana).await;
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// §16.2: Carol replaces the store's key while Ana removes Ben. Carol's copy of
/// her key to Ben lands before his removal, and her entry lands after Ana has
/// replaced the key too. Ben has the newest key now, and not Ana's. A store
/// snapshot can have no one key: he could read one under Carol's, and a new
/// device looks for Carol's alone. Ana takes none until a pass has replaced it.
#[tokio::test]
async fn a_store_snapshot_waits_while_a_removed_member_has_the_newest_key() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    insert(ana.database(), "note", "a note").await;
    ana.sync.pass().await.unwrap();
    carol.sync.pass().await.unwrap();
    // Her copies to the three members land, and her entry doesn't yet.
    let offline_at = async |slot: u64| {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        group
            .storage
            .set_faults(Faults {
                create_failures: [(path, (StorageFailure::ProviderUnavailable, 503))].into(),
                ..Faults::none()
            })
            .await;
    };
    offline_at(carol.through().await + 4).await;
    assert!(carol.sync.keys().rotate_key(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let rotation = carol.database().operations().await.unwrap()[0].id;
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    carol.history.retry_operation(rotation).await.unwrap();
    // Her entry lands, and she is offline again before she can replace the key
    // that it introduces.
    offline_at(ana.through().await + 2).await;
    carol.sync.pass().await.unwrap();
    group.storage.set_faults(Faults::none()).await;
    let uploads =
        async || group.storage.list(&ObjectPrefix::snapshots(group.store)).await.unwrap().len();
    let before = uploads().await;
    let refused = ana.sync.operations().snapshot(Audience::Store).await;
    assert!(matches!(refused, Err(SyncError::KeyUnavailable { .. })), "{refused:?}");
    assert_eq!(uploads().await, before, "nothing was captured");

    let waiting = ana.database().operations().await.unwrap()[0].id;
    ana.sync.pass().await.unwrap();
    ana.retry_pending_operation(waiting).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(uploads().await, before + 1);
    restores_from(&group, &ana).await;
    for device in [&ana, &ben, &carol] {
        device.database().close().await.unwrap();
    }
}

/// Ana's store with one note, and the store snapshot that its floor names.
async fn floor_snapshot_of_a_note(group: &Group) -> Device {
    static NOTE: MadeStores = MadeStores::new();
    let ([ana], ()) = NOTE
        .copy_into(group, |storage| async move {
            let group = Group::on(storage);
            let ana = group.created().await;
            insert(ana.database(), "note", "a note").await;
            ana.sync.pass().await.unwrap();
            ana.sync.operations().snapshot(Audience::Store).await.unwrap();
            ana.sync.pass().await.unwrap();
            group.made([&ana], ()).await
        })
        .await;
    group.open_copy(ana).await
}

/// Retention moves the floor on once a new device has staged the snapshot that
/// the floor named, and deletes a slot after it. The load finds the newer floor
/// and starts over from its snapshot, and what it had staged is gone (§16.2,
/// §16.5).
#[tokio::test]
async fn a_floor_that_moves_after_a_snapshot_stages_leaves_no_staging() {
    let group = Group::new();
    let ana = floor_snapshot_of_a_note(&group).await;
    let (path, size) = floor_store_snapshot(&group, &ana).await;
    let after = ana.stored_floor().await.header.at + 1;
    insert(ana.database(), "x", "after the snapshot").await;
    ana.sync.pass().await.unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    let (observed, held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    group.storage.hold_body_at(path.clone(), size / 2, observed, resume).await;
    let restoring = laptop.sync.pass();
    tokio::pin!(restoring);
    tokio::select! {
        result = &mut restoring => panic!("the restore ended with the body held: {result:?}"),
        held = held => held.unwrap(),
    }
    // The load reads the floor again once the snapshot has staged.
    let (reading, read) = tokio::sync::oneshot::channel();
    let (release_floor, resume) = tokio::sync::oneshot::channel();
    let floor = MemoryRequest::Read(ObjectPath::floor(group.store), None);
    group.storage.hold_next_request_of(floor, reading, resume).await;
    release.send(()).unwrap();
    tokio::select! {
        result = &mut restoring => panic!("the restore ended with the floor held: {result:?}"),
        read = read => read.unwrap(),
    }
    assert!(laptop.database().staged_snapshot_records().await.unwrap() > 0);
    // The next snapshot's files are whole, and replace each file of this one.
    group.age_snapshot_files();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.clock.advance(coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let slot = ObjectPath::slot(group.store, after.try_into().unwrap());
    assert!(group.storage.status(&slot).await.unwrap().is_none());
    let (newer, _) = floor_store_snapshot(&group, &ana).await;
    assert_ne!(newer, path);
    release_floor.send(()).unwrap();
    restoring.await.unwrap();
    assert!(laptop
        .storage
        .request_trace()
        .iter()
        .any(|request| { matches!(request, MemoryRequest::Read(read, _) if *read == newer) }));
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    coven_database::test_support::assert_no_staging(laptop.database()).await;
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// A new device refuses a snapshot once a second staging agrees with the first
/// (§19.1). Neither staging leaves its file.
#[tokio::test]
async fn a_refusal_that_a_second_staging_confirms_leaves_no_staging() {
    let group = Group::new();
    let ana = floor_snapshot_of_a_note(&group).await;
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    // The first staging of each file, and the second staging of the refused one.
    let floor = ana.stored_floor().await;
    let history = ana.history().await;
    let files = history.announcements[&floor.header.snapshots[0]].files().len();
    laptop.database().cut_staged_records(files as u32 + 1).await.unwrap();
    let result = laptop.sync.pass().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Damaged(DamagedObject { failure: Refusal::Parse { .. }, .. }))
        ),
        "{result:?}"
    );
    coven_database::test_support::assert_no_staging(laptop.database()).await;
    for device in [&ana, &laptop] {
        device.database().close().await.unwrap();
    }
}
