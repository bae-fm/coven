use crate::creation::tests::private_circle;
use crate::sequence_sync::tests::*;
use coven_database::LoadStep;
use coven_format::admin::StoreChange;
use coven_foundation::progress::{Progress, RecordingClock};
use coven_storage::{ObjectPath, Storage};
use coven_sync_base::{
    DamagedObject, PendingReason, PendingRecord, Refusal, RequiredUpdate, SequenceStatus, SyncError,
};
use coven_sync_objects::{floor_object::FloorObject, snapshot_object};
use std::sync::Arc;

#[tokio::test]
async fn a_restored_device_opens_its_copy_loads_the_sequence_and_registers() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.sync.history.database, "a", "before restore").await;
    ana.sync.pass().await.unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    assert!(laptop.sync.history.keys.read().unwrap().is_none());
    assert!(matches!(laptop.sync.pass().await.unwrap(), SequenceStatus::Synced { through: 3 }));
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
    laptop.sync.operations().register_device("Ana's laptop".into(), None).await.unwrap();
    insert(&laptop.sync.history.database, "b", "from the laptop").await;
    laptop.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.sync.history.database).await.len(), 2);
    assert_eq!(rows(&ana.sync.history.database).await, rows(&laptop.sync.history.database).await);
    assert!(laptop.sync.history.keys.read().unwrap().is_some());
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_restored_device_opens_the_floor_copies_when_old_slots_are_deleted() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.sync.history.database, "a", "covered by the snapshot").await;
    ana.sync.pass().await.unwrap();
    let covered = ana.sync.history.database.applied_slot().await.unwrap();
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
    assert_eq!(
        rows(&laptop.sync.history.database).await,
        [("a".into(), "covered by the snapshot".into())]
    );
    laptop.sync.operations().register_device("Ana's laptop".into(), None).await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(
        ana.sync.history.database.applied_slot().await.unwrap(),
        laptop.sync.history.database.applied_slot().await.unwrap()
    );
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// The floor names a snapshot as soon as it is announced, and a new device
/// starts from it even while `first` is still slot 1: it reads only the
/// slots after the snapshot's coverage.
#[tokio::test]
async fn a_restored_device_starts_from_a_fresh_snapshot_while_every_slot_is_kept() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for (id, title) in [("a", "one"), ("b", "two"), ("c", "three")] {
        insert(&ana.sync.history.database, id, title).await;
        ana.sync.pass().await.unwrap();
    }
    let announced = ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    let covers = ana.sync.history.lock().await.history().announcements[&announced].covers;
    insert(&ana.sync.history.database, "d", "after the snapshot").await;
    ana.sync.pass().await.unwrap();
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, 1.try_into().unwrap()))
        .await
        .unwrap()
        .is_some());
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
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
        device.sync.history.database.close().await.unwrap();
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
/// floor names it and every slot it covers is deleted.
async fn floor_snapshot_of_large_notes(group: &Group, ana: &Device) {
    group.create(ana).await;
    large_notes(&ana.sync.history.database).await;
    ana.sync.pass().await.unwrap();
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
}

/// The store snapshot the floor names, and its size.
async fn floor_store_snapshot(group: &Group, ana: &Device) -> (ObjectPath, u64) {
    let mut ring = ana.sync.history.keys.read().unwrap().unwrap();
    let floor = FloorObject::read(
        &ana.sync.history.database,
        ana.sync.history.storage.as_ref(),
        &ObjectPath::floor(group.store),
        None,
        &mut ring,
        &ana.identity,
    )
    .await
    .unwrap()
    .expect("retention wrote a floor");
    let session = ana.sync.history.lock().await;
    let announcement = &session.history().announcements[&floor.header.snapshots[0]];
    let path = snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    (path, size)
}

/// A newcomer whose input budget, 1 MiB, is a third of the snapshot.
async fn small_budget_newcomer(group: &Group, ana: &Device) -> Device {
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.history.database.set_input_budget(1024 * 1024).await.unwrap();
    laptop
}

/// A snapshot larger than the input budget streams through it in one pass:
/// its sealed body is never retained, and only its staged records grow while
/// it streams (§16.2, §21.1).
#[tokio::test]
async fn a_restored_device_loads_a_floor_snapshot_larger_than_its_input_budget() {
    let group = Group::new();
    let ana = group.device(1).await;
    floor_snapshot_of_large_notes(&group, &ana).await;
    let (path, size) = floor_store_snapshot(&group, &ana).await;
    let laptop = small_budget_newcomer(&group, &ana).await;
    assert!(
        size > 3 * 1024 * 1024
            && size > 3 * laptop.sync.history.database.input_budget().await.unwrap().maximum
    );
    // Every input write from here on samples what it retains.
    let database = laptop.sync.history.database.clone();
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
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 96);
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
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
    for number in 1..=ana.sync.history.database.applied_slot().await.unwrap() {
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
        device.sync.history.database.close().await.unwrap();
    }
}

/// A body interrupted halfway fails the pass and leaves nothing staged;
/// the next pass streams it again from the start (§16.2).
#[tokio::test]
async fn an_interrupted_snapshot_stream_stages_nothing_and_starts_over() {
    let group = Group::new();
    let ana = group.device(1).await;
    floor_snapshot_of_large_notes(&group, &ana).await;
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
    assert_eq!(laptop.sync.history.database.staged_snapshot_records().await.unwrap(), 0);
    assert!(rows(&laptop.sync.history.database).await.is_empty());
    group.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
    assert_eq!(laptop.sync.history.database.staged_snapshot_records().await.unwrap(), 0);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// A changed byte in the body, whose chunk then fails to open, is refused
/// for the announced digest once the body has streamed, and installs and
/// stages nothing (§16.2).
#[tokio::test]
async fn a_tampered_snapshot_body_is_refused_for_its_digest() {
    let group = Group::new();
    let ana = group.device(1).await;
    floor_snapshot_of_large_notes(&group, &ana).await;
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
    assert_eq!(laptop.sync.history.database.staged_snapshot_records().await.unwrap(), 0);
    assert!(rows(&laptop.sync.history.database).await.is_empty());
    assert_eq!(laptop.sync.history.database.applied_slot().await.unwrap(), 0);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn an_old_restore_code_cannot_register_after_its_keys_were_replaced() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let replacement = coven_format::test_utils::keys_from_seed(9).public_keys();
    ben.sync
        .operations()
        .administer(StoreChange::ReplaceMemberKeys {
            member: ana.identity.member(),
            expected: ana.identity.keys().public_keys(),
            keys: replacement,
        })
        .await
        .unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sync.pass().await.unwrap();
    let count = laptop.storage.request_count();
    let result = laptop.sync.operations().register_device("Ana's laptop".into(), None).await;
    assert!(
        matches!(result, Err(SyncError::MemberKeysReplaced { member, .. }) if member == ana.identity.member()),
        "{result:?}"
    );
    assert!(laptop.sync.history.database.current_claim().await.unwrap().is_none());
    assert_eq!(
        laptop.storage.request_count() - count,
        2,
        "only the next-slot read and the floor read"
    );
    for device in [&ana, &ben, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana removes Ben, and her next entry goes out under a store key his pair
/// was never given. A phone of Ben's that never applied the removal still
/// keeps his code; a new installation restoring from it applies the removal
/// and fails with `Removed`, not on the later slot it can't open (§13.1).
#[tokio::test]
async fn a_removed_members_code_fails_at_restore() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::RemoveMember { member: ben.identity.member() })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    assert!(ana.sync.history.keys.read().unwrap().unwrap().store_key_ids().count() > 1, "rotated");
    ana.sync
        .operations()
        .administer(StoreChange::RenameStore { name: "Family".into() })
        .await
        .unwrap();
    let laptop = group.newcomer(ben.identity.clone(), group.storage.for_device()).await;
    let result = laptop.sync.sequence().unlock().await;
    assert!(
        matches!(result, Err(SyncError::Removed(coven_database::Removal::Member))),
        "{result:?}"
    );
    for device in [&ana, &ben, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_newcomer_without_a_copy_reports_the_key_it_lacks() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let stranger = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(77)),
        coven_format::test_utils::keys_from_seed(5),
    );
    let device = group.newcomer(stranger, group.storage.for_device()).await;
    let key = group.ring.store_key_ids().next().unwrap();
    assert!(
        matches!(device.sync.pass().await, Err(SyncError::KeyUnavailable { key: missing, .. }) if missing == key)
    );
    assert_eq!(device.sync.history.database.applied_slot().await.unwrap(), 0);
    for device in [&ana, &device] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Custody that lost its store keys after this installation applied history
/// opens them again from this member's copies, then keeps them (§12.1).
#[tokio::test]
async fn an_installation_whose_custody_lost_its_keys_unlocks_from_its_copies() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.sync.history.database, "a", "kept").await;
    ana.sync.pass().await.unwrap();
    let applied = ana.sync.history.database.applied_slot().await.unwrap();
    ana.sync.history.database.close().await.unwrap();
    let identity = ana.identity.clone();
    let locked = group.open_with(ana._temp, identity, None, group.storage.for_device()).await;
    assert!(locked.sync.history.keys.read().unwrap().is_none());
    locked.sync.sequence().unlock().await.unwrap();
    assert!(locked.sync.history.keys.read().unwrap().is_some());
    assert_eq!(locked.sync.history.database.applied_slot().await.unwrap(), applied);
    insert(&locked.sync.history.database, "b", "after unlocking").await;
    locked.sync.pass().await.unwrap();
    assert_eq!(locked.sync.history.database.applied_slot().await.unwrap(), applied + 1);
    locked.sync.history.database.close().await.unwrap();
}

/// The whole-object reads a connection sent for each slot, by slot number.
fn slot_reads(storage: &coven_storage::test_utils::MemoryStorage) -> Vec<u64> {
    let mut slots: Vec<u64> = storage
        .request_trace()
        .into_iter()
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, None) => {
                path.slot_number().map(|slot| slot.get())
            }
            _ => None,
        })
        .collect();
    slots.sort_unstable();
    slots
}

#[tokio::test]
async fn a_restore_reads_each_slot_once() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in ["a", "b", "c"] {
        insert(&ana.sync.history.database, id, "before restore").await;
        ana.sync.pass().await.unwrap();
    }
    let through = ana.sync.history.database.applied_slot().await.unwrap();
    let storage = group.storage.for_device();
    let laptop = group.newcomer(ana.identity.clone(), storage.clone()).await;
    // Without a floor, the key scan reads every slot; reading forward then
    // uses the bytes the scan retained, with no second request.
    laptop.sync.sequence().unlock().await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 3);
    let reads = slot_reads(&storage);
    for slot in 1..=through {
        assert_eq!(reads.iter().filter(|read| **read == slot).count(), 1, "{reads:?}");
    }
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana restores her laptop from a store with no floor, so the scan for her
/// copy reads every slot. Each slot's bytes are released once the scan has
/// read them: a budget of zero evicts them all, where a scan that kept them
/// held would leave them safe from eviction for good (§21.1).
#[tokio::test]
async fn a_restore_scan_releases_each_slot_it_reads() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in ["a", "b", "c"] {
        insert(&ana.sync.history.database, id, "before restore").await;
        ana.sync.pass().await.unwrap();
    }
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    let found = {
        let mut session = laptop.sync.history.lock().await;
        laptop.sync.sequence().bootstrap_keys(&mut session, &laptop.identity, None).await.unwrap()
    };
    assert!(matches!(found, super::Bootstrap::Keys(_)));
    assert!(laptop.sync.history.database.input_budget().await.unwrap().retained > 0);
    let budget = laptop.sync.history.database.set_input_budget(0).await.unwrap();
    assert_eq!(budget.retained, 0);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ben's laptop downloads one file at a time, and its restore still keeps 16
/// slot reads in flight: the sequence's reads don't count against the
/// download limit, which is for files (§21.1). While slot 20's read is held,
/// the reads of the 15 slots after it go out, and no more.
#[tokio::test]
async fn a_restore_keeps_sixteen_slot_reads_in_flight_with_one_file_download() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in 0..40 {
        ana.sync
            .history
            .database
            .write(move |sql| {
                sql.execute("INSERT INTO notes VALUES(?1,'before restore')", [format!("{id:02}")])?;
                Ok(())
            })
            .await
            .unwrap();
        ana.sync.pass().await.unwrap();
    }
    let storage = group.storage.for_device();
    let laptop = group.newcomer(ana.identity.clone(), storage.clone()).await;
    laptop.files().set_transfer_limits(coven_storage::TransferLimits {
        uploads: std::num::NonZeroUsize::MIN,
        downloads: std::num::NonZeroUsize::MIN,
    });
    let held = 20;
    let (observed, _held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    storage
        .hold_next_read(ObjectPath::slot(group.store, held.try_into().unwrap()), observed, resume)
        .await;
    let mut requests = storage.subscribe_requests();
    let restoring = laptop.sync.sequence().unlock();
    tokio::pin!(restoring);
    while !slot_reads(&storage).contains(&(held + 15)) {
        tokio::select! {
            result = &mut restoring => panic!("the restore ended with slot {held} held: {result:?}"),
            changed = requests.changed() => changed.unwrap(),
        }
    }
    assert!(!slot_reads(&storage).contains(&(held + 16)));
    release.send(()).unwrap();
    restoring.await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 40);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_restore_reads_slots_ahead_and_a_quiet_pass_still_sends_one_miss() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"] {
        insert(&ana.sync.history.database, id, "before restore").await;
        ana.sync.pass().await.unwrap();
    }
    let through = ana.sync.history.database.applied_slot().await.unwrap();
    let storage = group.storage.for_device();
    let laptop = group.newcomer(ana.identity.clone(), storage.clone()).await;
    // Slots 1 and 2 are read one at a time; from the second the window
    // widens. While slot 3's read is held, a reader one slot at a time sends
    // nothing more; one reading ahead also asks for slot 4.
    let (observed, _held) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    storage
        .hold_next_read(ObjectPath::slot(group.store, 3.try_into().unwrap()), observed, resume)
        .await;
    let mut requests = storage.subscribe_requests();
    let restoring = laptop.sync.sequence().unlock();
    tokio::pin!(restoring);
    while !slot_reads(&storage).contains(&4) {
        tokio::select! {
            result = &mut restoring => panic!("the restore ended with slot 3 held: {result:?}"),
            changed = requests.changed() => changed.unwrap(),
        }
    }
    release.send(()).unwrap();
    restoring.await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 10);
    let reads = slot_reads(&storage);
    for slot in 1..=through {
        assert_eq!(reads.iter().filter(|read| **read == slot).count(), 1);
    }
    // Past the end, the window's reads already in flight find nothing: at
    // most 16 slots, the first absent one and 15 past it (§21.1). The
    // restore's last pass then sends its own miss for the first absent slot.
    let absent: Vec<u64> = reads.iter().copied().filter(|slot| *slot > through).collect();
    assert!(absent.iter().all(|slot| *slot <= through + 16), "{reads:?}");
    assert!(absent.len() <= 16 + 1, "{reads:?}");
    let before = slot_reads(&storage).len();
    laptop.sync.pass().await.unwrap();
    assert_eq!(slot_reads(&storage).len(), before + 1);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// A new installation of Ana's whose clock records every value loading
/// reports into its watch, which a host reading the watch could miss.
async fn recorded_newcomer(group: &Group, ana: &Device) -> (Device, Arc<RecordingClock<LoadStep>>) {
    let clock = Arc::new(RecordingClock::new(group.clock.clone()));
    let laptop = group
        .newcomer_with_clock(ana.identity.clone(), group.storage.for_device(), clock.clone())
        .await;
    clock.watch_progress(laptop.sync.subscribe_progress());
    (laptop, clock)
}

/// What `unlock` reports as it loads: every value, in order, each once.
async fn unlock_reports(
    laptop: &Device,
    clock: &RecordingClock<LoadStep>,
) -> Vec<Progress<LoadStep>> {
    laptop.sync.sequence().unlock().await.unwrap();
    clock.seen()
}

/// The first time loading reports `step` into `clock`'s watch, it waits
/// there while Ana's note `id` lands.
fn land_during(
    clock: &RecordingClock<LoadStep>,
    step: LoadStep,
    ana: &Device,
    id: &'static str,
    title: &'static str,
) {
    let runtime = tokio::runtime::Handle::current();
    let landed = std::sync::atomic::AtomicBool::new(false);
    let writer = ana.sync.clone();
    clock.on_record(move |progress| {
        if progress.step == step && !landed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            tokio::task::block_in_place(|| {
                runtime.block_on(async {
                    insert(&writer.history.database, id, title).await;
                    writer.pass().await.unwrap();
                })
            });
        }
    });
}

/// Loading's steps arrive in the order it runs them: the scan for this
/// member's keys, the store's snapshot,
/// each circle's, installing, the slots installed with them, then reading
/// and applying the slots after them. Within a step `done` never goes
/// backwards or passes its total, which never shrinks.
fn assert_load_order(seen: &[Progress<LoadStep>]) {
    let rank = |step: &LoadStep| match step {
        LoadStep::FindingKeys => 0,
        LoadStep::Streaming(coven_merge::Audience::Store) => 1,
        LoadStep::Streaming(coven_merge::Audience::Circle(_)) => 2,
        LoadStep::Installing => 3,
        LoadStep::InstallingSlots => 4,
        LoadStep::Reading => 5,
        LoadStep::Applying => 6,
    };
    for progress in seen {
        assert!(progress.done <= progress.total, "{seen:?}");
    }
    for pair in seen.windows(2) {
        let [before, after] = pair else { unreachable!() };
        assert!(rank(&before.step) <= rank(&after.step), "{seen:?}");
        if before.step == after.step {
            assert!(before.done <= after.done, "{seen:?}");
            assert!(before.total <= after.total, "{seen:?}");
        }
    }
}

/// Ana restores her laptop from a floor naming the store's snapshot and
/// Gifts'. It streams the store's snapshot, then Gifts', each counted to its
/// object's last byte, installs them, then reads and applies the slots after
/// them, ending with the last one applied.
#[tokio::test]
async fn a_restore_reports_each_snapshot_then_the_slots_after_them() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let gifts = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    pin(&ana.sync.history.database, "00000000-0000-4000-8000-000000000001", gifts, "a scarf").await;
    insert(&ana.sync.history.database, "a", "covered by the snapshot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Circle(gifts)).await.unwrap();
    for (id, title) in [("b", "after the snapshots"), ("c", "and another")] {
        insert(&ana.sync.history.database, id, title).await;
        ana.sync.pass().await.unwrap();
    }
    let mut ring = ana.sync.history.keys.read().unwrap().unwrap();
    let floor = FloorObject::read(
        &ana.sync.history.database,
        ana.sync.history.storage.as_ref(),
        &ObjectPath::floor(group.store),
        None,
        &mut ring,
        &ana.identity,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(floor.announcements.len(), 2);
    let (laptop, clock) = recorded_newcomer(&group, &ana).await;
    let seen = unlock_reports(&laptop, &clock).await;
    assert_load_order(&seen);
    let finished = |step: LoadStep| {
        seen.iter().any(|progress| progress.step == step && progress.done == progress.total)
    };
    assert!(finished(LoadStep::Streaming(coven_merge::Audience::Store)), "{seen:?}");
    assert!(finished(LoadStep::Streaming(coven_merge::Audience::Circle(gifts))), "{seen:?}");
    assert!(finished(LoadStep::Reading), "{seen:?}");
    let last = seen.last().unwrap();
    assert_eq!(last.step, LoadStep::Applying, "{seen:?}");
    assert_eq!(last.done, last.total);
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana writes a note while her laptop reads the slots after the floor. The
/// laptop found the end before reading, so the slot that lands later raises
/// the Reading step's total, and the laptop reads and applies it too.
#[tokio::test(flavor = "multi_thread")]
async fn slots_that_land_while_reading_raise_its_total() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in ["a", "b", "c"] {
        insert(&ana.sync.history.database, id, "before restore").await;
        ana.sync.pass().await.unwrap();
    }
    let before = ana.sync.history.database.applied_slot().await.unwrap();
    let (laptop, clock) = recorded_newcomer(&group, &ana).await;
    land_during(&clock, LoadStep::Reading, &ana, "d", "while the laptop reads");
    let seen = unlock_reports(&laptop, &clock).await;
    assert_load_order(&seen);
    let totals: Vec<_> = seen
        .iter()
        .filter(|progress| progress.step == LoadStep::Reading)
        .map(|progress| progress.total)
        .collect();
    // The end found before reading, then the slot that landed.
    assert_eq!(totals.first(), Some(&before), "{seen:?}");
    assert_eq!(totals.last(), Some(&(before + 1)), "{seen:?}");
    let last = seen.last().unwrap();
    assert_eq!(last.step, LoadStep::Applying, "{seen:?}");
    assert_eq!(Some(&last.total), totals.last(), "{seen:?}");
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 4);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana restores her laptop from a store with no floor: no snapshot holds her
/// copy, so the laptop reads every slot for it first. It finds where the
/// sequence ends once it has read slot 1, so the step's total is every slot,
/// and the scan reports from its start to its end before the slots apply.
#[tokio::test]
async fn a_restore_without_a_floor_reports_finding_its_keys_first() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in ["a", "b", "c"] {
        insert(&ana.sync.history.database, id, "before restore").await;
        ana.sync.pass().await.unwrap();
    }
    let through = ana.sync.history.database.applied_slot().await.unwrap();
    let (laptop, clock) = recorded_newcomer(&group, &ana).await;
    let seen = unlock_reports(&laptop, &clock).await;
    assert_load_order(&seen);
    assert_eq!(
        seen.first(),
        Some(&Progress { step: LoadStep::FindingKeys, done: 0, total: through }),
        "{seen:?}"
    );
    assert!(
        seen.iter()
            .filter(|progress| progress.step == LoadStep::FindingKeys)
            .all(|progress| progress.total == through),
        "{seen:?}"
    );
    let last = seen.last().unwrap();
    assert_eq!(last.step, LoadStep::Applying, "{seen:?}");
    assert_eq!(last.done, last.total, "{seen:?}");
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 3);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Ana writes a note while her laptop scans her store, which has no floor,
/// for her keys. The scan found the end after reading slot 1; the slot that
/// lands later raises the step's total, and the scan reads it too.
#[tokio::test(flavor = "multi_thread")]
async fn slots_that_land_while_finding_keys_raise_its_total() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for id in 0..20 {
        ana.sync
            .history
            .database
            .write(move |sql| {
                sql.execute("INSERT INTO notes VALUES(?1,'before restore')", [format!("{id:02}")])?;
                Ok(())
            })
            .await
            .unwrap();
        ana.sync.pass().await.unwrap();
    }
    let before = ana.sync.history.database.applied_slot().await.unwrap();
    let (laptop, clock) = recorded_newcomer(&group, &ana).await;
    land_during(&clock, LoadStep::FindingKeys, &ana, "zz", "while the laptop scans");
    let seen = unlock_reports(&laptop, &clock).await;
    assert_load_order(&seen);
    let totals: Vec<_> = seen
        .iter()
        .filter(|progress| progress.step == LoadStep::FindingKeys)
        .map(|progress| progress.total)
        .collect();
    // The end found after reading slot 1, then the slot that landed.
    assert_eq!(totals.first(), Some(&before), "{seen:?}");
    assert_eq!(totals.last(), Some(&(before + 1)), "{seen:?}");
    assert_eq!(rows(&laptop.sync.history.database).await.len(), 21);
    for device in [&ana, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

/// Reads run ahead of the slot being applied. When a slot cannot apply, the
/// reads already started past it finish, but the device moves no further
/// than the slot before it, for a device that has the keys and for a restore
/// that is still finding them (§6.1).
#[tokio::test]
async fn reads_already_started_past_a_blocked_slot_move_nothing_past_it() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    for i in 0..30u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "written").await;
        ana.sync.pass().await.unwrap();
    }
    let end = ana.database().applied_slot().await.unwrap();
    let blocked = end - 12;
    let path = ObjectPath::slot(group.store, blocked.try_into().unwrap());
    group.storage.corrupt_byte(&path, 0).await.unwrap();

    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    for (device, has_keys) in [(&ben, true), (&laptop, false)] {
        // The blocked slot's read waits until a read past it has gone out.
        let (observed, _held) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        device.storage.hold_next_read(path.clone(), observed, resume).await;
        let mut requests = device.storage.subscribe_requests();
        let first = device.sync.pass();
        tokio::pin!(first);
        while !slot_reads(&device.storage).iter().any(|slot| *slot > blocked) {
            tokio::select! {
                result = &mut first => panic!("the pass ended with slot {blocked} held: {result:?}"),
                changed = requests.changed() => changed.unwrap(),
            }
        }
        release.send(()).unwrap();
        let first = first.await;
        assert!(
            matches!(&first, Err(SyncError::Damaged(damaged)) if damaged.path == path.as_str()),
            "{first:?}"
        );
        let applied = device.database().applied_slot().await.unwrap();
        assert!(applied < blocked, "applied through {applied}, past the blocked slot {blocked}");
        if has_keys {
            assert_eq!(applied, blocked - 1);
            assert!(matches!(
                &*device.sync.history.state.subscribe().borrow(),
                SequenceStatus::Blocked(_)
            ));
            let count = device.storage.request_count();
            assert!(device.sync.pass().await.is_err());
            assert_eq!(device.storage.request_count(), count);
        }
    }
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ben's laptop restores while slot 4, before his copy, is damaged. Its scan
/// for his copies stops there and records no block; its next check rereads
/// the floor and requests no slot before slot 4 again. Once Ana writes a
/// floor carrying his copy, the laptop loads from its snapshot, which covers
/// slot 4 (§13.2, `stop_strands_scan`).
#[tokio::test]
async fn a_restore_s_scan_goes_on_past_a_damaged_slot_once_a_floor_carries_its_copy() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    for id in ["a", "b"] {
        insert(&ana.sync.history.database, id, "before Ben").await;
        ana.sync.pass().await.unwrap();
    }
    let damaged = ana.sync.history.database.applied_slot().await.unwrap();
    group.admit(&ana, &ben).await;
    ben.sync.pass().await.unwrap();
    let path = ObjectPath::slot(group.store, damaged.try_into().unwrap());
    group.storage.corrupt_byte(&path, 0).await.unwrap();

    let laptop = group.newcomer(ben.identity.clone(), group.storage.for_device()).await;
    for _ in 0..2 {
        let traced = laptop.storage.request_trace().len();
        let result = laptop.sync.pass().await;
        assert!(
            matches!(&result, Err(SyncError::Damaged(object)) if object.path == path.as_str()),
            "{result:?}"
        );
        assert!(laptop.sync.history.lock().await.blocked().is_none());
        assert!(matches!(*laptop.sync.history.state.subscribe().borrow(), SequenceStatus::Opening));
        if traced > 0 {
            let read: Vec<_> = laptop.storage.request_trace()[traced..]
                .iter()
                .filter_map(|request| match request {
                    coven_storage::test_utils::MemoryRequest::Read(path, _) => path.slot_number(),
                    _ => None,
                })
                .collect();
            assert!(read.iter().all(|slot| slot.get() >= damaged), "read {read:?} again");
        }
    }

    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.sync.pass().await.unwrap();
    laptop.sync.pass().await.unwrap();
    assert_eq!(rows(&laptop.sync.history.database).await, rows(&ana.sync.history.database).await);
    for device in [&ana, &ben, &laptop] {
        device.sync.history.database.close().await.unwrap();
    }
}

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
    insert(&ana.sync.history.database, "a", "before the raise").await;
    ana.sync.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    let state = ana.sync.history.database.store_state().await.unwrap();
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
        device.sync.history.database.close().await.unwrap();
    }
}

#[path = "sequence_bootstrap_tests/a_device_without_member_keys_reports_member_keys_missing.rs"]
mod a_device_without_member_keys_reports_member_keys_missing;
