use crate::test_support::{
    assert_load_order, insert, private_circle, rows, SequenceDevice, SequenceGroup,
};
use coven_database::LoadStep;
use coven_format::sealed_key::KeyCopyPrefix;
use coven_foundation::progress::{Progress, RecordingClock};
use coven_merge::Audience;
use coven_storage::ObjectPath;
use coven_sync_base::{SequenceStatus, SyncError};
use std::sync::Arc;

#[tokio::test]
async fn a_newcomer_without_a_copy_reports_the_key_it_lacks() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let stranger = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(77)),
        coven_format::test_utils::keys_from_seed(5),
    );
    let device = group.newcomer(stranger, group.storage.for_device()).await;
    let key = group.ring.store_key_ids().next().unwrap();
    assert!(
        matches!(device.sequence.pass().await, Err(SyncError::KeyUnavailable { key: missing, .. }) if missing == key)
    );
    assert_eq!(device.database.applied_slot().await.unwrap(), 0);
    for device in [&ana, &device] {
        device.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_second_pass_of_a_replaced_pair_still_reports_the_replacement() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    // Ana's member id with a pair her history never bound, over a store with
    // no floor: slot 1 carries a copy for her own pair.
    let replaced = coven_crypto::MemberIdentity::new(
        ana.identity.member(),
        coven_format::test_utils::keys_from_seed(5),
    );
    let device = group.newcomer(replaced, group.storage.for_device()).await;
    for pass in ["first", "second"] {
        let passed = device.sequence.pass().await;
        assert!(
            matches!(&passed, Err(SyncError::MemberKeysReplaced { member, .. }) if *member == ana.identity.member()),
            "{pass} pass: {passed:?}"
        );
    }
    for device in [&ana, &device] {
        device.database.close().await.unwrap();
    }
}

/// Retention can delete the slot of a store key's copy and keep a circle's,
/// and no device sends a copy history already has. So a scan that opens a
/// circle key and no store key keeps it, for the keyring a later scan starts.
#[tokio::test]
async fn a_scan_keeps_a_circle_key_it_opened_before_any_store_key() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let circle = private_circle(&ana.database, &ana.identity).await;
    let held = ana.keys.read().unwrap().unwrap();
    let circle_key = held.circle_key_ids(circle).next().unwrap();
    let store_key = held.store_key_ids().next().unwrap();
    let identity = group.member(5);
    let route = |audience, key| KeyCopyPrefix {
        audience,
        key,
        member: identity.member(),
        sealing: identity.keys().public_keys().sealing,
    };
    let device = group.newcomer(identity.clone(), group.storage.for_device()).await;

    ana.land_copy(route(Audience::Circle(circle), circle_key)).await.unwrap();
    let mut session = device.history.lock().await;
    let scanned = device.sequence.ring(&mut session, &identity).await;
    assert!(matches!(&scanned, Err(SyncError::KeyUnavailable { .. })), "{scanned:?}");

    ana.land_copy(route(Audience::Store, store_key)).await.unwrap();
    let ring = device.sequence.ring(&mut session, &identity).await.unwrap();
    assert_eq!(ring.store_key_ids().collect::<Vec<_>>(), [store_key]);
    assert_eq!(ring.circle_key_ids(circle).collect::<Vec<_>>(), [circle_key]);
    drop(session);
    for device in [&ana, &device] {
        device.database.close().await.unwrap();
    }
}

/// Custody that lost its store keys after this installation applied history
/// opens them again from this member's copies, then keeps them (§12.1).
#[tokio::test]
async fn an_installation_whose_custody_lost_its_keys_unlocks_from_its_copies() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "a", "kept").await;
    ana.sequence.pass().await.unwrap();
    let applied = ana.database.applied_slot().await.unwrap();
    ana.database.close().await.unwrap();
    let identity = ana.identity.clone();
    let locked = group.open_with(ana._temp, identity, None, group.storage.for_device()).await;
    assert!(locked.keys.read().unwrap().is_none());
    locked.sequence.unlock().await.unwrap();
    assert!(locked.keys.read().unwrap().is_some());
    assert_eq!(locked.database.applied_slot().await.unwrap(), applied);
    insert(&locked.database, "b", "after unlocking").await;
    locked.sequence.pass().await.unwrap();
    assert_eq!(locked.database.applied_slot().await.unwrap(), applied + 1);
    locked.database.close().await.unwrap();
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

/// Ana restores her laptop from a store with no floor, so the scan for her
/// copy reads every slot. Each slot's bytes are released once the scan has
/// read them: a budget of zero evicts them all, where a scan that kept them
/// held would leave them safe from eviction for good (§21.1).
#[tokio::test]
async fn a_restore_scan_releases_each_slot_it_reads() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in ["a", "b", "c"] {
        insert(&ana.database, id, "before restore").await;
        ana.sequence.pass().await.unwrap();
    }
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    {
        let mut session = laptop.history.lock().await;
        laptop.sequence.bootstrap_keys(&mut session, &laptop.identity, None).await.unwrap();
    }
    assert!(laptop.database.input_budget().await.unwrap().retained > 0);
    let budget = laptop.database.set_input_budget(0).await.unwrap();
    assert_eq!(budget.retained, 0);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

/// Ben's laptop downloads one file at a time, and its restore still keeps 16
/// slot reads in flight: the sequence's reads don't count against the
/// download limit, which is for files (§21.1). While slot 20's read is held,
/// the reads of the 15 slots after it go out, and no more.
#[tokio::test]
async fn a_restore_keeps_sixteen_slot_reads_in_flight_with_one_file_download() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in 0..40 {
        ana.database
            .write(move |sql| {
                sql.execute("INSERT INTO notes VALUES(?1,'before restore')", [format!("{id:02}")])?;
                Ok(())
            })
            .await
            .unwrap();
        ana.sequence.pass().await.unwrap();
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
    let restoring = laptop.sequence.unlock();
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
    assert_eq!(rows(&laptop.database).await.len(), 40);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_restore_reads_slots_ahead_and_a_quiet_pass_still_sends_one_miss() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"] {
        insert(&ana.database, id, "before restore").await;
        ana.sequence.pass().await.unwrap();
    }
    let through = ana.database.applied_slot().await.unwrap();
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
    let restoring = laptop.sequence.unlock();
    tokio::pin!(restoring);
    while !slot_reads(&storage).contains(&4) {
        tokio::select! {
            result = &mut restoring => panic!("the restore ended with slot 3 held: {result:?}"),
            changed = requests.changed() => changed.unwrap(),
        }
    }
    release.send(()).unwrap();
    restoring.await.unwrap();
    assert_eq!(rows(&laptop.database).await.len(), 10);
    // Without a floor, the key scan reads every slot; reading forward then
    // uses the bytes the scan retained, with no second request.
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
    laptop.sequence.pass().await.unwrap();
    assert_eq!(slot_reads(&storage).len(), before + 1);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

/// A new installation of Ana's whose clock records every value loading
/// reports into its watch, which a host reading the watch could miss.
async fn recorded_newcomer(
    group: &SequenceGroup,
    ana: &SequenceDevice,
) -> (SequenceDevice, Arc<RecordingClock<LoadStep>>) {
    let clock = Arc::new(RecordingClock::new(group.clock.clone()));
    let laptop = group
        .newcomer_with_clock(ana.identity.clone(), group.storage.for_device(), clock.clone())
        .await;
    clock.watch_progress(laptop.progress.watch());
    (laptop, clock)
}

/// What `unlock` reports as it loads: every value, in order, each once.
async fn unlock_reports(
    laptop: &SequenceDevice,
    clock: &RecordingClock<LoadStep>,
) -> Vec<Progress<LoadStep>> {
    laptop.sequence.unlock().await.unwrap();
    clock.seen()
}

/// The first time loading reports `step` into `clock`'s watch, it waits
/// there while Ana's note `id` lands.
fn land_during(
    clock: &RecordingClock<LoadStep>,
    step: LoadStep,
    ana: &SequenceDevice,
    id: &'static str,
    title: &'static str,
) {
    let runtime = tokio::runtime::Handle::current();
    let landed = std::sync::atomic::AtomicBool::new(false);
    let writer = ana.sequence.clone();
    clock.on_record(move |progress| {
        if progress.step == step && !landed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            tokio::task::block_in_place(|| {
                runtime.block_on(async {
                    insert(&writer.database, id, title).await;
                    writer.pass().await.unwrap();
                })
            });
        }
    });
}

/// Ana writes a note while her laptop reads the slots after the floor. The
/// laptop found the end before reading, so the slot that lands later raises
/// the Reading step's total, and the laptop reads and applies it too.
#[tokio::test(flavor = "multi_thread")]
async fn slots_that_land_while_reading_raise_its_total() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in ["a", "b", "c"] {
        insert(&ana.database, id, "before restore").await;
        ana.sequence.pass().await.unwrap();
    }
    let before = ana.database.applied_slot().await.unwrap();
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
    assert_eq!(rows(&laptop.database).await.len(), 4);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

/// Ana restores her laptop from a store with no floor: no snapshot holds her
/// copy, so the laptop reads every slot for it first. It finds where the
/// sequence ends once it has read slot 1, so the step's total is every slot,
/// and the scan reports from its start to its end before the slots apply.
#[tokio::test]
async fn a_restore_without_a_floor_reports_finding_its_keys_first() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in ["a", "b", "c"] {
        insert(&ana.database, id, "before restore").await;
        ana.sequence.pass().await.unwrap();
    }
    let through = ana.database.applied_slot().await.unwrap();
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
    assert_eq!(rows(&laptop.database).await.len(), 3);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

/// Ana writes a note while her laptop scans her store, which has no floor,
/// for her keys. The scan found the end after reading slot 1; the slot that
/// lands later raises the step's total, and the scan reads it too.
#[tokio::test(flavor = "multi_thread")]
async fn slots_that_land_while_finding_keys_raise_its_total() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    for id in ["a", "b", "c"] {
        insert(&ana.database, id, "before restore").await;
        ana.sequence.pass().await.unwrap();
    }
    let before = ana.database.applied_slot().await.unwrap();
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
    assert_eq!(rows(&laptop.database).await.len(), 4);
    for device in [&ana, &laptop] {
        device.database.close().await.unwrap();
    }
}

/// Reads run ahead of the slot being applied. When a slot cannot apply, the
/// reads already started past it finish, but the device moves no further
/// than the slot before it, for a device that has the keys and for a restore
/// that is still finding them (§6.1).
#[tokio::test]
async fn reads_already_started_past_a_blocked_slot_move_nothing_past_it() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    for i in 0..30u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "written").await;
        ana.sequence.pass().await.unwrap();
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
        let first = device.sequence.pass();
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
            assert!(matches!(&*device.state.subscribe().borrow(), SequenceStatus::Blocked(_)));
            let count = device.storage.request_count();
            assert!(device.sequence.pass().await.is_err());
            assert_eq!(device.storage.request_count(), count);
        }
    }
    for device in [&ana, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

#[path = "sequence_bootstrap_tests/a_device_without_member_keys_reports_member_keys_missing.rs"]
mod a_device_without_member_keys_reports_member_keys_missing;
