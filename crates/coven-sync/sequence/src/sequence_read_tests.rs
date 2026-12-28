use crate::test_support::{insert, rows, SequenceGroup};
use coven_database::PassProgress;
use coven_storage::{
    test_utils::{Faults, MemoryRequest},
    ObjectPath, Storage, StorageFailure,
};
use coven_sync_base::{PendingReason, PendingSubject, RequiredUpdate, SequenceStatus, SyncError};

/// A device far behind brackets the end of the sequence with doubling
/// existence checks and narrows the gap by halving: the checks grow with the
/// logarithm of the sequence's length, not with its length (§6.1, §21.1).
#[tokio::test]
async fn a_device_far_behind_finds_the_end_in_logarithmic_existence_checks() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let behind = ben.database().applied_slot().await.unwrap();
    for i in 0..40u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "far ahead").await;
        ana.sequence.pass().await.unwrap();
    }
    let end = ana.database().applied_slot().await.unwrap();
    let missing = end - behind;
    assert!(missing >= 40);

    let traced = ben.storage.request_trace().len();
    ben.sequence.pass().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), end);

    let trace = &ben.storage.request_trace()[traced..];
    let checks = trace
        .iter()
        .filter(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Status(path)
                if path.slot_number().is_some())
        })
        .count();
    let log = u64::BITS - missing.leading_zeros();
    assert!(checks > 0, "a pass this far behind checks where the sequence ends");
    assert!(checks as u32 <= 2 * log + 2, "{checks} existence checks for {missing} missing slots");
    for slot in behind + 1..=end {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        let reads = trace
            .iter()
            .filter(|request| {
                matches!(request, coven_storage::test_utils::MemoryRequest::Read(read, _)
                    if *read == path)
            })
            .count();
        assert_eq!(reads, 1, "slot {slot} is read once");
    }
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// After Ana adds one note, Ben's next pass reads the slot, the miss after
/// it, and the floor (§21.1).
#[tokio::test]
async fn one_new_note_costs_its_reader_three_reads() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    insert(ana.database(), "added", "one note").await;
    ana.sequence.pass().await.unwrap();

    let before = ben.storage.request_trace().len();
    ben.sequence.pass().await.unwrap();
    let requests = &ben.storage.request_trace()[before..];
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(rows(ben.database()).await, [("added".into(), "one note".into())]);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ben's pass reads two new slots, then asks for the next two at once. The
/// first of those is missing and ends the run while the read of the other
/// waits in line at storage. The pass cancels that read, so its place in the
/// line goes to the floor read and the pass ends (§21.1).
#[tokio::test]
async fn a_read_past_the_end_does_not_hold_back_the_floor_read() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    for id in ["first", "second"] {
        insert(ana.database(), id, "a note").await;
        ana.sequence.pass().await.unwrap();
    }
    let missing = ben.history.path(coven_merge::slot(applied + 3));
    let past = ben.history.path(coven_merge::slot(applied + 4));

    // Storage lets three reads through: the two notes and the missing slot.
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(3));
    ben.storage.gate_reads(gate.clone()).await;
    let (past_started, past_waits) = tokio::sync::oneshot::channel();
    let (release_past, past_released) = tokio::sync::oneshot::channel();
    let past = coven_storage::test_utils::MemoryRequest::Read(past, None);
    ben.storage.hold_next_request_of(past, past_started, past_released).await;
    let (missing_read, missing_waits) = tokio::sync::oneshot::channel();
    let (release_missing, missing_released) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_read(missing, missing_read, missing_released).await;

    let before = ben.storage.request_count();
    let mut requests = ben.storage.subscribe_requests();
    let steps = async {
        past_waits.await.unwrap();
        missing_waits.await.unwrap();
        // The pass polls the reads in the order they are released: the read
        // past the end joins the line at the gate, then the run ends.
        release_past.send(()).unwrap();
        release_missing.send(()).unwrap();
        // The fifth request is the floor read, which joins the same line.
        requests.wait_for(|count| *count >= before + 5).await.unwrap();
        gate.add_permits(1);
    };
    let (passed, ()) =
        coven_foundation::clock::within(async { tokio::join!(ben.sequence.pass(), steps) })
            .await
            .expect("the pass ends");
    passed.unwrap();
    assert_eq!(
        rows(ben.database()).await,
        [("first".into(), "a note".into()), ("second".into(), "a note".into())]
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Finding the sequence never lists a folder: slots, snapshots and members are
/// found by exact path, through writing, catching up across more slots than one
/// batch holds (which locates the end) and a newcomer's restore (§20.4).
#[tokio::test]
async fn finding_the_sequence_never_lists() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    for i in 0..40u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "written").await;
        ana.sequence.pass().await.unwrap();
    }
    ben.sequence.pass().await.unwrap();
    let laptop = group.newcomer(ana.identity.clone(), group.storage.for_device()).await;
    laptop.sequence.pass().await.unwrap();
    assert_eq!(rows(laptop.database()).await, rows(ana.database()).await);
    for device in [&ana, &ben, &laptop] {
        let trace = device.storage.request_trace();
        assert!(!trace.is_empty());
        let listed: Vec<_> = trace
            .iter()
            .filter(|request| matches!(request, coven_storage::test_utils::MemoryRequest::List(_)))
            .collect();
        assert!(listed.is_empty(), "{listed:?}");
        device.database().close().await.unwrap();
    }
}

/// Locating the end of the sequence only tests whether slots exist: each
/// check is a status request for one slot's path, none reads a slot, and the
/// applied prefix is where it was (§6.1).
#[tokio::test]
async fn locating_the_end_checks_existence_and_applies_nothing() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let behind = ben.database().applied_slot().await.unwrap();
    // Ana's note takes the next slot, so `rows` below would show it had
    // locating the end applied it. A status request reads none of a slot's
    // bytes, so placeholders fill the slots after it.
    insert(ana.database(), "ahead", "ahead").await;
    ana.sequence.pass().await.unwrap();
    let note = ana.database().applied_slot().await.unwrap();
    let end = note + 19;
    for slot in note + 1..=end {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        group.storage.plant(&path, b"slot").await.unwrap();
    }
    let traced = ben.storage.request_trace().len();
    assert_eq!(ben.sequence.locate_end(behind).await.unwrap(), end);
    let trace = &ben.storage.request_trace()[traced..];
    assert!(!trace.is_empty());
    assert!(
        trace.iter().all(|request| matches!(request,
            coven_storage::test_utils::MemoryRequest::Status(path) if path.slot_number().is_some())),
        "{trace:?}"
    );
    assert_eq!(ben.database().applied_slot().await.unwrap(), behind);
    assert!(rows(ben.database()).await.is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A missing slot before a slot known to exist is damage, not the end: the
/// device applies the slots before it, blocks on the missing slot naming its
/// path, and stops sending and reading. A device knows a later slot exists
/// once it has read a batch of slots and located the end (§6.1).
#[tokio::test]
async fn a_missing_slot_before_a_known_later_one_is_damage_named_by_its_path() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let through = ben.database().applied_slot().await.unwrap();
    for i in 0..40u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "written").await;
        ana.sequence.pass().await.unwrap();
    }
    // After the first 32 slots the end search probes 1, 2, 4 and 8 slots past
    // the last: the eighth is known to exist, and the third, the gap, is
    // never probed.
    let gap = through + 35;
    let missing = ObjectPath::slot(group.store, gap.try_into().unwrap());
    group.storage.delete(&missing).await.unwrap();

    let result = ben.sequence.pass().await;
    let Err(SyncError::Damaged(damaged)) = &result else {
        panic!("a gap before a known slot is damage: {result:?}");
    };
    assert_eq!(damaged.path, missing.as_str());
    assert_eq!(ben.database().applied_slot().await.unwrap(), gap - 1);
    assert_eq!(rows(ben.database()).await.len() as u64, gap - 1 - through);
    let SequenceStatus::Blocked(record) = ben.state.subscribe().borrow().clone() else {
        panic!("the missing slot blocks the device");
    };
    assert!(
        matches!(&record.subject, PendingSubject::Slot(slot) if slot.get() == gap),
        "{record:?}"
    );
    insert(ben.database(), "local", "kept").await;
    let count = ben.storage.request_count();
    assert!(ben.sequence.pass().await.is_err());
    assert_eq!(ben.storage.request_count(), count);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// No slot commits before its complete signature verifies: a slot whose last
/// byte is damaged applies none of its writes, and the device blocks on it
/// (§6.5).
#[tokio::test]
async fn a_slot_damaged_in_its_last_byte_commits_nothing() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let through = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "a", "one").await;
    insert(ana.database(), "b", "two").await;
    ana.sequence.pass().await.unwrap();
    let slot = ana.database().applied_slot().await.unwrap();
    assert_eq!(slot, through + 1);
    let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
    let size = group.storage.read(&path).await.unwrap().len();
    group.storage.corrupt_byte(&path, size - 1).await.unwrap();

    let result = ben.sequence.pass().await;
    assert!(matches!(result, Err(SyncError::Damaged(_))), "{result:?}");
    assert!(matches!(&*ben.state.subscribe().borrow(), SequenceStatus::Blocked(_)));
    assert_eq!(ben.database().applied_slot().await.unwrap(), through);
    assert!(rows(ben.database()).await.is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A floor read that fails proves neither that there is no floor nor that the
/// missing slot may be skipped: the pass fails with the read's own failure,
/// applies nothing and reports no damage (§6.1).
#[tokio::test]
async fn a_failed_floor_read_while_the_next_slot_is_missing_skips_nothing() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    for id in ["a", "b", "c"] {
        insert(ana.database(), id, "written").await;
        ana.sequence.pass().await.unwrap();
    }
    let missing = ObjectPath::slot(group.store, (applied + 1).try_into().unwrap());
    group.storage.delete(&missing).await.unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(group.store), StorageFailure::PermissionDenied)]
                .into(),
            ..Faults::none()
        })
        .await;
    let result = ben.sequence.pass().await;
    assert!(
        matches!(&result, Err(SyncError::Storage(failure)) if failure.failure() == StorageFailure::PermissionDenied),
        "{result:?}"
    );
    assert_eq!(ben.database().applied_slot().await.unwrap(), applied);
    assert!(rows(ben.database()).await.is_empty());
    assert!(ben.history.lock().await.blocked().is_none(), "no slot is reported damaged");
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// The real end search over slots `1..=20` with one missing, from each
/// start through 12, against `endSearch` (§6.1, `ReadPass.locateEnd`).
#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_end_search_matches_lean() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    let path = |slot: u64| ObjectPath::slot(group.store, slot.try_into().unwrap());
    for slot in 1..=20 {
        group.storage.plant(&path(slot), b"slot").await.unwrap();
    }
    let mut cases = Vec::new();
    for lost in 0..=21u64 {
        if (1..=20).contains(&lost) {
            group.storage.delete(&path(lost)).await.unwrap();
        }
        let present: Vec<u64> = (1..=20).filter(|slot| *slot != lost).collect();
        for start in 0..=12 {
            let input = serde_json::json!({"kind":"endSearch","start":start,"present":present});
            let found = ana.sequence.locate_end(start).await.unwrap();
            cases.push(coven_sync_base::test_support::LeanCase::new(
                input,
                serde_json::json!(found),
            ));
        }
        if (1..=20).contains(&lost) {
            group.storage.plant(&path(lost), b"slot").await.unwrap();
        }
    }
    coven_sync_base::test_support::assert_lean_agrees(cases);
    ana.database().close().await.unwrap();
}

/// Ben follows his notes with a live query. Ana writes a note and passes;
/// Ben's pass applies her slot, and his query reports the new result (E4).
#[tokio::test]
async fn a_live_query_reruns_as_a_pass_applies_another_devices_slot() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let mut notes = coven_database::test_utils::Followed::<_, coven_database::DbError>::new(
        ben.database().subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT id FROM notes ORDER BY id",
            |row| row.get::<_, String>(0),
        )),
    );
    assert!(notes.next().await.is_empty());
    insert(ana.database(), "from-ana", "written on another device").await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    assert_eq!(notes.next().await, ["from-ana"]);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// The slot before the last `u64` slot number has a next slot; the last one
/// has none, and the sequence is exhausted there (E5).
#[test]
fn no_slot_follows_the_last_slot_number() {
    assert_eq!(super::next_slot(u64::MAX - 1).unwrap(), coven_merge::slot(u64::MAX));
    let exhausted = super::next_slot(u64::MAX);
    assert!(matches!(exhausted, Err(SyncError::SequenceExhausted)), "{exhausted:?}");
}

/// A write that names a source which hasn't landed when it is judged was not
/// authored by a genuine device, whose sources all landed before it, and no
/// later slot supplies the source: its slot is damaged, never a wait. The
/// database's other waits stay waits (§9.5, §19.1).
#[tokio::test]
async fn a_write_naming_a_source_that_has_not_landed_damages_its_slot() {
    use coven_database::WriteWait;
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    let at = coven_merge::slot(5);
    let error = ana.history.waiting_slot(at, WriteWait::Sources(Vec::new()));
    assert!(
        matches!(&error, SyncError::Damaged(object)
            if object.path == ana.history.path(at).as_str()
                && matches!(object.failure, coven_sync_base::Refusal::Parse { .. })),
        "{error:?}"
    );
    let reload = ana.history.waiting_slot(at, WriteWait::Reload(coven_merge::Audience::Store));
    assert!(
        matches!(&reload, SyncError::Pending(record)
            if record.subject == PendingSubject::Slot(at)
                && record.reason == PendingReason::Waits(coven_sync_base::Prerequisite::Reload(
                    coven_merge::Audience::Store))),
        "{reload:?}"
    );
    let schema = ana.history.waiting_slot(at, WriteWait::SchemaVersion(3));
    assert!(
        matches!(&schema, SyncError::Pending(record)
            if record.reason == PendingReason::UpdateRequired(RequiredUpdate::AppSchema { version: 3 })),
        "{schema:?}"
    );
    ana.database().close().await.unwrap();
}

/// A pass with few slots to read never looks for the last one, so its reading
/// has no count. One that reads 32 slots finds it, and reports the slots read
/// and then the slots applied out of all of them (§19.1).
#[tokio::test]
async fn a_long_pass_reports_what_it_read_and_applied() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    let ben = group.reader(&ana).await;
    ben.sequence.pass().await.unwrap();
    let pass = ben.database().pass_progress().pass_begins();
    let mut watch = ben.database().pass_progress().subscribe();
    assert_eq!(watch.next().await, Some(None));

    insert(ana.database(), "one", "short").await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    assert_eq!(ben.database().pass_progress().subscribe().next().await, Some(None));

    let behind = ben.database().applied_slot().await.unwrap();
    for i in 0..40u32 {
        let id: &'static str = Box::leak(i.to_string().into_boxed_str());
        insert(ana.database(), id, "far ahead").await;
        ana.sequence.pass().await.unwrap();
    }
    let total = ana.database().applied_slot().await.unwrap() - behind;
    assert_eq!(total, 40);
    // Held at its 36th slot, the pass has read 35 of the 40 it found.
    let held_slot = ObjectPath::slot(group.store, (behind + 36).try_into().unwrap());
    let (started, held) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_request_of(MemoryRequest::Read(held_slot, None), started, resumed).await;
    let heard_while_held = async {
        held.await.unwrap();
        let mut newest = watch.next().await.unwrap();
        while newest != Some(PassProgress::Reading { read: 35, applied: 0, total }) {
            newest = watch.next().await.unwrap();
        }
        resume.send(()).unwrap();
    };
    let (passed, ()) = tokio::join!(ben.sequence.pass(), heard_while_held);
    passed.unwrap();
    assert_eq!(
        watch.next().await,
        Some(Some(PassProgress::Reading { read: 40, applied: 40, total }))
    );
    drop(pass);
    assert_eq!(watch.next().await, Some(None));
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// A pass that claims a slot reports the bytes of the slot's object it has
/// sent out of its whole size (§19.1).
#[tokio::test]
async fn a_claim_reports_its_bytes_as_they_go() {
    let group = SequenceGroup::new();
    let ana = group.created().await;
    insert(ana.database(), "one", "written").await;
    let pass = ana.database().pass_progress().pass_begins();
    let mut watch = ana.database().pass_progress().subscribe();
    assert_eq!(watch.next().await, Some(None));
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    ana.storage.gate_creations(gate.clone()).await;
    let heard_while_held = async {
        let sent = loop {
            if let Some(PassProgress::Sending(progress)) = watch.next().await.unwrap() {
                if progress.bytes_transferred == progress.bytes_total {
                    break progress;
                }
            }
        };
        // Held for its reply, the claim is still the one in the journal.
        assert_eq!(sent.bytes_total, ana.database().claim_upload().await.unwrap().size);
        gate.add_permits(1000);
    };
    let (passed, ()) = tokio::join!(ana.sequence.pass(), heard_while_held);
    passed.unwrap();
    drop(pass);
    assert_eq!(watch.next().await, Some(None));
    ana.database().close().await.unwrap();
}
