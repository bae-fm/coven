use crate::test_support::*;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};

#[tokio::test]
async fn a_counted_announcement_names_a_stored_body_and_the_covered_slot() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.database.applied_slot().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    assert_eq!(announced.get(), covered + 1);
    ben.retention.pass().await.unwrap();
    let session = ben.history.lock().await;
    let announcement = &session.history().announcements[&announced];
    assert_eq!(announcement.covers, covered);
    let path =
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert!(ana.database.operations().await.unwrap().is_empty());
    ana.database.close().await.unwrap();
    ben.database.close().await.unwrap();
}

/// §19.3: a copy of Ana's id restored from a backup left a snapshot body at the
/// path Ana numbers next. Ana finds other bytes there, burns that number and
/// announces her snapshot under the next one; the other copy's body stays
/// where it is, and no slot names it.
#[tokio::test]
async fn a_snapshot_whose_path_holds_another_copys_body_takes_the_next_number() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    let burned = ana.database.reserve_snapshot_number().await.unwrap().get() + 1;
    let taken = ObjectPath::snapshot(
        group.store,
        coven_merge::Audience::Store,
        ana.device,
        burned.try_into().unwrap(),
    );
    let other = b"another copy's body, never announced".to_vec();
    group.storage.plant(&taken, &other).await.unwrap();

    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let session = ana.history.lock().await;
    let named = &session.history().announcements[&announced].snapshot;
    assert_eq!(named.number, burned + 1);
    let path = coven_sync_objects::snapshot_object::path(group.store, named).unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert_eq!(
        coven_sync_base::identity::stored_digest(&group.storage, &taken).await.unwrap(),
        coven_sync_base::identity::digest(&other),
        "the burned path keeps the other copy's bytes"
    );
    assert!(ana.database.operations().await.unwrap().is_empty());
    drop(session);
    ana.database.close().await.unwrap();
}

/// Ana's insert lands in a writes slot that Ben applies. Once he applies
/// her ordinary store snapshot covering it, that slot counts nothing toward
/// the store's next snapshot, from any coverage: he keeps no size for it.
/// The admin, key-copy and announcement slots it covers he keeps whole for
/// the store's snapshots anyway.
#[tokio::test]
async fn an_applied_snapshot_announcement_stops_counting_the_slots_it_covers() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "recorded").await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let store = coven_merge::Audience::Store;
    let covered = ana.database.applied_slot().await.unwrap();
    let inserted = sealed(&group, covered - 1, covered).await;
    let below = || async {
        ben.database.snapshot_slot_bytes(store.clone(), 0, None).await.unwrap()
            - ben.database.snapshot_slot_bytes(store.clone(), covered, None).await.unwrap()
    };
    let before = below().await;
    ana.operations.snapshot(store.clone()).await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(below().await, before - inserted);
    ana.database.close().await.unwrap();
    ben.database.close().await.unwrap();
}

#[tokio::test]
async fn sealed_slot_growth_requests_a_snapshot_and_an_idle_pass_reuses_its_size() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    let title = "x".repeat(1_048_577);
    ana.database
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES('large',?1)", [title])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    let session = ana.history.lock().await;
    let (_, announcement) =
        session.history().announcements.last_key_value().expect("growth requests a snapshot");
    assert_eq!(announcement.covers, 3);
    drop(session);
    // The same pass wrote the floor naming the snapshot; the next pass reads
    // that floor's bytes once.
    ana.retention.pass().await.unwrap();
    assert_idle_work(&ana).await;
    ana.database.close().await.unwrap();
}

#[tokio::test]
async fn aged_history_requests_missing_coverage_below_the_growth_threshold() {
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "old", "retention needs this prefix").await;
    ana.retention.pass().await.unwrap();
    assert!(ana.history.lock().await.history().announcements.is_empty());
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retention.pass().await.unwrap();
    assert_eq!(
        ana.history.lock().await.history().announcements.last_key_value().unwrap().1.covers,
        3
    );
    ana.database.close().await.unwrap();
}

/// The sealed bytes of the slots after `after` through `through`, as a new
/// device reads them.
async fn sealed(group: &RetentionGroup, after: u64, through: u64) -> u64 {
    let mut bytes = 0;
    for slot in after + 1..=through {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        bytes += group.storage.status(&path).await.unwrap().unwrap().size;
    }
    bytes
}

/// The newest announcement's slot, coverage and snapshot.
async fn newest(
    device: &RetentionDevice,
) -> Option<(coven_merge::Slot, u64, coven_format::admin::SnapshotId)> {
    let session = device.history.lock().await;
    let (slot, announcement) = session.history().announcements.last_key_value()?;
    Some((*slot, announcement.covers, announcement.snapshot.clone()))
}

/// Snapshots follow the slots written since the last one: k × S sealed
/// bytes, S being the last snapshot's size. A store whose snapshot is past
/// twice the first snapshot's threshold waits for k × S, not for that
/// threshold, so snapshot work stays a fixed share of what is written. The
/// notes that fill the gap are small, so that several fit in it.
#[tokio::test]
async fn a_large_snapshot_is_followed_after_k_times_its_size_in_slots() {
    use super::{FIRST_SNAPSHOT_BYTES, SNAPSHOT_GAP_PERCENT};
    let group = RetentionGroup::new();
    let ana = group.created().await;
    const LARGE_NOTE: usize = 1024 * 1024;
    const SMALL_NOTE: usize = 64 * 1024;
    let mut written = 0usize;
    let write = |ana: &RetentionDevice, index: usize, note: usize| {
        let database = ana.database.clone();
        async move {
            let title = "x".repeat(note);
            database
                .write(move |sql| {
                    sql.execute("INSERT INTO notes VALUES(?1,?2)", (index.to_string(), title))?;
                    Ok(())
                })
                .await
                .unwrap();
        }
    };
    // Grow the store until its newest snapshot is past twice the first one's
    // threshold.
    let (slot, covers, size) = loop {
        write(&ana, written, LARGE_NOTE).await;
        written += 1;
        ana.retention.pass().await.unwrap();
        if let Some((slot, covers, id)) = newest(&ana).await {
            let path = coven_sync_objects::snapshot_object::path(group.store, &id).unwrap();
            let size = group.storage.status(&path).await.unwrap().unwrap().size;
            if size > 2 * FIRST_SNAPSHOT_BYTES {
                break (slot, covers, size);
            }
        }
        assert!(written < 8, "no snapshot grew past twice the first one's threshold");
    };
    let gap = size * SNAPSHOT_GAP_PERCENT / 100;
    let mut before;
    let next = loop {
        before = sealed(&group, covers, ana.database.applied_slot().await.unwrap()).await;
        assert!(before < gap, "no snapshot after {before} bytes of slots");
        write(&ana, written, SMALL_NOTE).await;
        written += 1;
        ana.retention.pass().await.unwrap();
        match newest(&ana).await {
            Some((newer, next, _)) if newer != slot => break next,
            _ => {}
        }
    };
    let growth = sealed(&group, covers, next).await;
    assert!(
        growth >= gap,
        "a snapshot after {growth} bytes of slots, {before} before its pass, the last one {size} bytes"
    );
    ana.database.close().await.unwrap();
}

/// The announcement of the snapshot the gap is measured from counts nothing
/// toward the next one. A store whose names have one character each has a
/// snapshot so small that k × S is below that announcement's slot, and it takes
/// no snapshot after a snapshot while it is idle.
#[tokio::test]
async fn an_idle_store_takes_no_snapshot_for_the_last_ones_announcement() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    ana.sequence
        .decide_creation_through(
            &(group.ids.clone() as coven_foundation::id_source::IdSourceRef),
            coven_sync_operations::creation_operation,
            "s",
            "a",
            vec![],
            &group.ring,
        )
        .await
        .unwrap();
    group.create(&ana).await;
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let taken = newest(&ana).await.unwrap();
    let (slot, covers, id) = &taken;
    let path = coven_sync_objects::snapshot_object::path(group.store, id).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    let announcement = sealed(&group, *covers, slot.get()).await;
    let gap = size * super::SNAPSHOT_GAP_PERCENT / 100;
    assert!(announcement >= gap, "the announcement is {announcement} bytes, the gap {gap}");
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(newest(&ana).await.unwrap(), taken);
    ana.database.close().await.unwrap();
}

/// A young store of small writes. Each write seals to more bytes than its
/// parts hold: its header, roots and signatures, and its slot's envelope. A
/// new device reads those sealed bytes, so they request the first snapshot:
/// this store's slots reach 1 MiB while its parts are still below it.
#[tokio::test]
async fn sealed_slot_bytes_request_the_first_snapshot_while_the_parts_are_below_it() {
    use super::FIRST_SNAPSHOT_BYTES;
    let group = RetentionGroup::new();
    let ana = group.created().await;
    let mut written = 0;
    let mut before;
    let covers = loop {
        before = sealed(&group, 0, ana.database.applied_slot().await.unwrap()).await;
        assert!(before < FIRST_SNAPSHOT_BYTES, "no snapshot after {before} bytes of slots");
        for _ in 0..250 {
            let id = written.to_string();
            ana.database
                .write(move |sql| {
                    sql.execute("INSERT INTO notes VALUES(?1,?2)", (id, "x".repeat(900)))?;
                    Ok(())
                })
                .await
                .unwrap();
            written += 1;
        }
        ana.retention.pass().await.unwrap();
        if let Some((_, covers, _)) = newest(&ana).await {
            break covers;
        }
    };
    let covered = sealed(&group, 0, covers).await;
    assert!(
        covered >= FIRST_SNAPSHOT_BYTES,
        "a first snapshot covering {covered} bytes of slots, {before} before its pass"
    );
    // The rows themselves, about 0.9 KiB each, stay well below 1 MiB.
    assert!(written * 1000 < FIRST_SNAPSHOT_BYTES, "{written} writes");
    ana.database.close().await.unwrap();
}

/// How many sequence operations `device`'s journal holds.
async fn sequence_operations(device: &RetentionDevice) -> usize {
    let records = device.database.operations().await.unwrap();
    records.iter().filter(|record| record.kind == coven_database::operation_kind::SEQUENCE).count()
}

/// A reset preparation that a later announcement covers is abandoned: the
/// journal deletes its uploaded body, and a deletion that fails stays in the
/// journal with a pending record until the retry deletes it (§16.3, §11.3).
#[tokio::test]
async fn an_abandoned_preparation_deletes_its_body_and_keeps_a_failed_deletion() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    ben.retention.pass().await.unwrap();
    let prepared = ana.database.applied_slot().await.unwrap();
    let activation = ObjectPath::slot(group.store, (prepared + 2).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(activation, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ana.operations.reset(coven_merge::Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let body = ana
        .storage
        .request_trace()
        .into_iter()
        .find_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_id().is_some() =>
            {
                Some(path)
            }
            _ => None,
        })
        .expect("the preparation's body was uploaded");
    assert!(group.storage.status(&body).await.unwrap().is_some());
    // Ben's ordinary snapshot covers more than the preparation, so Ana's
    // retry abandons the preparation and starts another.
    ben.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let operation = ana.database.operations().await.unwrap()[0].id;
    group
        .storage
        .set_faults(Faults {
            delete_failures: [(body.clone(), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_some());
    // The pass goes on to retention, which journals work of its own.
    assert_eq!(sequence_operations(&ana).await, 1);
    let pending = ana.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(
        pending.iter().any(|record| matches!(
            record.reason,
            coven_sync_base::PendingReason::Storage { failure: StorageFailure::Network, .. }
        )),
        "{pending:?}"
    );
    group.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(group.storage.status(&body).await.unwrap().is_none());
    assert_eq!(sequence_operations(&ana).await, 0);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana and Ben are admitted and have read through the same slot. Ben takes
/// an ordinary snapshot of it whose announcement can't land yet: the claim's
/// slot is refused, so his journal keeps the uploaded body and its
/// announcement. Returns the group, both devices, the slot Ben read through
/// and his operation.
async fn ben_with_an_unannounced_snapshot(
) -> (RetentionGroup, RetentionDevice, RetentionDevice, u64, coven_database::OperationId) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert_large_note(&ana.database, "large").await;
    insert(&ana.database, "a", "before the snapshot").await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let covers = ben.database.applied_slot().await.unwrap();
    let claimed = ObjectPath::slot(group.store, (covers + 1).try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(claimed, (StorageFailure::ProviderUnavailable, 503))].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.operations.snapshot(coven_merge::Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let operation = ben.database.operations().await.unwrap()[0].id;
    (group, ana, ben, covers, operation)
}

/// The announcement `ben` could send for the store, covering `covers`.
fn announcement_by(
    ben: &RetentionDevice,
    covers: u64,
) -> (coven_format::sequence::SnapshotAnnouncement, coven_format::sequence::SlotHeader) {
    (
        coven_format::sequence::SnapshotAnnouncement {
            snapshot: coven_format::admin::SnapshotId {
                audience: coven_merge::Audience::Store,
                device: ben.device,
                number: 99,
            },
            covers,
            breaking_version: 0,
            purpose: coven_format::sequence::Purpose::Ordinary,
            digest: [7; 32],
            attests: None,
        },
        coven_format::sequence::SlotHeader {
            device: ben.device,
            claim: 99,
            author: ben.identity.member(),
            after: 0,
        },
    )
}

/// An announcement counts only if its coverage is no lower than what its
/// audience already announced and no lower than the latest raise or reset's
/// entry; equal coverage counts, and the later slot is the one used. An
/// honest device recaptures a stale snapshot before claiming (so only a
/// stale claim already on its way reaches this rule), hence the rule is
/// asked about the history a device holds (§16.2, §16.3).
#[tokio::test]
async fn an_announcement_counts_only_at_or_above_the_coverage_and_the_latest_reset() {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the snapshot").await;
    ana.retention.pass().await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let covers = ana.history.lock().await.history().announcements[&announced].covers;
    let allowed = |history: &coven_sync_objects::history::History, covers: u64| {
        let (announcement, header) = announcement_by(&ben, covers);
        history.announcement_allowed(coven_merge::slot(1_000), &header, &announcement)
    };
    let history = ana.history.lock().await.history().clone();
    assert!(allowed(&history, covers), "equal coverage counts");
    assert!(allowed(&history, covers + 1));
    assert!(!allowed(&history, covers - 1), "lower coverage does not");

    ana.operations.reset(coven_merge::Audience::Store).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    let entry = history.boundaries.last().unwrap().boundary.entry().get();
    assert!(allowed(&history, entry), "covering the reset's entry counts");
    assert!(!allowed(&history, entry - 1), "covering less than the reset does not");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Of two announcements with the same coverage, the later one is the one a
/// reload uses (§16.2).
#[tokio::test]
async fn of_two_announcements_with_equal_coverage_a_reload_uses_the_later() {
    let (group, ana, ben, covers, operation) = ben_with_an_unannounced_snapshot().await;
    // Ana snapshots the same slot Ben did, and her announcement lands first.
    let first = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.retention.retry_pending_operation(operation).await.unwrap();
    ben.retention.pass().await.unwrap();
    let (later, bodies) = {
        let session = ben.history.lock().await;
        let counted: Vec<_> = session
            .history()
            .announcements
            .iter()
            .map(|(slot, announcement)| (*slot, announcement.covers))
            .collect();
        assert_eq!(counted.len(), 2, "{counted:?}");
        assert_eq!(counted[0], (first, covers));
        assert_eq!(counted[1].1, covers);
        let paths: Vec<_> = session
            .history()
            .announcements
            .values()
            .map(|announcement| {
                coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot)
                    .unwrap()
            })
            .collect();
        (counted[1].0, paths)
    };
    assert!(later > first);
    let before = ben.storage.request_trace().len();
    ben.sequence.reload_from_snapshot().await.unwrap();
    let read: Vec<_> = ben.storage.request_trace()[before..]
        .iter()
        .filter_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Read(path, ..)
                if path.snapshot_id().is_some() =>
            {
                Some(path.clone())
            }
            _ => None,
        })
        .collect();
    assert!(!read.is_empty());
    assert!(read.iter().all(|path| *path == bodies[1]), "{read:?}");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// A snapshot larger than the provider's single-request limit goes up in
/// parts, never as one create at its path, and a device reloading from it
/// reads the same rows (§20.6).
#[tokio::test]
async fn a_snapshot_past_the_single_request_limit_goes_up_in_parts() {
    use coven_storage::test_utils::{MemoryRequest, MemoryStorage};
    let mut group = RetentionGroup::new();
    group.storage = MemoryStorage::builder()
        .clock(group.clock.clone())
        .transfer_limits(64 * 1024, 64 * 1024)
        .build()
        .unwrap();
    let (ana, ben) = group.admitted().await;
    ana.database
        .write(move |sql| {
            for i in 0..30u32 {
                let title: String = (0..4096u32)
                    .map(|n| char::from(b'a' + ((n * 7 + i * 13) % 26) as u8))
                    .collect();
                sql.execute("INSERT INTO notes VALUES(?1,?2)", (i.to_string(), title))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    let before = ana.storage.request_trace().len();
    let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let trace = ana.storage.request_trace().split_off(before);
    let body = {
        let session = ana.history.lock().await;
        coven_sync_objects::snapshot_object::path(
            group.store,
            &session.history().announcements[&announced].snapshot,
        )
        .unwrap()
    };
    assert!(group.storage.status(&body).await.unwrap().unwrap().size > 64 * 1024);
    assert!(
        !trace
            .iter()
            .any(|request| matches!(request, MemoryRequest::Create(path) if *path == body)),
        "{trace:?}"
    );
    assert!(trace.contains(&MemoryRequest::Other("begin_upload")), "{trace:?}");
    assert!(trace.contains(&MemoryRequest::Other("finish_upload")), "{trace:?}");
    ben.retention.pass().await.unwrap();
    ben.sequence.reload_from_snapshot().await.unwrap();
    assert_eq!(rows(&ben.database).await, rows(&ana.database).await);
    assert_eq!(rows(&ben.database).await.len(), 30);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana's app updates with a breaking migration whose raise of the store has
/// not landed. An ordinary snapshot she captured now would be written at
/// version 2 while the store's history holds no raise to it, and a device
/// on the old app could not load it. So no ordinary capture is taken while
/// her raise waits: an explicit request is refused, and so is a request
/// journaled before the update that resumes at its capture after it. A
/// reset's snapshot is refused the same way. None announces anything
/// (§16.2, §18.5).
#[tokio::test]
async fn no_ordinary_snapshot_is_captured_while_a_raise_of_its_audience_waits() {
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the update").await;
    ana.retention.pass().await.unwrap();
    let journaled = ana
        .operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: coven_merge::Audience::Store,
                purpose: coven_format::sequence::Purpose::Ordinary,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    // The store's raise, and her private circle's.
    assert_eq!(ana.database.raise_captures().await.unwrap().len(), 2);
    let announced =
        async |ana: &RetentionDevice| ana.history.lock().await.history().announcements.len();
    let before = announced(&ana).await;

    let explicit = ana.operations.snapshot(coven_merge::Audience::Store).await;
    assert!(
        matches!(
            explicit,
            Err(coven_sync_base::SyncError::Rejected(
                coven_sync_base::OperationRejection::NotAllowed
            ))
        ),
        "{explicit:?}"
    );
    let reset = ana.operations.reset(coven_merge::Audience::Store).await;
    assert!(
        matches!(
            reset,
            Err(coven_sync_base::SyncError::Rejected(
                coven_sync_base::OperationRejection::NotAllowed
            ))
        ),
        "{reset:?}"
    );
    ana.retention.pass().await.unwrap();
    assert!(ana.database.operations().await.unwrap().iter().all(|record| record.id != journaled));
    assert_eq!(announced(&ana).await, before);
    assert!(ana.database.store_state().await.unwrap().schema.is_empty());
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// What asks for a snapshot, past the newest one's coverage (§16.2).
#[derive(Clone, Copy)]
enum Due {
    /// Slots that reach the threshold.
    Growth,
    /// A slot older than grace.
    Grace,
}

/// Raise each audience `device`'s migrations captured, the store first, as
/// its passes do where the migrations journal their raises.
async fn raise_captured(device: &RetentionDevice) {
    for capture in device.database.raise_captures().await.unwrap() {
        device.operations.raise_schema(capture.audience, capture.version).await.unwrap();
    }
}

/// Ana's app runs the breaking migration to version 2 and, before her raises
/// go out, the addition to 3, which moves her captures to 3 (§18.5). Ben's app
/// runs the migration to 2, and his raises land: the store has reached Ana's
/// newest breaking version while her own raise of it waits.
async fn ana_waits_to_raise_a_store_ben_raised(
) -> (RetentionGroup, RetentionDevice, RetentionDevice) {
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let ben = group.reopen(ben).await;
    group.version.store(3, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ben.retention.pass().await.unwrap();
    raise_captured(&ben).await;
    (group, ana, ben)
}

/// Move the clock past grace of every slot written so far.
fn pass_grace(group: &RetentionGroup) {
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
}

/// The version of the capture `device` keeps of the store, if it keeps one.
async fn store_capture(device: &RetentionDevice) -> Option<u32> {
    let captures = device.database.raise_captures().await.unwrap();
    captures
        .into_iter()
        .find(|capture| capture.audience == coven_merge::Audience::Store)
        .map(|capture| capture.version)
}

/// Ana's capture refuses an ordinary snapshot of the store while her raise of
/// it to version 3 waits, though the store has reached version 2, her newest
/// breaking one. So she journals none, whatever follows the coverage of Ben's
/// raise (§16.2, §18.5). Each journaled snapshot takes the next snapshot
/// number before its capture can refuse it.
async fn no_snapshot_is_asked_for_while_the_devices_raise_waits(due: Due) {
    let (group, ana, ben) = ana_waits_to_raise_a_store_ben_raised().await;
    match due {
        // A large note's slot is past the threshold of a snapshot of up to
        // 1.4 MiB.
        Due::Growth => {
            insert_large_note(ben.database(), "after").await;
            ben.operations.pass().await.unwrap();
        }
        Due::Grace => pass_grace(&group),
    }

    let number = ana.database.reserve_snapshot_number().await.unwrap().get();
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ana.database.reserve_snapshot_number().await.unwrap().get(), number + 1);
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.reached(&coven_merge::Audience::Store), 2);
    assert_eq!(store_capture(&ana).await, Some(3));
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    no_snapshot_is_asked_for_while_the_devices_raise_waits;
    growth_asks_for_no_snapshot_while_the_devices_raise_waits(Due::Growth);
    a_slot_past_grace_asks_for_no_snapshot_while_the_devices_raise_waits(Due::Grace);
}

/// How many ordinary snapshots of the store `device` announced.
async fn ordinary_store_snapshots(device: &RetentionDevice) -> usize {
    let session = device.history.lock().await;
    session
        .history()
        .announcements
        .values()
        .filter(|announcement| {
            announcement.snapshot.audience == coven_merge::Audience::Store
                && announcement.snapshot.device == device.device
                && announcement.purpose == coven_format::sequence::Purpose::Ordinary
        })
        .count()
}

/// Once Ana's raise lands, she counts from its snapshot: what followed Ben's
/// raise is covered, and new slots ask for one ordinary snapshot (§16.2).
async fn the_devices_landed_raise_is_counted_from(due: Due) {
    let (group, ana, ben) = ana_waits_to_raise_a_store_ben_raised().await;
    insert_large_note(ben.database(), "before").await;
    ben.operations.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    raise_captured(&ana).await;
    assert_eq!(store_capture(&ana).await, None);
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ordinary_store_snapshots(&ana).await, 0);

    match due {
        // The raise's snapshot, which holds the large note before it, is far
        // below 1.4 MiB, so this note's slot is past its threshold.
        Due::Growth => insert_large_note(&ana.database, "after").await,
        Due::Grace => pass_grace(&group),
    }
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    assert_eq!(ordinary_store_snapshots(&ana).await, 1);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    the_devices_landed_raise_is_counted_from;
    growth_after_the_devices_raise_asks_for_one_snapshot(Due::Growth);
    a_slot_past_grace_after_the_devices_raise_asks_for_one_snapshot(Due::Grace);
}

/// An announcement counts only if its breaking version is one its audience
/// has reached: no higher than the version the audience was raised to by its
/// coverage, zero before any raise, and for a raise's own snapshot no higher
/// than the version it raises to. Otherwise a floor could name a snapshot a
/// device on the old app can't read. A device's own snapshots name the newest
/// breaking migration it ran (§16.3).
#[tokio::test]
async fn an_announcement_counts_only_at_a_breaking_version_its_audience_reached() {
    use coven_format::sequence::Purpose;
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "before the raise").await;
    ana.retention.pass().await.unwrap();
    let before = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let allowed =
        async |ana: &RetentionDevice, ben: &RetentionDevice, breaking_version, purpose| {
            let history = ana.history.lock().await.history().clone();
            let covers = ana.database.applied_slot().await.unwrap();
            let (announcement, header) = announcement_by(ben, covers);
            let announcement = coven_format::sequence::SnapshotAnnouncement {
                breaking_version,
                purpose,
                ..announcement
            };
            history.announcement_allowed(coven_merge::slot(1_000), &header, &announcement)
        };
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&before].breaking_version, 0);
    assert!(allowed(&ana, &ben, 0, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 2, Purpose::Ordinary).await, "no raise yet");
    assert!(!allowed(&ana, &ben, 2, Purpose::Reset).await, "no raise yet");
    assert!(allowed(&ana, &ben, 2, Purpose::Raise(2)).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Raise(2)).await);

    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = (group.reopen(ana).await, group.reopen(ben).await);
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    assert!(allowed(&ana, &ben, 2, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Ordinary).await);
    assert!(!allowed(&ana, &ben, 3, Purpose::Reset).await);
    let after = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&after].breaking_version, 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana makes Garden after her app reached breaking version 2. Her raise
/// covered only the audiences she read then, so nothing raises Garden: it
/// starts at the breaking version her creation entry records, and her Garden
/// snapshot at version 2 counts (§15.5, §16.3).
#[tokio::test]
async fn a_circle_made_after_its_makers_migration_counts_snapshots_at_its_base() {
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    let announced = ana.operations.snapshot(coven_merge::Audience::Circle(garden)).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&announced].breaking_version, 2);
    assert!(!history.state.schema.contains_key(&coven_merge::Audience::Circle(garden)));
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's app updates with a breaking migration while he reads only the
/// store, so his raise covers the store alone. Ana, still on the old app,
/// then adds him to Garden, which holds a row and nobody has raised. Every
/// device would refuse a Garden snapshot he announced, its breaking version
/// being above Garden's, so he asks for none while its history ages: he
/// snapshots the store and not Garden (§16.2, §16.3).
#[tokio::test]
async fn no_snapshot_is_taken_of_an_audience_not_raised_to_the_devices_migration() {
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    pin(&ana.database, "00000000-0000-4000-8000-000000000001", garden, "plant").await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    // Past grace, so Garden's history asks for coverage while it is unraised.
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.schema[&coven_merge::Audience::Store].number, 2);
    assert!(!state.schema.contains_key(&coven_merge::Audience::Circle(garden)));
    assert!(state.reads_circle(garden, &ben.identity.member()));
    // A circle with no part asks for no snapshot at any version.
    assert!(ben
        .database
        .audience_holds_parts(coven_merge::Audience::Circle(garden))
        .await
        .unwrap());
    let uploaded = |audience: coven_merge::Audience| {
        ben.storage.request_trace().into_iter().any(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Create(path)
            if path.snapshot_id().is_some_and(|snapshot| {
                snapshot.device == ben.device && snapshot.audience == audience
            }))
        })
    };
    assert!(uploaded(coven_merge::Audience::Store), "Ben snapshots the store");
    assert!(!uploaded(coven_merge::Audience::Circle(garden)), "Ben takes no snapshot of Garden");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// A refusal judges the stored snapshot, not one read of it (§19.1). Ben's
/// reload reads Ana's store snapshot with one byte changed on the way, in its
/// signed prefix or in its body: the prefix's kept bytes, or the body's
/// digest, disagree with a second read, so the reload fails as a read with
/// `Corrupted` and records no refusal, and his next reload loads it.
async fn a_byte_changed_on_the_way_is_read_again(prefix: bool) {
    use coven_storage::test_utils::{Faults, Garble};

    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    insert(&ana.database, "a", "in the snapshot").await;
    ana.retention.pass().await.unwrap();
    let slot = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.retention.pass().await.unwrap();
    let snapshot = ben.history.lock().await.history().announcements[&slot].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    // Whatever of the prefix Ben's pass kept goes, so the reload reads it.
    if let Some(kept) =
        coven_sync_base::object_input::ObjectInput::retained(ben.database(), &path).await.unwrap()
    {
        kept.discard().await.unwrap();
    }
    let at = if prefix { 0 } else { size - 1 };
    let garbled = [(path.clone(), Garble { at, reads: 1 })].into();
    group.storage.set_faults(Faults { garbled_reads: garbled, ..Faults::none() }).await;
    let failed = ben.sequence.reload_from_snapshot().await.unwrap_err();
    assert!(
        matches!(&failed, coven_sync_base::SyncError::Storage(error)
                if error.failure() == StorageFailure::Corrupted),
        "{failed:?}"
    );
    let pending = ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(
        pending
            .iter()
            .all(|record| !matches!(record.reason, coven_sync_base::PendingReason::Refused(_))),
        "{pending:?}"
    );
    ben.sequence.reload_from_snapshot().await.unwrap();
    assert_eq!(rows(&ben.database).await.len(), 1);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_byte_changed_on_the_way_is_read_again;
    a_snapshot_prefix_changed_on_the_way_is_read_again_not_refused(true);
    a_snapshot_body_changed_on_the_way_is_read_again_not_refused(false);
}

/// A snapshot's claim stays open when its slot create fails. The pass goes on
/// and writes the floor, which claims no slot, while the app's rename waits
/// with no record of its own, and lands in the pass that ends the claim
/// (§11.4).
#[tokio::test]
async fn an_open_claim_holds_back_other_sequence_work_and_no_more() {
    use coven_merge::Audience;
    use coven_sync_operations::{Request, SnapshotRequest};
    let group = RetentionGroup::new();
    let ana = group.created().await;
    insert(&ana.database, "published", "kept by snapshot").await;
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    let snapshot = ana
        .operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: Audience::Store,
                purpose: coven_format::sequence::Purpose::Ordinary,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    let rename = ana
        .operations
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    let next = ana.database.applied_slot().await.unwrap() + 1;
    let slot = ObjectPath::slot(group.store, next.try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(slot, (StorageFailure::Network, 500))].into(),
            ..Faults::none()
        })
        .await;
    let floor = ObjectPath::floor(group.store);
    assert!(group.storage.status(&floor).await.unwrap().is_none());
    // The second pass runs while the snapshot's backoff holds.
    for _ in 0..2 {
        ana.retention.pass().await.unwrap();
        let claim = ana.database.current_claim().await.unwrap().unwrap();
        assert_eq!(claim.work, coven_database::ClaimWork::Operation(snapshot));
        assert_eq!(
            ana.database.operation_pending::<coven_sync_base::PendingRecord>(rename).await.unwrap(),
            None
        );
    }
    assert!(group.storage.status(&floor).await.unwrap().is_some());

    group.storage.set_faults(Faults::none()).await;
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(120));
    ana.retention.pass().await.unwrap();
    assert!(matches!(
        ana.operations.outcome(rename).await,
        Some(coven_sync_base::ChangeOutcome::Landed(_))
    ));
    assert!(ana.database.current_claim().await.unwrap().is_none());
    ana.database.close().await.unwrap();
}

/// Ben's pass asks for a snapshot of Garden, and Ana deletes the circle while
/// its body uploads. The snapshot ends refused, and the pass goes on (§11.4).
#[tokio::test]
async fn work_a_pass_starts_that_ends_refused_leaves_the_pass_going() {
    use coven_format::admin::StoreChange;
    let group = RetentionGroup::new();
    let (ana, ben) = group.admitted().await;
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    ana.operations
        .administer(StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    // Enough to ask for Garden's first snapshot, sent without retention so
    // that the next pass asks for it.
    ben.database
        .write(move |sql| {
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001',?1,?2)",
                (garden.to_string(), "x".repeat(2 * 1024 * 1024)),
            )?;
            Ok(())
        })
        .await
        .unwrap();
    ben.operations.pass().await.unwrap();

    let (uploading, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), uploading, held)
        .await;
    let delete = async {
        observed.await.unwrap();
        ana.operations.administer(StoreChange::DeleteCircle { circle: garden }).await.unwrap();
        resume.send(()).unwrap();
    };
    let (passed, ()) = tokio::time::timeout(coven_foundation::clock::HANG_GUARD, async {
        tokio::join!(ben.retention.pass(), delete)
    })
    .await
    .unwrap();
    passed.unwrap();
    assert!(ben.database.operations().await.unwrap().is_empty());
    let created: Vec<_> = ben
        .storage
        .request_trace()
        .into_iter()
        .filter(|request| {
            matches!(request, coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_id().is_some())
        })
        .collect();
    let [coven_storage::test_utils::MemoryRequest::Create(body)] = &created[..] else {
        panic!("the pass asked for Garden's snapshot: {created:?}");
    };
    assert!(group.storage.status(body).await.unwrap().is_none(), "the refusal was undone");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}
