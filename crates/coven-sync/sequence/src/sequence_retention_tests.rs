use crate::test_support::retention::*;
use coven_foundation::clock::Clock;
use coven_storage::{
    test_utils::{Faults, MemoryRequest},
    ObjectPath, Storage,
};
use coven_sync_base::SyncError;

#[tokio::test]
async fn independent_sealings_of_the_same_floor_differ_and_both_authenticate() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    let session = ana.retention.history.lock().await;
    let mut sealed = Vec::new();
    for _ in 0..2 {
        let proposal = ana.retention.propose_floor(&session, &group.ring).await.unwrap().unwrap();
        let super::RetentionWork::Capture(capture) = &proposal else {
            panic!("expected a floor proposal");
        };
        let record = ana
            .database()
            .start_operation(coven_database::NewOperation {
                kind: "sequence-retention".into(),
                data: serde_json::to_vec(&proposal).unwrap(),
                started_by: "coven".into(),
                pauses_writes: false,
            })
            .await
            .unwrap();
        let artifact =
            ana.retention.capture_floor(capture, &group.ring, &ana.identity).await.unwrap();
        let body = ana
            .operations
            .artifact_file(&capture.name)
            .unwrap()
            .open_reader()
            .unwrap()
            .read_at(0, artifact.size as usize)
            .unwrap();
        sealed.push((
            capture.body_path(group.store, ana.retention.history.device),
            body,
            artifact.pointer.clone(),
        ));
        ana.retention.cleanup_floor(&artifact, None).await.unwrap();
        ana.database().finish_operation(record).await.unwrap();
    }
    assert_ne!(sealed[0].0, sealed[1].0, "each sealing takes a number of its own");
    assert_ne!(sealed[0].1, sealed[1].1);
    let path = ObjectPath::floor(group.store);
    let mut previous: Option<coven_sync_objects::floor_object::FloorObject> = None;
    let mut ring = group.ring.clone();
    for (body_path, body, pointer) in sealed {
        group.storage.create(&body_path, &body).await.unwrap();
        match &previous {
            Some(floor) => group.storage.replace(floor.object(), &pointer).await.unwrap(),
            None => {
                group.storage.create(&path, &pointer).await.unwrap();
            }
        }
        let floor = coven_sync_objects::floor_object::FloorObject::read(
            ana.database(),
            &group.storage,
            &path,
            None,
            &mut ring,
            &ana.identity,
        )
        .await
        .unwrap()
        .unwrap();
        floor.authenticate(&session.history()).unwrap();
        if let Some(previous) = &previous {
            assert_eq!(floor.header, previous.header);
            assert_eq!(floor.announcements, previous.announcements);
            assert_eq!(floor.copies, previous.copies);
        }
        previous = Some(floor);
    }
    drop(session);
    ana.database().close().await.unwrap();
}

#[tokio::test]
async fn retention_does_not_wait_for_an_absent_device_and_returning_loads_the_floor() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.retention.history.database, "published", "kept by snapshot").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.retention.history.database.applied_slot().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retention.pass().await.unwrap();
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, covered.try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some());
    insert(&ben.retention.history.database, "offline", "original queue").await;
    ben.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(
        rows(&ana.retention.history.database).await,
        rows(&ben.retention.history.database).await
    );
    assert_eq!(rows(&ben.retention.history.database).await.len(), 2);
    ana.retention.history.database.close().await.unwrap();
    ben.retention.history.database.close().await.unwrap();
}

#[tokio::test]
async fn a_lost_floor_reply_deletes_nothing_until_the_floor_is_observed() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.retention.history.database, "published", "retained").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.retention.history.database.applied_slot().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.storage
        .set_faults(Faults {
            lose_reply_at: [ObjectPath::floor(group.store)].into(),
            ..Faults::none()
        })
        .await;
    // Retention alone, so the lost reply is the floor's: a whole pass would
    // first take a snapshot of the slots grace has now passed.
    let mut session = ana.retention.history.lock().await;
    ana.retention
        .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
        .await
        .unwrap();
    drop(session);
    assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some());
    let path = ObjectPath::slot(group.store, covered.try_into().unwrap());
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert!(ana
        .retention
        .history
        .database
        .operations()
        .await
        .unwrap()
        .iter()
        .any(|record| record.kind == "sequence-retention"));
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(5));
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_none());
    assert!(ana
        .retention
        .history
        .database
        .operations()
        .await
        .unwrap()
        .iter()
        .all(super::is_live_body));
    ana.retention.history.database.close().await.unwrap();
}

/// Ana's floor write lands but its reply is lost. Before her retention
/// resumes, Ben announces a newer snapshot and writes a floor naming it, past
/// the slots Ana has applied. Ana reads forward to that floor's `at` before
/// checking it, accepts it, and its `first` authorizes her deletions (§16.4,
/// §16.6).
#[tokio::test]
async fn a_lost_floor_reply_accepts_a_newer_floor_written_past_the_applied_slots() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.retention.history.database, "published", "retained").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.retention.history.database.applied_slot().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.storage
        .set_faults(Faults {
            lose_reply_at: [ObjectPath::floor(group.store)].into(),
            ..Faults::none()
        })
        .await;
    // Retention alone, so the lost reply is the floor's.
    let mut session = ana.retention.history.lock().await;
    ana.retention
        .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
        .await
        .unwrap();
    drop(session);
    ana.storage.set_faults(Faults::none()).await;
    let path = ObjectPath::slot(group.store, covered.try_into().unwrap());
    assert!(group.storage.status(&path).await.unwrap().is_some());
    ben.retention.pass().await.unwrap();
    ben.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.retention.pass().await.unwrap();
    let applied = ana.retention.history.database.applied_slot().await.unwrap();
    assert!(ben.stored_floor().await.header.at > applied);
    // Retention alone again, once its retry is due, as in a pass whose read
    // forward came before Ben's floor.
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(5));
    let mut session = ana.retention.history.lock().await;
    ana.retention
        .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
        .await
        .unwrap();
    drop(session);
    let pending =
        ana.retention.history.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(pending.is_empty(), "{pending:?}");
    assert!(group.storage.status(&path).await.unwrap().is_none());
    assert!(ana.retention.history.database.operations().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.retention.history.database.close().await.unwrap();
    }
}

/// Ana's floor write lands but its reply is lost. Before her retention
/// resumes, Ben writes past her slots, snapshots them and, once that snapshot
/// has passed grace, writes a floor whose first kept slot has passed the slot
/// after Ana's, deleting the slots between. Ana's confirm needs none of them:
/// it starts from that floor's store snapshot, checks the floor against the
/// history there, and deletes below its first kept slot (§16.6,
/// `RetentionConfirm.landed_confirms`, `FloorCheck.check_from_floor`).
#[tokio::test]
async fn a_lost_floor_reply_confirms_a_floor_moved_past_the_applied_slots() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.retention.history.database, "published", "retained").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.retention.history.database.applied_slot().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let grace = coven_sync_base::GRACE;
    let second = std::time::Duration::from_secs(1);
    group.clock.set(std::time::UNIX_EPOCH + grace + second);
    ana.storage
        .set_faults(Faults {
            lose_reply_at: [ObjectPath::floor(group.store)].into(),
            ..Faults::none()
        })
        .await;
    // Retention alone, so the lost reply is the floor's.
    let mut session = ana.retention.history.lock().await;
    ana.retention
        .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
        .await
        .unwrap();
    drop(session);
    ana.storage.set_faults(Faults::none()).await;
    let own = ana.stored_floor().await;
    let applied = ana.retention.history.database.applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, covered.try_into().unwrap());
    assert!(group.storage.status(&path).await.unwrap().is_some());

    ben.retention.pass().await.unwrap();
    for id in ["after", "her floor"] {
        insert(&ben.retention.history.database, id, "written by ben").await;
        ben.retention.pass().await.unwrap();
    }
    ben.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + grace * 2 + second * 3);
    ben.retention.pass().await.unwrap();
    let moved = ben.stored_floor().await;
    assert_ne!(moved.object(), own.object());
    assert!(moved.header.first.get() > applied + 1, "{:?} after {applied}", moved.header);
    let next = ObjectPath::slot(group.store, (applied + 1).try_into().unwrap());
    assert!(group.storage.status(&next).await.unwrap().is_none(), "Ben deleted the slots between");

    // Retention alone again, as in a pass whose read forward came before
    // Ben's floor.
    let mut session = ana.retention.history.lock().await;
    ana.retention
        .retain_sequence(&mut session, &mut group.ring.clone(), &ana.identity)
        .await
        .unwrap();
    drop(session);
    let pending =
        ana.retention.history.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert!(pending.is_empty(), "{pending:?}");
    assert!(ana.retention.history.database.operations().await.unwrap().is_empty());
    for slot in 1..moved.header.first.get() {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        assert!(group.storage.status(&path).await.unwrap().is_none(), "slot {slot} kept");
    }
    assert!(
        ana.retention.history.database.applied_slot().await.unwrap()
            >= moved.header.first.get() - 1
    );
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(
        rows(&ana.retention.history.database).await,
        rows(&ben.retention.history.database).await
    );
    assert_eq!(rows(&ana.retention.history.database).await.len(), 3);
    for device in [&ana, &ben] {
        device.retention.history.database.close().await.unwrap();
    }
}

/// The floor a quiet pass reads back unchanged was authenticated when it was
/// first read; checking it again decodes its copies and announcements.
#[tokio::test]
async fn a_quiet_pass_under_an_unchanged_floor_decodes_nothing() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.retention.history.database, "kept", "in the snapshot").await;
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some());
    assert_idle_work(&ana).await;
    ana.database().close().await.unwrap();
}

#[tokio::test]
async fn superseded_snapshots_wait_for_replacement_grace_and_floor_release() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let first = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let old = ana.retention.history.lock().await.history().announcements[&first].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &old).unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(
        group.storage.status(&path).await.unwrap().is_none(),
        "superseded snapshot survives floor release"
    );
    let count = ana.storage.request_count();
    ana.retention.pass().await.unwrap();
    assert_eq!(ana.storage.request_count() - count, 2);
    ana.retention.history.database.close().await.unwrap();
}

// §16.6 and E6: failed superseded-body deletion remains journaled and retryable.
#[tokio::test]
async fn a_failed_snapshot_deletion_resumes_its_recorded_body_after_reopening() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let first = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    let old = ana.retention.history.lock().await.history().announcements[&first].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &old).unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.storage
        .set_faults(Faults {
            delete_failures: [(path.clone(), coven_storage::StorageFailure::PermissionDenied)]
                .into(),
            ..Faults::none()
        })
        .await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let records = ana.database().operations().await.unwrap();
    let operation = records
        .iter()
        .find(|record| record.kind == "sequence-retention" && !super::is_live_body(record))
        .expect("failed snapshot deletion must retain its journal")
        .id;
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        pending.reason,
        coven_sync_base::PendingReason::Storage {
            failure: coven_storage::StorageFailure::PermissionDenied,
            ..
        }
    ));
    assert!(ana.storage.status(&path).await.unwrap().is_some());
    let ana = group.reopen(ana).await;
    ana.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(operation).await.unwrap();
    assert!(ana.storage.status(&path).await.unwrap().is_none());
    // Its announcement was forgotten, so no absence is kept for its body
    // (§16.8).
    assert!(!ana.retention.history.lock().await.history().announcements.contains_key(&first));
    assert!(!ana.database().snapshot_absent(old).await.unwrap());
    assert!(ana.database().operation(operation).await.unwrap().is_none());
    assert!(ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(operation)
        .await
        .unwrap()
        .is_none());
    ana.database().close().await.unwrap();
}

/// OneDrive can refuse every writer of one floor race while the floor stays
/// unchanged. The refusal is the pass's ordinary conflict outcome: it rereads
/// the floor, deletes nothing, and a later pass publishes the floor again.
#[tokio::test]
async fn a_refused_floor_replacement_with_the_floor_unchanged_advances_on_a_later_pass() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let floor_path = ObjectPath::floor(group.store);
    let grace = |extra| {
        std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(extra)
    };
    insert(&ana.retention.history.database, "first", "under the first floor").await;
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group.clock.set(grace(1));
    ana.retention.pass().await.unwrap();
    let first_floor = group.storage.status(&floor_path).await.unwrap().unwrap();

    insert(&ana.retention.history.database, "second", "under the second floor").await;
    ana.retention.pass().await.unwrap();
    let covered = ana.retention.history.database.applied_slot().await.unwrap();
    let covered = ObjectPath::slot(group.store, covered.try_into().unwrap());
    ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
    group.clock.set(grace(2) + coven_sync_base::GRACE);
    ana.storage.set_faults(Faults { refuse_replacements: 1, ..Faults::none() }).await;
    let traced = ana.storage.request_trace().len();
    let status = ana.retention.pass().await.unwrap();
    assert!(matches!(status, coven_sync_base::SequenceStatus::Synced { .. }));
    let trace = ana.storage.request_trace().split_off(traced);
    let refused = trace
        .iter()
        .position(|request| *request == MemoryRequest::Replace(floor_path.clone()))
        .expect("the pass attempts the floor replacement");
    assert!(
        trace[refused..]
            .iter()
            .any(|request| *request == MemoryRequest::Read(floor_path.clone(), None)),
        "the refusal rereads the floor"
    );
    assert_eq!(group.storage.status(&floor_path).await.unwrap().unwrap(), first_floor);
    // The refused write deleted the body it had uploaded; the first floor's
    // body stays.
    let own = coven_storage::ObjectPrefix::device_floors(group.store, ana.retention.history.device);
    assert_eq!(group.storage.list(&own).await.unwrap().len(), 1);
    assert_eq!(
        ana.retention.history.lock().await.floor().as_ref().map(|floor| floor.object().clone()),
        Some(first_floor.clone())
    );
    assert!(group.storage.status(&covered).await.unwrap().is_some());
    assert!(ana
        .retention
        .history
        .database
        .operations()
        .await
        .unwrap()
        .iter()
        .all(super::is_live_body));

    // The refused pass also published a growth snapshot; the next floor
    // names it once it passes grace.
    group.clock.set(grace(3) + coven_sync_base::GRACE + coven_sync_base::GRACE);
    ana.retention.pass().await.unwrap();
    let second_floor = group.storage.status(&floor_path).await.unwrap().unwrap();
    assert_ne!(second_floor, first_floor);
    assert!(group.storage.status(&covered).await.unwrap().is_none());
    assert!(ana
        .retention
        .history
        .database
        .operations()
        .await
        .unwrap()
        .iter()
        .all(super::is_live_body));
    assert_eq!(rows(&ana.retention.history.database).await.len(), 2);
    ana.retention.history.database.close().await.unwrap();
}

/// Each floor write deletes only the slots between the previous floor's
/// `first` and its own. The slots below the previous `first` were that
/// floor's deletions; sending them again would grow with every floor.
#[tokio::test]
async fn a_floor_advance_deletes_only_the_slots_the_previous_floor_kept() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let mut firsts = vec![1];
    for (index, id) in ["first", "second"].into_iter().enumerate() {
        insert(ana.database(), id, "retained in the snapshot").await;
        ana.retention.pass().await.unwrap();
        let announced = ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
        let first =
            ana.retention.history.lock().await.history().announcements[&announced].covers + 1;
        group.clock.set(
            std::time::UNIX_EPOCH
                + (coven_sync_base::GRACE + std::time::Duration::from_secs(1)) * (index as u32 + 1),
        );
        let traced = ana.storage.request_trace().len();
        ana.retention.pass().await.unwrap();
        let deleted: Vec<_> = ana
            .storage
            .request_trace()
            .split_off(traced)
            .into_iter()
            .filter_map(|request| match request {
                MemoryRequest::Delete(path) => path.slot_number(),
                _ => None,
            })
            .map(|slot| slot.get())
            .collect();
        let previous = *firsts.last().unwrap();
        assert_eq!(deleted, (previous..first).collect::<Vec<_>>());
        firsts.push(first);
    }
    assert!(firsts[2] > firsts[1] && firsts[1] > 1);
    ana.database().close().await.unwrap();
}

/// Storage refuses to delete slot 1. The floor that moved `first` past it
/// keeps that deletion journaled and reports it, and the next floor doesn't
/// wait for it: it moves `first` on and deletes the slots it adds. Once
/// storage allows it, retrying the kept deletion removes slot 1 (§16.6).
#[tokio::test]
async fn a_failed_slot_deletion_stays_journaled_and_the_next_floor_does_not_wait() {
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let refused = ObjectPath::slot(group.store, 1.try_into().unwrap());
    ana.storage
        .set_faults(Faults {
            delete_failures: [(refused.clone(), coven_storage::StorageFailure::PermissionDenied)]
                .into(),
            ..Faults::none()
        })
        .await;
    let mut firsts = Vec::new();
    for (index, id) in ["first", "second"].into_iter().enumerate() {
        insert(ana.database(), id, "retained in the snapshot").await;
        ana.retention.pass().await.unwrap();
        ana.operations.snapshot(coven_merge::Audience::Store).await.unwrap();
        group.clock.set(
            std::time::UNIX_EPOCH
                + (coven_sync_base::GRACE + std::time::Duration::from_secs(1)) * (index as u32 + 1),
        );
        ana.retention.pass().await.unwrap();
        firsts.push(ana.stored_floor().await.header.first.get());
    }
    assert!(firsts[1] > firsts[0] && firsts[0] > 1);
    let retention: Vec<_> = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .filter(|record| record.kind == "sequence-retention" && !super::is_live_body(record))
        .collect();
    let [kept] = retention.as_slice() else {
        panic!("only the failed deletion stays journaled: {retention:?}");
    };
    let pending = ana
        .database()
        .operation_pending::<coven_sync_base::PendingRecord>(kept.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            pending.reason,
            coven_sync_base::PendingReason::Storage {
                failure: coven_storage::StorageFailure::PermissionDenied,
                ..
            }
        ),
        "{pending:?}"
    );
    assert!(group.storage.status(&refused).await.unwrap().is_some());
    for slot in firsts[0]..firsts[1] {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        assert!(group.storage.status(&path).await.unwrap().is_none(), "slot {slot}");
    }
    ana.storage.set_faults(Faults::none()).await;
    ana.retention.retry_pending_operation(kept.id).await.unwrap();
    for slot in 1..firsts[1] {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        assert!(group.storage.status(&path).await.unwrap().is_none(), "slot {slot}");
    }
    assert!(ana.database().operation(kept.id).await.unwrap().is_none());
    ana.database().close().await.unwrap();
}

/// A floor names an introduced circle only once it has a part or a snapshot:
/// idle with neither it needs no coverage; with a part and no snapshot it
/// holds the floor back; covered it is named (§16.4).
async fn circle_coverage(compare: bool) -> Vec<coven_sync_base::test_support::LeanCase> {
    use coven_merge::Audience;
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let circle = ana.operations.create_circle("Gifts").await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    let mut circle_covers = None;
    let mut cases = Vec::new();
    for (phase, expected) in [("idle", true), ("part", false), ("covered", true)] {
        match phase {
            "part" => {
                pin(ana.database(), "00000000-0000-4000-8000-000000000001", circle, "a part").await;
                ana.retention.pass().await.unwrap();
            }
            "covered" => {
                let slot = ana.operations.snapshot(Audience::Circle(circle)).await.unwrap();
                circle_covers =
                    Some(ana.retention.history.lock().await.history().announcements[&slot].covers);
            }
            _ => (),
        }
        group.clock.set(
            std::time::UNIX_EPOCH
                + coven_sync_base::GRACE * if phase == "covered" { 2 } else { 1 }
                + std::time::Duration::from_secs(if phase == "covered" { 2 } else { 1 }),
        );
        let session = ana.retention.history.lock().await;
        // Her passes after grace snapshot the store again; the newest one is
        // past grace by the time of the last phase.
        let store_covers = session
            .history()
            .announcements
            .values()
            .filter(|announced| announced.snapshot.audience == Audience::Store)
            .map(|announced| announced.covers)
            .max()
            .unwrap();
        let proposal = ana.retention.propose_floor(&session, &group.ring).await.unwrap();
        let first = proposal.map(|proposal| match proposal {
            super::RetentionWork::Capture(capture) => capture.first.get(),
            _ => panic!("expected floor"),
        });
        assert_eq!(first.is_some(), expected, "{phase}");
        if compare {
            let input = serde_json::json!({"kind":"floor","audiences":[
                {"parts":true,"announced":true,"coverage":store_covers},
                {"parts":phase != "idle","announced":phase == "covered","coverage":circle_covers}]});
            cases.push(coven_sync_base::test_support::LeanCase {
                label: phase.to_string(),
                ..coven_sync_base::test_support::LeanCase::new(input, serde_json::json!(first))
            });
        }
    }
    ana.database().close().await.unwrap();
    cases
}

#[tokio::test]
async fn a_circle_needs_floor_coverage_once_it_has_a_part() {
    circle_coverage(false).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_audience_coverage_matches_lean() {
    coven_sync_base::test_support::assert_lean_agrees(circle_coverage(true).await);
}

async fn daily_snapshots(compare: bool) -> Vec<coven_sync_base::test_support::LeanCase> {
    use coven_merge::Audience;
    use serde_json::json;
    use std::time::{Duration, UNIX_EPOCH};
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let mut published = Vec::new();
    // Each announcement's provider upper-bound publication time, for the
    // model. Read once its slot is stored: retention deletes the slot once
    // `first` passes it, and the slot's input record with it.
    let mut published_at = Vec::new();
    let mut cases = Vec::new();
    let day_seconds = 24 * 60 * 60;
    for day in 0..14usize {
        let announced_at = day as u64 * day_seconds;
        let now = announced_at + 1;
        group.clock.set(UNIX_EPOCH + Duration::from_secs(announced_at));
        let slot = ana.operations.snapshot(Audience::Store).await.unwrap();
        if compare {
            let object = ana
                .operations
                .immutable_metadata(&ObjectPath::slot(group.store, slot.get().try_into().unwrap()))
                .await
                .unwrap();
            published_at.push(object.stored_at.elapsed_since_epoch() + object.time_resolution);
        }
        group.clock.set(UNIX_EPOCH + Duration::from_secs(now));
        let mut session = ana.retention.history.lock().await;
        let announcement = session.history().announcements[&slot].clone();
        published.push((slot, announcement.covers, announcement.snapshot));
        let current = session.floor().map_or(1, |floor| floor.header.first.get());
        let proposal = ana.retention.propose_floor(&session, &group.ring).await.unwrap();
        let Some(super::RetentionWork::Capture(capture)) = proposal else {
            panic!("day {day}: a new snapshot must be named at once");
        };
        // The floor names today's snapshot; `first` follows the one announced
        // seven days ago, the newest past grace.
        assert_eq!(capture.announcements, vec![slot], "day {day}");
        let expected = if day >= 7 { published[day - 7].1 + 1 } else { 1 };
        assert_eq!(capture.first.get(), expected, "day {day}");
        if compare {
            // The model chooses among the announcements Ana keeps: one she
            // forgot is below `first`, which the model never reads (§16.8).
            let mut snapshots = Vec::new();
            for ((slot, covers, _), latest) in published
                .iter()
                .zip(&published_at)
                .rev()
                .filter(|((slot, _, _), _)| session.history().announcements.contains_key(slot))
            {
                snapshots.push(
                    json!({"slot":slot.get(),"covers":covers,"announced_at":latest.as_nanos(),
                    "usable":session.history().usable(&session.history().announcements[slot])}),
                );
            }
            let input = json!({"kind":"retention","snapshots":snapshots,"first":current,
                "grace":coven_sync_base::GRACE.as_nanos(),"time":Duration::from_secs(now).as_nanos()});
            cases.push(coven_sync_base::test_support::LeanCase::new(
                input,
                json!({"named":{"slot":slot.get(),"covers":announcement.covers},"first":capture.first.get()}),
            ));
        }
        let mut ring = group.ring.clone();
        ana.retention.retain_sequence(&mut session, &mut ring, &ana.identity).await.unwrap();
        ana.retention.retain_snapshots(&mut session, &mut ring, &ana.identity).await.unwrap();
        if day >= 7 {
            let covered = published[day - 7].1;
            assert!(group
                .storage
                .status(&ObjectPath::slot(group.store, covered.try_into().unwrap()))
                .await
                .unwrap()
                .is_none());
        }
        for (index, (_, _, snapshot)) in published.iter().enumerate() {
            let body = coven_sync_objects::snapshot_object::path(group.store, snapshot).unwrap();
            assert_eq!(
                group.storage.status(&body).await.unwrap().is_some(),
                index + 7 >= day,
                "day {day}, snapshot {index}: keep bodies until a replacement passes grace"
            );
        }
    }
    ana.database().close().await.unwrap();
    cases
}

#[tokio::test]
async fn daily_snapshots_are_named_at_once_and_advance_first_after_grace() {
    daily_snapshots(false).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_daily_retention_matches_lean() {
    coven_sync_base::test_support::assert_lean_agrees(daily_snapshots(true).await);
}

/// Ana's phone snapshots the store, and the phone's next pass writes a floor
/// naming it. Ben's phone then snapshots the store, and grace passes before
/// anyone writes a floor again. Ana's laptop removes her phone, which is now
/// gone for good, so the laptop deletes the phone's snapshots for it (§16.6).
/// Ben's snapshot has passed grace and covers more, yet the phone's stays
/// while the floor names it. Once the laptop's next floor names Ben's, the
/// phone's goes.
#[tokio::test]
async fn a_gone_devices_snapshot_the_floor_names_stays_until_the_floor_moves_on() {
    use coven_merge::Audience;
    let group = RetentionGroup::new();
    let phone = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&phone).await;
    group.admit(&phone, &ben).await;
    let laptop = group.laptop(&phone).await;
    let announced = phone.operations.snapshot(Audience::Store).await.unwrap();
    phone.retention.pass().await.unwrap();
    let floor = coven_sync_objects::floor_object::FloorObject::read(
        phone.database(),
        &group.storage,
        &ObjectPath::floor(group.store),
        None,
        &mut group.ring.clone(),
        &phone.identity,
    )
    .await
    .unwrap()
    .expect("the phone's pass writes a floor");
    assert_eq!(floor.header.snapshots, [announced]);
    let id =
        phone.retention.history.lock().await.history().announcements[&announced].snapshot.clone();
    let body = coven_sync_objects::snapshot_object::path(group.store, &id).unwrap();
    ben.retention.pass().await.unwrap();
    ben.operations.snapshot(Audience::Store).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    laptop
        .operations
        .administer(coven_format::admin::StoreChange::RemoveDevice {
            device: phone.retention.history.device,
        })
        .await
        .unwrap();
    // Snapshot deletion alone, so the floor still names the phone's: a whole
    // pass would first write a floor naming Ben's.
    let mut session = laptop.retention.history.lock().await;
    assert!(session.history().gone_for_good(phone.retention.history.device).is_some());
    laptop
        .retention
        .retain_snapshots(&mut session, &mut group.ring.clone(), &laptop.identity)
        .await
        .unwrap();
    drop(session);
    assert!(group.storage.status(&body).await.unwrap().is_some(), "the floor names it");
    laptop.retention.pass().await.unwrap();
    assert!(
        group.storage.status(&body).await.unwrap().is_none(),
        "a floor naming Ben's snapshot releases the gone phone's"
    );
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// Ana's phone uploaded a store snapshot it never announced, as a raise it
/// was preparing when it was removed leaves one: no announcement can name it
/// now, and the phone will never run the preparation's undo. Ana's laptop
/// removes the phone. Ben's member is neither the phone's nor the store
/// owner, so his phone leaves the phone's snapshots alone. The laptop is
/// responsible for the phone's files, so it lists the phone's snapshot
/// folders once and deletes the body; the phone's announced snapshot, which
/// the floor names, stays (§16.6).
#[tokio::test]
async fn a_gone_devices_unannounced_snapshot_is_deleted_by_the_device_responsible_for_it() {
    use coven_merge::Audience;
    let group = RetentionGroup::new();
    let phone = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&phone).await;
    group.admit(&phone, &ben).await;
    let laptop = group.laptop(&phone).await;
    let announced = phone.operations.snapshot(Audience::Store).await.unwrap();
    phone.retention.pass().await.unwrap();
    let id =
        phone.retention.history.lock().await.history().announcements[&announced].snapshot.clone();
    let named = coven_sync_objects::snapshot_object::path(group.store, &id).unwrap();
    let abandoned = ObjectPath::snapshot(
        group.store,
        Audience::Store,
        phone.retention.history.device,
        std::num::NonZeroU64::new(id.number + 1).unwrap(),
    );
    group.storage.plant(&abandoned, b"a preparation's body").await.unwrap();
    laptop
        .operations
        .administer(coven_format::admin::StoreChange::RemoveDevice {
            device: phone.retention.history.device,
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    assert!(group.storage.status(&abandoned).await.unwrap().is_some(), "not Ben's to delete");
    laptop.retention.pass().await.unwrap();
    assert!(group.storage.status(&abandoned).await.unwrap().is_none());
    assert!(group.storage.status(&named).await.unwrap().is_some(), "the floor names it");
    let folder = coven_storage::ObjectPrefix::device_snapshots(
        group.store,
        Audience::Store,
        phone.retention.history.device,
    );
    let listings = |device: &RetentionDevice| {
        device
            .storage
            .request_trace()
            .iter()
            .filter(|request| matches!(request, MemoryRequest::List(listed) if *listed == folder))
            .count()
    };
    assert_eq!(listings(&ben), 0);
    assert_eq!(listings(&laptop), 1);
    laptop.retention.pass().await.unwrap();
    assert_eq!(listings(&laptop), 1, "the laptop lists the gone phone's folders once");
    for device in [&phone, &ben, &laptop] {
        device.database().close().await.unwrap();
    }
}

/// A claim's session left at a slot the sequence has filled can never
/// publish, whoever began it, and nothing would ever end it. The pass that
/// writes a floor ends every session at a slot it has applied; one at a slot
/// past them stays (§16.6, §17.10).
#[tokio::test]
async fn a_floor_write_ends_the_sessions_left_at_applied_slots() {
    use coven_merge::Audience;
    let group = RetentionGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let through = ana.retention.history.lock().await.through();
    let slot = |number| ObjectPath::slot(group.store, std::num::NonZeroU64::new(number).unwrap());
    let other = group.storage.with_device(coven_foundation::id_source::DeviceId(99));
    // A claim racing Ana's next one, at a slot the sequence fills next.
    other.started_upload(&slot(through + 1)).await.unwrap();
    other.started_upload(&slot(through + 5)).await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(ana.retention.history.lock().await.through() > through);
    assert!(
        group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some(),
        "the pass writes a floor"
    );
    let left: Vec<_> =
        group.storage.unfinished_uploads().await.into_iter().map(|(_, path)| path).collect();
    assert_eq!(left, [slot(through + 5)]);
    ana.database().close().await.unwrap();
}

/// Ana's large note goes up in parts as the claim of the next slot, and the
/// reply to its first part's start is lost: the claim's recording marks a plan
/// that never names the upload the start began. On a profile that completes
/// in place nothing tells that upload from another claimant's, so the next
/// pass reads the slot, finds it empty and starts a fresh session there; the
/// claim lands. The upload the lost reply began can never publish, and the
/// pass that writes the next floor ends it with the other sessions at applied
/// slots (§17.9, §17.10, Appendix E.10).
#[tokio::test]
async fn a_claim_whose_start_reply_was_lost_starts_fresh_and_its_stray_is_ended() {
    use coven_merge::Audience;
    let mut group = RetentionGroup::new();
    group.storage = coven_storage::test_utils::MemoryStorage::builder()
        .clock(group.clock.clone())
        .transfer_limits(256, 128)
        .build()
        .unwrap();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let slot = ana.database().applied_slot().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
    let title: &'static str = Box::leak("x".repeat(1000).into_boxed_str());
    insert(ana.database(), "big", title).await;

    ana.storage.set_faults(Faults { lose_initiation_reply: true, ..Faults::none() }).await;
    let lost = ana.retention.pass().await.unwrap_err();
    assert!(
        matches!(&lost, SyncError::Storage(error)
            if error.failure() == coven_storage::StorageFailure::Network),
        "{lost:?}"
    );
    assert_eq!(group.storage.unfinished_uploads().await.len(), 1, "the stray");
    assert!(group.storage.status(&path).await.unwrap().is_none());

    group.clock.set(group.clock.now() + std::time::Duration::from_secs(600));
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&path).await.unwrap().is_some());
    assert_eq!(ana.database().applied_slot().await.unwrap(), slot);
    assert_eq!(rows(ana.database()).await, [("big".into(), title.into())]);
    assert_eq!(group.storage.unfinished_uploads().await.len(), 1, "the stray stays until a floor");

    ana.operations.snapshot(Audience::Store).await.unwrap();
    ana.retention.pass().await.unwrap();
    assert!(group.storage.status(&ObjectPath::floor(group.store)).await.unwrap().is_some());
    assert!(group.storage.unfinished_uploads().await.is_empty(), "the floor write ended it");
    ana.database().close().await.unwrap();
}
