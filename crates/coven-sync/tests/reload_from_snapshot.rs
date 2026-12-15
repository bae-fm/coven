//! The app's reload loads the newest snapshot, keeps waiting writes, resumes
//! its selection after a failure, and refuses a damaged body (§16.2, §16.5,
//! §19.1, §19.2).
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, Storage, StorageFailure};
use coven_sync::test_support::group::*;
use coven_sync_base::DamagedObject;
use coven_sync_base::PendingRecord;
use coven_sync_base::Refusal;
use coven_sync_base::SyncError;

#[tokio::test]
async fn loading_a_snapshot_checks_its_announced_digest_before_its_signature() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let slot = ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let history = ben.history().await;
    let announcement = &history.announcements[&slot];
    let path =
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    group.storage.corrupt_byte(&path, size as usize - 1).await.unwrap();
    let snapshot = coven_sync_objects::snapshot_object::SnapshotObject::read_prefix(
        &ben.database(),
        &ben.storage,
        &path,
    )
    .await
    .unwrap();
    let ring = ben.ring();
    // The signature's last byte changed: every chunk still opens, and the
    // body is refused for its digest before its signature is checked.
    let result = snapshot.read_body(&ben.storage, &ring, announcement, None, None).await.map(drop);
    assert!(
        matches!(
            result,
            Err(SyncError::Damaged(DamagedObject { failure: Refusal::WrongIdentity { .. }, .. }))
        ),
        "{result:?}"
    );
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn an_app_reload_rebuilds_from_the_newest_snapshot_and_keeps_waiting_writes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.database(), "a", "in the snapshot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    insert(&ana.database(), "b", "after the snapshot").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    insert(&ben.database(), "c", "waiting on Ben").await;
    let through = ben.database().applied_slot().await.unwrap();
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), through);
    assert_eq!(rows(&ben.database()).await.len(), 3);
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.database()).await, rows(&ben.database()).await);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

/// Ana's write is claimed and the reply is lost. A reload at the app's
/// request settles that claim first: no second slot is taken, the write
/// leaves the queue, and the reload keeps its row (§19.2).
#[tokio::test]
async fn a_reload_settles_a_claim_in_flight_first() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    insert(&ana.database(), "a", "in the snapshot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    insert(&ana.database(), "b", "claimed").await;
    ana.storage.set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
    assert!(matches!(ana.sync.pass().await, Err(SyncError::Storage(_))));
    assert!(ana.database().current_claim().await.unwrap().is_some());
    let applied = ana.database().applied_slot().await.unwrap();

    ana.sync.sequence().reload_from_snapshot().await.unwrap();
    assert!(ana.database().current_claim().await.unwrap().is_none());
    assert!(ana.database().test_queued_writes().await.unwrap().is_empty());
    let applied_after = ana.database().applied_slot().await.unwrap();
    assert!(applied_after > applied);
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, (applied_after + 1).try_into().unwrap()))
        .await
        .unwrap()
        .is_none());
    assert_eq!(rows(&ana.database()).await.len(), 2);
    ana.database().close().await.unwrap();
}

// §16.5 and E6: an explicit reload resumes its original selection and target.
#[tokio::test]
async fn a_reload_reopens_with_its_selected_snapshot_and_target() {
    for background in [false, true] {
        let group = Group::new();
        let ana = group.device(1).await;
        let ben = group.device(2).await;
        group.create(&ana).await;
        group.admit(&ana, &ben).await;
        insert(&ana.database(), "a", "original snapshot").await;
        ana.sync.pass().await.unwrap();
        let first = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ben.sync.pass().await.unwrap();
        let target = ben.database().applied_slot().await.unwrap();
        let original = ben.history().await.announcements[&first].snapshot.clone();
        let path = coven_sync_objects::snapshot_object::path(group.store, &original).unwrap();
        ben.storage
            .set_faults(Faults {
                read_failures: [(path, StorageFailure::PermissionDenied)].into(),
                ..Faults::none()
            })
            .await;
        assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
        let operation = ben
            .database()
            .operations()
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.kind == "sequence-reload")
            .expect("a failed explicit reload retains its selection")
            .id;
        assert!(ben
            .database()
            .operation_pending::<PendingRecord>(operation)
            .await
            .unwrap()
            .is_some());
        insert(&ben.database(), "local", "waiting throughout reload").await;
        ben.storage.set_faults(Faults::none()).await;
        insert(&ana.database(), "later", "outside the fixed target").await;
        ana.sync.pass().await.unwrap();
        let newest = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        let newest = ana.history().await.announcements[&newest].snapshot.clone();
        let newest_path = coven_sync_objects::snapshot_object::path(group.store, &newest).unwrap();
        let ben = group.reopen(ben).await;
        let mut failures =
            std::collections::BTreeMap::from([(newest_path, StorageFailure::PermissionDenied)]);
        if background {
            failures.insert(
                ObjectPath::slot(group.store, (target + 1).try_into().unwrap()),
                StorageFailure::Network,
            );
        }
        ben.storage.set_faults(Faults { read_failures: failures, ..Faults::none() }).await;
        if background {
            assert!(ben.retry_pending_operation(operation).await.is_err());
        } else {
            ben.sync.sequence().reload_from_snapshot().await.unwrap();
        }
        assert_eq!(ben.database().applied_slot().await.unwrap(), target);
        assert_eq!(
            rows(ben.database()).await,
            [
                ("a".into(), "original snapshot".into()),
                ("local".into(), "waiting throughout reload".into()),
            ]
        );
        assert!(ben.database().operation(operation).await.unwrap().is_none());
        ana.database().close().await.unwrap();
        ben.database().close().await.unwrap();
    }
}

// §16.5: authenticating a later floor must not apply its membership to the fixed target.
#[tokio::test]
async fn a_reload_keeps_its_selected_audiences_when_a_later_floor_records_departure() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    pin(ana.database(), PIN_1, circle, "snapshot").await;
    ana.sync.pass().await.unwrap();
    let first = ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    pin(ana.database(), PIN_2, circle, "retained slot").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let target = ben.database().applied_slot().await.unwrap();
    let selected = ben.history().await.announcements[&first].clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &selected.snapshot).unwrap();
    ben.storage
        .set_faults(Faults {
            read_failures: [(path.clone(), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(ben.sync.sequence().reload_from_snapshot().await.is_err());
    ben.storage.set_faults(Faults::none()).await;
    ana.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.sync.pass().await.unwrap();
    let floor = ana.stored_floor().await;
    assert!(floor.header.at > target);
    assert!(floor.header.first.get() <= selected.covers + 1);
    assert!(ana.storage.status(&path).await.unwrap().is_some());
    let ben = group.reopen(ben).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), target);
    assert_eq!(
        pins(ben.database()).await,
        [(PIN_1.into(), "snapshot".into()), (PIN_2.into(), "retained slot".into()),]
    );
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

// §11: dropping the caller while a body is loading leaves the operation resumable.
#[tokio::test]
async fn cancelling_a_reload_keeps_its_selected_target_and_waiting_writes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "in the snapshot").await;
    ana.sync.pass().await.unwrap();
    let first = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let target = ben.database().applied_slot().await.unwrap();
    let snapshot = ben.history().await.announcements[&first].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    let (started, observed) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_read(path, started, held).await;
    {
        let reload = ben.sync.sequence().reload_from_snapshot();
        tokio::pin!(reload);
        tokio::select! {
            result = &mut reload => panic!("held reload returned: {result:?}"),
            result = observed => result.unwrap(),
        }
        insert(ben.database(), "local", "while loading").await;
        assert_eq!(ben.database().applied_slot().await.unwrap(), target);
        assert!(ben
            .database()
            .operations()
            .await
            .unwrap()
            .iter()
            .any(|r| r.kind == "sequence-reload"));
    }
    assert!(release.send(()).is_err(), "the cancelled read released its receiver");
    let ben = group.reopen(ben).await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(ben.database().applied_slot().await.unwrap(), target);
    assert_eq!(rows(ben.database()).await.len(), 2);
    assert!(ben.database().operations().await.unwrap().iter().all(is_live_body));
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

// §19.1 and E6: repeating a reload cannot recheck a refused body without an update.
#[tokio::test]
async fn a_reload_preserves_a_refused_body_until_an_applicable_update() {
    for explicit in [false, true] {
        let group = Group::new();
        let ana = group.device(1).await;
        let ben = group.device(2).await;
        group.create(&ana).await;
        group.admit(&ana, &ben).await;
        let slot = ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        ben.sync.pass().await.unwrap();
        let snapshot = ben.history().await.announcements[&slot].snapshot.clone();
        let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
        let size = group.storage.status(&path).await.unwrap().unwrap().size;
        group.storage.corrupt_byte(&path, size as usize - 1).await.unwrap();
        assert!(matches!(
            ben.sync.sequence().reload_from_snapshot().await,
            Err(SyncError::Damaged(_))
        ));
        let operation = ben
            .database()
            .operations()
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.kind == "sequence-reload")
            .unwrap();
        let pending =
            ben.database().operation_pending::<PendingRecord>(operation.id).await.unwrap().unwrap();
        let result = if explicit {
            ben.sync.sequence().reload_from_snapshot().await
        } else {
            ben.retry_pending_operation(operation.id).await.map(drop)
        };
        assert!(
            matches!(&result, Err(SyncError::Pending(record)) if **record == pending),
            "{result:?}"
        );
        assert_eq!(
            ben.database().operation_pending::<PendingRecord>(operation.id).await.unwrap(),
            Some(pending)
        );
        assert_eq!(
            ben.database().operation(operation.id).await.unwrap().unwrap().data,
            operation.data
        );
        ana.database().close().await.unwrap();
        ben.database().close().await.unwrap();
    }
}

const PIN_1: &str = "00000000-0000-4000-8000-000000000001";
const PIN_2: &str = "00000000-0000-4000-8000-000000000002";

async fn blocked_floor(compare: bool) {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    insert(ana.database(), "new", "unread").await;
    pin(ana.database(), PIN_1, circle, "unread gift").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let broken = ObjectPath::slot(group.store, (applied + 1).try_into().unwrap());
    group.storage.corrupt_byte(&broken, 0).await.unwrap();
    assert!(ben.sync.pass().await.is_err());
    assert!(ben.blocked().await.is_some());
    group
        .clock
        .set(std::time::UNIX_EPOCH + coven_sync_base::GRACE + std::time::Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    let floor = ben.stored_floor().await;
    let first = floor.header.first.get();
    assert!(first > applied + 1);
    let requests = ben.storage.request_count();
    let result = ben.reload_floor(floor).await;
    assert!(matches!(result, Err(SyncError::Pending(_))));
    assert_eq!(ben.storage.request_count(), requests, "blocked reload opens no audience");
    assert_eq!(ben.database().applied_slot().await.unwrap(), applied);
    if compare {
        let input = serde_json::json!({"kind":"read","stopped":true,"applied":applied,
            "fetched":[applied + 1],"first_kept":first});
        assert_eq!(
            coven_sync_base::test_support::run_lean("COVEN_SEQUENCE_LEAN", &input),
            serde_json::json!({"reload":false,"apply":[]})
        );
    }
    assert!(rows(ben.database()).await.is_empty());
    assert!(pins(ben.database()).await.is_empty());
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn blocked_device_reloads_no_audience() {
    blocked_floor(false).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_blocked_floor_matches_lean() {
    blocked_floor(true).await;
}

/// Ana snapshots the store twice, and storage damages the newer body. Ben's
/// reload refuses it and waits: it never loads the older snapshot, whose body
/// is intact, to get around the damage (§16.2).
#[tokio::test]
async fn a_reload_waits_on_a_damaged_newest_snapshot_and_loads_no_older_one() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(ana.database(), "a", "in both snapshots").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    insert(ana.database(), "b", "in the newer snapshot").await;
    ana.sync.pass().await.unwrap();
    let newer = ana.sync.operations().snapshot(coven_merge::Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    let snapshot = ben.history().await.announcements[&newer].snapshot.clone();
    let path = coven_sync_objects::snapshot_object::path(group.store, &snapshot).unwrap();
    let size = group.storage.status(&path).await.unwrap().unwrap().size;
    group.storage.corrupt_byte(&path, size as usize - 1).await.unwrap();
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(matches!(result, Err(coven_sync_base::SyncError::Damaged(_))), "{result:?}");
    let result = ben.sync.sequence().reload_from_snapshot().await;
    assert!(matches!(result, Err(coven_sync_base::SyncError::Pending(_))), "{result:?}");
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}
