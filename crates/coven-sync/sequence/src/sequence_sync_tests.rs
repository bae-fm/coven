use crate::*;
use coven_crypto::custody::{Keychain, PersonEntries};
use coven_format::admin::StoreChange;
use coven_foundation::clock::HANG_GUARD;
use coven_storage::{ObjectPath, Storage};
use coven_sync_base::*;
use std::sync::Arc;

pub(crate) use crate::test_support::group::{
    access, admission, assert_idle_work, insert, pin, pins, rows, Custody, Device, Group,
};
pub(crate) use super::sequence_invites::tests::{
    carol_invite, invite, join, joiner, key_replacement_invite, listed, no_request, request_path,
    s3_invite, JoiningDevice,
};

pub(crate) fn codes(
    device: &Device,
    keychain: Arc<Keychain>,
) -> (RestoreCodes, Arc<PersonEntries>) {
    device.restore_codes(keychain)
}

#[tokio::test]
async fn idle_pass_reads_only_the_next_slot_and_floor() {
    let mut group = Group::new();
    group.custody = Custody::Passphrase;
    let counter = coven_foundation::test_work::Counter::new();
    let ana = counter.run(group.device(1)).await;
    assert_eq!(counter.take().custody_derivations, 2);
    group.create(&ana).await;
    assert!(ana.work.take().commits > 0);
    assert_idle_work(&ana).await;
    let ana = counter.run(group.reopen(ana)).await;
    let reopened = counter.take();
    assert_eq!(reopened.custody_derivations, 2);
    assert!(reopened.decodes > 0);
    // Reopening reconstructs history once; unchanged passes reuse it.
    ana.sync.pass().await.unwrap();
    assert_idle_work(&ana).await;
    assert!(ana.sync.history.database.current_claim().await.unwrap().is_none());
    assert!(ana.sync.history.database.operations().await.unwrap().is_empty());
    ana.sync.history.database.close().await.unwrap();
}

#[tokio::test]
async fn one_slot_carries_the_captured_queue_and_ben_applies_it_in_order() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let before = ana.sync.history.database.applied_slot().await.unwrap();
    insert(&ana.sync.history.database, "a", "one").await;
    insert(&ana.sync.history.database, "b", "two").await;
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.sync.history.database.applied_slot().await.unwrap(), before + 1);
    ben.sync.pass().await.unwrap();
    assert_eq!(rows(&ana.sync.history.database).await, rows(&ben.sync.history.database).await);
    assert_eq!(
        rows(&ben.sync.history.database).await,
        [("a".into(), "one".into()), ("b".into(), "two".into())]
    );
    ana.sync.history.database.close().await.unwrap();
    ben.sync.history.database.close().await.unwrap();
}

#[tokio::test]
async fn a_blocked_slot_stops_reads_and_sends_but_preserves_app_writes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ben.sync.history.database, "bad", "first").await;
    ben.sync.pass().await.unwrap();
    let blocked = ben.sync.history.database.applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, blocked.try_into().unwrap());
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    insert(&ben.sync.history.database, "later", "second").await;
    ben.sync.pass().await.unwrap();
    assert!(ana.sync.pass().await.is_err());
    assert_eq!(ana.sync.history.database.applied_slot().await.unwrap(), blocked - 1);
    assert!(matches!(&*ana.sync.history.state.subscribe().borrow(), SequenceStatus::Blocked(_)));
    insert(&ana.sync.history.database, "local", "retained").await;
    let count = ana.storage.request_count();
    assert!(ana.sync.pass().await.is_err());
    assert_eq!(ana.storage.request_count(), count);
    assert_eq!(rows(&ana.sync.history.database).await, [("local".into(), "retained".into())]);
    ana.sync.history.database.close().await.unwrap();
    ben.sync.history.database.close().await.unwrap();
}

/// Ana adds Ben to Gifts, whose snapshot she published. Applying the change,
/// Ben loads Gifts from that snapshot, and storage fails its read: the
/// change's slot blocks with the storage failure, which retries by itself,
/// and the next pass, with storage serving the snapshot again, loads Gifts
/// and leaves nothing pending (§16.5, §19.1).
#[tokio::test]
async fn a_slot_whose_reload_read_fails_blocks_and_the_next_pass_loads_it() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let gifts = ana.sync.invites().create_circle("Gifts".into()).await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", gifts, "gift").await;
    ana.sync.pass().await.unwrap();
    let traced = ana.storage.request_trace().len();
    ana.sync.operations().snapshot(coven_merge::Audience::Circle(gifts)).await.unwrap();
    let snapshot = ana.storage.request_trace()[traced..]
        .iter()
        .find_map(|request| match request {
            coven_storage::test_utils::MemoryRequest::Create(path)
                if path.snapshot_id().is_some() =>
            {
                Some(path.clone())
            }
            _ => None,
        })
        .expect("the snapshot is uploaded");
    ben.sync.pass().await.unwrap();
    assert!(pins(ben.database()).await.is_empty(), "Ben reads no circle he isn't in");

    group
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            read_failures: [(snapshot, coven_storage::StorageFailure::Network)].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    assert!(ben.sync.pass().await.is_err());
    let SequenceStatus::Blocked(record) = ben.sync.history.state.subscribe().borrow().clone()
    else {
        panic!("the change's slot blocks on the reload's read");
    };
    assert!(
        matches!(record.reason, PendingReason::Storage { .. }),
        "the slot keeps the storage failure: {record:?}"
    );
    assert_eq!(record.retry(), Retry::Automatic, "a storage failure retries by itself");
    assert!(pins(ben.database()).await.is_empty());

    group.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    assert!(matches!(ben.sync.pass().await.unwrap(), SequenceStatus::Synced { .. }));
    assert_eq!(
        pins(ben.database()).await,
        [("00000000-0000-4000-8000-000000000001".into(), "gift".into())]
    );
    assert!(ben.database().pending::<PendingRecord>().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}

#[tokio::test]
async fn a_stalled_slot_body_leaves_the_application_writer_available() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let title = "x".repeat(150_000);
    ana.sync
        .history
        .database
        .write(move |sql| {
            sql.execute("INSERT INTO notes VALUES('remote',?1)", [title])?;
            Ok(())
        })
        .await
        .unwrap();
    ana.sync.pass().await.unwrap();
    let number = ana.sync.history.database.applied_slot().await.unwrap();
    let path = ObjectPath::slot(group.store, number.try_into().unwrap());
    let (stalled, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group.storage.hold_body_at(path, 65_537, stalled, held).await;
    let app = async {
        observed.await.unwrap();
        tokio::time::timeout(
            HANG_GUARD,
            insert(&ben.sync.history.database, "local", "during download"),
        )
        .await
        .expect("network input held the application writer");
        resume.send(()).unwrap();
    };
    let (person, ()) = tokio::join!(ben.sync.pass(), app);
    person.unwrap();
    assert_eq!(rows(&ben.sync.history.database).await.len(), 2);
    ana.sync.history.database.close().await.unwrap();
    ben.sync.history.database.close().await.unwrap();
}

#[tokio::test]
async fn committed_slots_release_their_received_and_local_claim_bytes() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ana.sync.history.database, "a", "applied").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    for device in [&ana, &ben] {
        let budget = device
            .sync
            .history
            .database
            .set_input_budget(0)
            .await
            .expect("applied inputs are eligible for eviction");
        assert_eq!(budget.retained, 0);
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
#[expect(
    clippy::let_underscore_must_use,
    reason = "the test checks what the attempt leaves behind, not its outcome"
)]
async fn writes_claimed_after_their_device_removal_are_consumed_and_refused() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    insert(&ben.sync.history.database, "kept", "before removal").await;
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::RemoveDevice { device: ben.sync.history.device })
        .await
        .unwrap();
    let removal = ana.sync.history.database.applied_slot().await.unwrap();
    insert(&ben.sync.history.database, "late", "after removal").await;
    {
        // A device that ignores its removal claims the slot after it.
        let mut session = ben.sync.history.lock().await;
        let history = session.history().clone();
        session.applied(history, removal);
        let member = ben.sync.history.member.read().unwrap().unwrap();
        let mut ring = ben.sync.history.keys.read().unwrap().unwrap();
        let captured = ben
            .sync
            .history
            .database
            .waiting_snapshot_headers()
            .await
            .unwrap()
            .last()
            .unwrap()
            .header
            .position
            .number;
        let _ = ben.sync.sequence().send_writes(&mut session, &mut ring, &member, captured).await;
    }
    assert!(group
        .storage
        .status(&ObjectPath::slot(group.store, (removal + 1).try_into().unwrap()))
        .await
        .unwrap()
        .is_some());
    assert!(
        matches!(ana.sync.pass().await.unwrap(), SequenceStatus::Synced {through} if through == removal + 1)
    );
    assert_eq!(rows(&ana.sync.history.database).await, [("kept".into(), "before removal".into())]);
    let refused: Vec<_> = ana.sync.history.database.pending::<PendingRecord>().await.unwrap().into_iter()
        .filter(|record| matches!(record.reason, PendingReason::WritesRefused {cutoff, ..} if cutoff.get() == removal)).collect();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].subject, PendingSubject::Slot(coven_merge::slot(removal + 1)));
    insert(&ana.sync.history.database, "after", "refusal").await;
    ana.sync.pass().await.unwrap();
    assert_eq!(
        ana.sync.history.database.applied_slot().await.unwrap(),
        removal + 2,
        "a refused slot does not stop later slots"
    );
    for device in [&ana, &ben] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_slot_this_copy_never_attempted_shows_another_copy_of_its_device_id() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let (ana, copy) = group.copy(ana).await;
    let applied = copy.sync.history.database.applied_slot().await.unwrap();
    insert(&ana.sync.history.database, "a", "from the original").await;
    ana.sync.pass().await.unwrap();
    insert(&copy.sync.history.database, "b", "never sent").await;
    let result = copy.sync.pass().await;
    assert!(
        matches!(result, Err(SyncError::DeviceIdInUse(DeviceIdEvidence::UnattemptedSlot {slot})) if slot.get() == applied + 1),
        "{result:?}"
    );
    assert!(matches!(
        &*copy.sync.history.state.subscribe().borrow(),
        SequenceStatus::Stopped(SyncFailure::DeviceIdInUse(_))
    ));
    assert_eq!(copy.sync.history.database.applied_slot().await.unwrap(), applied);
    let count = copy.storage.request_count();
    assert!(copy.sync.pass().await.is_err());
    assert_eq!(copy.storage.request_count(), count, "a stopped copy sends nothing");
    for device in [&ana, &copy] {
        device.sync.history.database.close().await.unwrap();
    }
}

#[path = "sequence_sync_tests/differential.rs"]
mod differential;

#[tokio::test]
async fn a_replacement_connection_keeps_progress_when_the_original_continues() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let replacement = ana.sync.history.reconnect(Arc::new(ana.storage.clone()));
    insert(ana.database(), "candidate", "applied before custody failure").await;
    replacement.pass().await.unwrap();
    let applied = ana.database().applied_slot().await.unwrap();
    drop(replacement);
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), applied);
    insert(ana.database(), "original", "after custody failure").await;
    ana.sync.pass().await.unwrap();
    assert_eq!(ana.database().applied_slot().await.unwrap(), applied + 1);
    assert_eq!(rows(ana.database()).await.len(), 2);
    ana.database().close().await.unwrap();
}

/// A slot blocks with the reason its error gives any request, cleanup
/// included, except a rejection: a slot's block isn't this device's own
/// request, so it stays a local operation failure (§19.1).
#[test]
fn a_blocked_slot_records_the_reason_its_error_gives() {
    let provider = coven_storage::CloudProvider::S3;
    let cleanup = SyncError::cleanup(SyncError::NoStorage, SyncError::SequenceExhausted);
    assert_eq!(
        super::sequence_history::slot_block_reason(&cleanup, provider),
        cleanup.pending_reason(provider)
    );
    assert!(matches!(
        super::sequence_history::slot_block_reason(&cleanup, provider),
        PendingReason::Cleanup { .. }
    ));
    assert_eq!(
        super::sequence_history::slot_block_reason(
            &SyncError::Rejected(OperationRejection::NotAllowed),
            provider
        ),
        PendingReason::Failed(LocalFailure::Operation)
    );
}
