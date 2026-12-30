//! A self-replacement that stopped partway: what a later call or pass does
//! with its journaled entry, its open claim and the pair it retired.

use crate::keys_facet::sequence_member_keys::{MemberKeysWork, MEMBER_KEYS};
use crate::test_support::{KeysDevice, KeysGroup};
use coven_sync_base::*;
use coven_sync_sequence::test_support::insert;

/// §6.7 and §19.1: a pass that resumes a self-replacement past the failure
/// its last attempt met ends that failure's wait, so a later failure for the
/// same reason is new and logs again.
#[tokio::test]
async fn a_resumed_replacement_past_its_failure_ends_its_wait() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let id = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "member-keys")
        .unwrap()
        .id;
    let failed = ana.database().operation_pending::<PendingRecord>(id).await.unwrap().unwrap();
    let wait = coven_database::RetrySubject::Operation(id);
    assert!(ana.waits.remaining(wait).is_some());
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.pass().await.unwrap();
    // The binding applied; only the code refresh is left.
    assert!(ana.database().operation(id).await.unwrap().is_some());
    assert!(ana.database().operation_pending::<PendingRecord>(id).await.unwrap().is_none());
    assert_eq!(ana.waits.remaining(wait), None, "the failure's wait ended");
    assert!(
        ana.waits.log_failure(&failed.subject, &failed.reason, &SyncError::NoStorage),
        "the same failure after the resume is new"
    );
    ana.database().close().await.unwrap();
}

/// The journal entries that bind a self-replacement's candidate.
async fn entries(device: &KeysDevice) -> usize {
    let records = device.database().operations().await.unwrap();
    records
        .iter()
        .filter(|record| record.started_by == "member-keys" && record.kind != "member-keys")
        .count()
}

/// §11.4: asking again runs the journaled entry and returns its error, and
/// the journal keeps that one entry.
#[tokio::test]
async fn asking_again_to_replace_ones_keys_runs_the_journaled_entry() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    for _ in 0..2 {
        assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
        assert_eq!(entries(&ana).await, 1);
    }
    let candidate = ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys();
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let installed = ana.keys.replace_member_keys().await.unwrap();
    assert_eq!(installed.keys().public_keys(), candidate);
    assert_eq!(entries(&ana).await, 0);
    ana.database().close().await.unwrap();
}

/// An interrupted replacement whose entry fails again as a pass resumes it
/// keeps that one entry and the pass goes on; a later pass finishes it. The
/// same with another operation journaled and ready, which waits for the
/// entry's claim (§11.4).
async fn a_pass_leaves_a_failing_replacement_entry(beside_a_rename: bool) {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let rename = match beside_a_rename {
        true => Some(
            ana.keys
                .operations
                .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
                .await,
        ),
        false => None,
    };
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(
                coven_storage::ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    let candidate = ana.member.read().unwrap().unwrap().candidate().unwrap().public_keys();

    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert!(ana.database().current_claim().await.unwrap().is_some());
    if let Some(rename) = rename {
        let pending = ana.database().operation_pending::<PendingRecord>(rename).await.unwrap();
        assert_eq!(pending, None);
    }

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 0);
    // The binding retired the pair that pass signs with, so the rename
    // runs in the next one, with the pair just installed (§12.3).
    if rename.is_some() {
        ana.pass().await.unwrap();
    }
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.members[&ana.identity.member()].keys, candidate);
    assert_eq!(ana.member.read().unwrap().unwrap().keys().public_keys(), candidate);
    if let Some(rename) = rename {
        assert!(matches!(
            ana.keys.operations.outcome(rename).await,
            Some(ChangeOutcome::Landed(_))
        ));
    }
    ana.database().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_pass_leaves_a_failing_replacement_entry;
    a_pass_leaves_a_failing_replacement_entry_and_finishes_it_later(false);
    a_pass_leaves_a_failing_replacement_entry_beside_a_waiting_rename(true);
}

/// The entry lands while the replacement's own wait still holds: the same
/// pass installs the pair, since installing claims nothing and until then
/// nothing else does (§12.3).
#[tokio::test]
async fn a_landed_entry_is_installed_before_the_replacements_wait_ends() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    let claim = ana.database().current_claim().await.unwrap().unwrap().work;
    let coven_database::ClaimWork::Operation(entry) = claim else {
        panic!("the entry's claim is open: {claim:?}");
    };
    // The app retries the entry alone.
    ana.history.retry_operation(entry).await.unwrap();
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// The entry's slot lands, its claim still open, and both records wait for the
/// app: the next pass reads the slot, ends the claim and installs the pair.
#[tokio::test]
async fn a_pass_ends_a_landed_entrys_claim_whatever_the_records_wait_for() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    // The copies of the store's key and the private circle's land, then the
    // replacement's slot, whose reply is lost.
    let slot = coven_storage::ObjectPath::slot(group.store, (next + 2).try_into().unwrap());
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            lose_reply_at: [slot].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    assert!(ana.database().current_claim().await.unwrap().is_some());
    let waiting: Vec<_> =
        ana.database().pending::<PendingRecord>().await.unwrap().into_iter().collect();
    assert_eq!(waiting.len(), 2, "{waiting:?}");
    for record in waiting {
        let reason = PendingReason::Failed(LocalFailure::KeyCustody);
        ana.database()
            .record_operation_retry(PendingRecord::new(record.subject, reason), None)
            .await
            .unwrap();
    }
    ana.pass().await.unwrap();
    assert!(ana.database().current_claim().await.unwrap().is_none());
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// §13.1: Ana's replacement of her own keys applies, and her custody loses the
/// store keys before the new pair is installed. The applied history binds her
/// to the pair she is to install, so the pair she still holds unlocks.
#[tokio::test]
async fn an_applied_replacement_awaiting_its_install_still_unlocks() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    // The copies of the store's key and the private circle's land, then the
    // replacement's slot, whose reply is lost.
    let slot = coven_storage::ObjectPath::slot(group.store, (next + 2).try_into().unwrap());
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            lose_reply_at: [slot].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    // A read applies the replacement, without the pass's step that installs
    // the pair.
    ana.keys.sequence.unlock().await.unwrap();
    let identity = ana.member.read().unwrap().unwrap();
    let candidate = identity.candidate().expect("the pair awaits its install").public_keys();
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.members[&identity.member()].keys, candidate);
    ana.database().close().await.unwrap();
    let locked = group.open_with(ana._temp, identity, None, group.storage.for_device()).await;
    locked.sequence.unlock().await.unwrap();
    locked.database.close().await.unwrap();
}

/// A call of the app that lands an interrupted replacement's entry claims
/// nothing with the pair it retired, and journals no request of its own. The
/// rename it left has no record, and lands once the pair is installed
/// (§12.3).
#[tokio::test]
async fn a_call_claims_nothing_with_a_retired_pair() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    let rename = ana
        .keys
        .operations
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    let journaled = ana.database().operations().await.unwrap().len();
    let called = ana.keys.rotate_key(coven_merge::Audience::Store).await;
    assert!(
        matches!(called, Err(SyncError::Database(coven_database::DbError::MemberKeysChanging))),
        "{called:?}"
    );
    // The entry landed and ended; the rotation was never journaled.
    assert_eq!(ana.database().operations().await.unwrap().len(), journaled - 1);
    assert_eq!(ana.database().operation_pending::<PendingRecord>(rename).await.unwrap(), None);
    for _ in 0..2 {
        ana.pass().await.unwrap();
    }
    assert_installed(&ana).await;
    assert!(matches!(ana.keys.operations.outcome(rename).await, Some(ChangeOutcome::Landed(_))));
    ana.database().close().await.unwrap();
}

/// Nothing sends while an operation's claim is open, so a replacement whose
/// queue hasn't drained waits for that claim: neither a pass nor the app's
/// call journals an entry or keeps a new pair. A later pass finishes it with
/// no second call (§11.4, §12.3).
#[tokio::test]
async fn an_undrained_replacement_waits_for_an_open_claim() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    insert(ana.database(), "a", "queued before the replacement").await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    let snapshot = journal_snapshot(&ana).await;
    // The write lands, and the snapshot's announcement keeps its claim open.
    ana.storage.set_faults(refused_slot(&group, next + 1)).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(
        ana.database().current_claim().await.unwrap().unwrap().work,
        coven_database::ClaimWork::Operation(snapshot)
    );
    let called = ana.keys.replace_member_keys().await;
    assert!(
        matches!(&called, Err(SyncError::Pending(record))
            if record.reason == PendingReason::Waits(Prerequisite::SequenceCatchUp)),
        "{called:?}"
    );
    assert_eq!(entries(&ana).await, 0);
    assert!(ana.member.read().unwrap().unwrap().candidate().is_none());

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(600));
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// A first call to replace the keys meets another operation's open claim. It
/// returns the wait, and a later pass finishes the replacement with no second
/// call (§11.4, §12.3).
#[tokio::test]
async fn a_first_replacement_behind_an_open_claim_finishes_in_a_later_pass() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    journal_snapshot(&ana).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    ana.storage.set_faults(refused_slot(&group, next)).await;
    ana.pass().await.unwrap();
    assert!(ana.database().current_claim().await.unwrap().is_some());
    let called = ana.keys.replace_member_keys().await;
    assert!(
        matches!(&called, Err(SyncError::Pending(record))
            if record.reason == PendingReason::Waits(Prerequisite::SequenceCatchUp)),
        "{called:?}"
    );

    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(600));
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// A pass journals the replacement's entry itself, and applying the entry's
/// slot fails: the pass fails, and the entry keeps no record and no wait, so
/// the next pass finishes it (§11.4).
#[tokio::test]
async fn a_pass_whose_own_entry_fails_to_apply_keeps_nothing_on_it() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    ana.database()
        .start_operation(coven_database::NewOperation {
            kind: MEMBER_KEYS.into(),
            data: serde_json::to_vec(&MemberKeysWork::Draining).unwrap(),
            started_by: "replace_member_keys".into(),
            pauses_writes: true,
        })
        .await
        .unwrap();
    // Applying a copy's slot leaves the members' rows alone; applying the
    // replacement's writes them.
    let binding = ana.database().applied_slot().await.unwrap() + 3;
    ana.database().inspect_writer(|db, _| {
        db.batch(
            "CREATE TEMP TRIGGER fail_apply BEFORE INSERT ON main._coven_members
             BEGIN SELECT RAISE(ABORT,'injected apply failure'); END;",
        )
        .unwrap();
    });
    let failed = ana.pass().await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(ana.database().applied_slot().await.unwrap(), binding - 1);
    let claim = ana.database().current_claim().await.unwrap().unwrap().work;
    let coven_database::ClaimWork::Operation(entry) = claim else {
        panic!("the entry's claim is open: {claim:?}");
    };
    assert_eq!(ana.database().operation_pending::<PendingRecord>(entry).await.unwrap(), None);
    assert_eq!(ana.waits.remaining(coven_database::RetrySubject::Operation(entry)), None);
    ana.database().inspect_writer(|db, _| db.batch("DROP TRIGGER fail_apply;").unwrap());
    ana.pass().await.unwrap();
    assert_installed(&ana).await;
    ana.database().close().await.unwrap();
}

/// The slot of `group` at `number`, whose create the network fails.
fn refused_slot(group: &KeysGroup, number: u64) -> coven_storage::test_utils::Faults {
    let path = coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    coven_storage::test_utils::Faults {
        create_failures: [(path, (coven_storage::StorageFailure::Network, 500))].into(),
        ..coven_storage::test_utils::Faults::none()
    }
}

/// Journal a store snapshot as coven's own work.
async fn journal_snapshot(device: &KeysDevice) -> coven_database::OperationId {
    let request =
        coven_sync_operations::Request::Snapshot(coven_sync_operations::SnapshotRequest {
            audience: coven_merge::Audience::Store,
            purpose: coven_format::sequence::Purpose::Ordinary,
        });
    device
        .keys
        .operations
        .start_request_row(request, coven_database::operation_kind::COVEN)
        .await
        .unwrap()
}

/// `device`'s replacement has installed the pair the history binds, and only
/// its restore code is left.
async fn assert_installed(device: &KeysDevice) {
    let state = device.database().store_state().await.unwrap();
    let installed = device.member.read().unwrap().unwrap();
    assert_eq!(state.members[&device.identity.member()].keys, installed.keys().public_keys());
    assert_ne!(installed.keys().public_keys(), device.identity.keys().public_keys());
    assert_eq!(entries(device).await, 0);
}

/// A bug the replacement's entry hits reaches the sink once for each
/// attempt: as the pass that journals it hands the error to the replacement,
/// and as a later pass resumes it, after the app's retry (E15).
#[tokio::test]
async fn a_bug_in_a_replacement_entry_reaches_the_sink_once() {
    let group = KeysGroup::new();
    let ana = group.created().await;
    insert(ana.database(), "a", "queued before the replacement").await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let slot =
        |number: u64| coven_storage::ObjectPath::slot(group.store, number.try_into().unwrap());
    // The call stops while the queue drains, with no entry journaled.
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_failures: [(slot(next), (coven_storage::StorageFailure::Network, 500))].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    assert!(matches!(ana.keys.replace_member_keys().await, Err(SyncError::Storage(_))));
    assert_eq!(entries(&ana).await, 0);
    let bug = coven_foundation::task::Bug::new("create an object", "the provider broke");
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            create_bugs: [(slot(next + 1), bug.clone())].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10));
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert!(ana.database().current_claim().await.unwrap().is_some());
    assert_eq!(group.bugs.take(), std::slice::from_ref(&bug));
    // A bug on an app's operation waits for the app's retry.
    let entry = ana.database().current_claim().await.unwrap().unwrap().work;
    let coven_database::ClaimWork::Operation(entry) = entry else {
        panic!("the entry's claim is open: {entry:?}");
    };
    ana.history.retry_operation(entry).await.unwrap();
    ana.pass().await.unwrap();
    assert_eq!(entries(&ana).await, 1);
    assert_eq!(group.bugs.take(), [bug]);
    ana.database().close().await.unwrap();
}
