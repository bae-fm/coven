//! Compare the operation owner's evidence and restart decisions with Waiting.live,
//! and the sink a resumed operation's bug reaches.
use super::*;
use crate::test_support::{HistoryDevice, HistoryGroup};
use coven_database::{NewOperation, ProviderAccessChange};
use coven_foundation::clock::Clock;
use serde_json::{json, Value};
use std::time::{Duration, UNIX_EPOCH};

fn operation(kind: &str) -> NewOperation {
    NewOperation {
        kind: kind.into(),
        data: Vec::new(),
        started_by: "evidence comparison".into(),
        pauses_writes: false,
    }
}

async fn commit(device: &HistoryDevice, prerequisite: u64) {
    let account = format!("prerequisite{prerequisite}@example.com");
    let intended = match device.database().provider_access(account.clone()).await.unwrap() {
        Some(state) => !state.intended,
        None => true,
    };
    let id = device
        .database()
        .start_operation_with_access::<PendingRecord>(
            operation("evidence-input"),
            vec![ProviderAccessChange {
                account,
                intended,
                initially_granted: true,
                needs_invitation: false,
                operation: operation("provider-access"),
            }],
        )
        .await
        .unwrap();
    device.database().finish_operation(id).await.unwrap();
}

async fn history(actions: &[Value]) -> Value {
    let group = HistoryGroup::new();
    group.clock.set(UNIX_EPOCH + Duration::from_secs(1_000_000));
    let mut device = group.device(1).await;
    let id = device.database().start_operation(operation("evidence-wait")).await.unwrap();
    let mut observed = Vec::new();
    for action in actions {
        match action["op"].as_str().unwrap() {
            "advance" => group
                .clock
                .set(group.clock.now() + Duration::from_secs(action["seconds"].as_u64().unwrap())),
            "back" => group
                .clock
                .set(group.clock.now() - Duration::from_secs(action["seconds"].as_u64().unwrap())),
            "commit" => commit(&device, action["prereq"].as_u64().unwrap()).await,
            "reopen" => device = group.reopen(device).await,
            op @ ("attempt" | "cut") => {
                let record = device.database().operation(id).await.unwrap().unwrap();
                let due = device.history.operation_ready(&record, &group.ring).await.unwrap();
                if due {
                    let scope = device.history.waits.begin_attempt(id);
                    for prerequisite in action["raced"].as_array().unwrap() {
                        commit(&device, prerequisite.as_u64().unwrap()).await;
                    }
                    if op == "attempt" {
                        let prerequisite = action["prereq"].as_u64().unwrap();
                        // Its own write to the very prerequisite it waits for
                        // must not wake the wait which this attempt records.
                        coven_database::in_commit_scope(scope, commit(&device, prerequisite)).await;
                        let error = SyncError::Pending(Box::new(PendingRecord::new(
                            PendingSubject::Operation {
                                id,
                                kind: coven_sync_base::OperationKind::RetainFiles,
                            },
                            PendingReason::ProviderPending {
                                action: coven_sync_base::ProviderAccessAction::Revoke,
                                account: format!("prerequisite{prerequisite}@example.com"),
                            },
                        )));
                        device
                            .history
                            .record_operation_error(
                                id,
                                coven_sync_base::OperationKind::RetainFiles,
                                crate::OperationFailure::Returned(&error),
                                &group.ring,
                            )
                            .await
                            .unwrap();
                    }
                }
                if op == "cut" {
                    device = group.reopen(device).await;
                }
                let failures = device
                    .database()
                    .retry_wait(RetrySubject::Operation(id))
                    .await
                    .unwrap()
                    .map_or(0, |wait| wait.failures);
                observed.push(json!({"due":due,"failures":failures}));
            }
            op => panic!("unknown evidence event {op}"),
        }
    }
    device.database().close().await.unwrap();
    json!(observed)
}

#[tokio::test]
#[ignore = "requires COVEN_IO_LEAN"]
async fn io_differential_waiting_evidence() {
    let mut inputs = Vec::new();
    let mut actual = Vec::new();
    for prerequisite in [0, 1] {
        let unrelated = prerequisite + 1;
        let attempt = |raced: Vec<u64>| json!({"op":"attempt","prereq":prerequisite,"raced":raced});
        let mut actions = vec![
            json!({"op":"cut","raced":[]}),
            attempt(vec![]),
            attempt(vec![]),
            json!({"op":"commit","prereq":unrelated}),
            attempt(vec![]),
            json!({"op":"commit","prereq":prerequisite}),
            attempt(vec![unrelated]),
            attempt(vec![]),
            json!({"op":"commit","prereq":prerequisite}),
            attempt(vec![prerequisite]),
            attempt(vec![]),
            attempt(vec![]),
            json!({"op":"back","seconds":100}),
            json!({"op":"reopen"}),
            attempt(vec![]),
            json!({"op":"advance","seconds":3}),
            attempt(vec![]),
            json!({"op":"advance","seconds":300}),
            json!({"op":"cut","raced":[prerequisite]}),
            attempt(vec![]),
        ];
        for _ in 0..10 {
            actions.extend([json!({"op":"advance","seconds":300}), attempt(vec![])]);
        }
        // A restart loses observed evidence, keeps the exponent, and a
        // later commit can wake the reopened wait before its full deadline.
        actions.extend([
            json!({"op":"commit","prereq":prerequisite}),
            json!({"op":"reopen"}),
            attempt(vec![]),
            json!({"op":"commit","prereq":prerequisite}),
            attempt(vec![]),
        ]);
        actual.push(history(&actions).await);
        inputs.push(json!({"check":"evidence","actions":actions}));
    }
    assert_eq!(actual, coven_sync_base::test_support::io_runner(&inputs), "{inputs:?}");
}

/// Finishing a pass leaves a failing operation's wait as it was: the pass
/// neither resets its count nor makes it due before its time (§21.2).
#[tokio::test]
async fn a_finished_pass_leaves_a_failing_waits_delay() {
    let group = HistoryGroup::new();
    group.clock.set(UNIX_EPOCH + Duration::from_secs(1_000_000));
    let ana = group.device(1).await;
    group.create(&ana).await;
    ana.pass().await.unwrap();
    let id = ana.database().start_operation(operation("failing")).await.unwrap();
    let subject = RetrySubject::Operation(id);
    for attempt in 0..2 {
        let error = SyncError::Pending(Box::new(PendingRecord::new(
            PendingSubject::Operation { id, kind: coven_sync_base::OperationKind::RetainFiles },
            PendingReason::ProviderPending {
                action: coven_sync_base::ProviderAccessAction::Revoke,
                account: "nobody@example.com".into(),
            },
        )));
        ana.history
            .record_operation_error(
                id,
                coven_sync_base::OperationKind::RetainFiles,
                crate::OperationFailure::Returned(&error),
                &group.ring,
            )
            .await
            .unwrap();
        let wait = ana.database().retry_wait(subject).await.unwrap().unwrap();
        if attempt == 0 {
            group.clock.set(group.clock.now() + wait.wait);
        }
    }
    let before = ana.database().retry_wait(subject).await.unwrap().unwrap();
    assert_eq!((before.failures, before.wait), (2, Duration::from_secs(2)));

    assert!(matches!(ana.pass().await.unwrap(), coven_sync_base::SequenceStatus::Synced { .. }));
    let after = ana.database().retry_wait(subject).await.unwrap().unwrap();
    assert_eq!(after, before);
    ana.database().close().await.unwrap();
}

/// An attempt coven drove at an operation that failed on a bug has no
/// caller: its record keeps the failure, and the bug goes to the sink, once,
/// as it does when the failure ended the operation and no record keeps it
/// (E15).
#[tokio::test]
async fn a_bug_a_resumed_operation_hit_reaches_the_sink_once() {
    let group = HistoryGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    ana.pass().await.unwrap();
    let id = ana.database().start_operation(operation("failing")).await.unwrap();
    let kind = coven_sync_base::OperationKind::RetainFiles;
    let bug = coven_foundation::task::Bug::new("resume an operation", "the attempt broke");
    let session = ana.history.lock().await;
    ana.history
        .settle_resumed(&session, id, kind, Err(SyncError::Bug(bug.clone())), &group.ring)
        .await
        .unwrap();
    assert!(ana.database().operation_pending::<PendingRecord>(id).await.unwrap().is_some());
    assert_eq!(group.bugs.take(), std::slice::from_ref(&bug));

    ana.database().finish_operation(id).await.unwrap();
    ana.history
        .settle_resumed(&session, id, kind, Err(SyncError::Bug(bug.clone())), &group.ring)
        .await
        .unwrap();
    assert_eq!(group.bugs.take(), [bug]);
    ana.database().close().await.unwrap();
}
