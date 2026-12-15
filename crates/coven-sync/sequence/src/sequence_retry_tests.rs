//! Compare the operation owner's evidence and restart decisions with Waiting.live,
//! and what a person's retry hears from the loop: the pass that answers it, a
//! provider's cooldown, and the effect the loop publishes.
use super::*;
use crate::sequence_sync::tests::{codes, Device, Group};
use crate::SyncLoop;
use coven_crypto::custody::Keychain;
use coven_database::{NewOperation, ProviderAccessChange};
use coven_foundation::clock::Clock;
use coven_foundation::clock::HANG_GUARD;
use coven_sync_base::*;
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

async fn commit(device: &Device, prerequisite: u64) {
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
    let group = Group::new();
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
                let due = device.sync.history.operation_ready(&record, &group.ring).await.unwrap();
                if due {
                    let scope = device.sync.history.waits.begin_attempt(id);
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
                            .sync
                            .history
                            .record_operation_error(
                                id,
                                coven_sync_base::OperationKind::RetainFiles,
                                crate::sequence_sync::OperationFailure::Returned(&error),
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
    let group = Group::new();
    group.clock.set(UNIX_EPOCH + Duration::from_secs(1_000_000));
    let ana = group.device(1).await;
    group.create(&ana).await;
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
        ana.sync
            .history
            .record_operation_error(
                id,
                coven_sync_base::OperationKind::RetainFiles,
                crate::sequence_sync::OperationFailure::Returned(&error),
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

    assert!(matches!(
        ana.sync.pass().await.unwrap(),
        coven_sync_base::SequenceStatus::Synced { .. }
    ));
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
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let id = ana.database().start_operation(operation("failing")).await.unwrap();
    let kind = coven_sync_base::OperationKind::RetainFiles;
    let bug = coven_foundation::task::Bug::new("resume an operation", "the attempt broke");
    ana.sync
        .history
        .settle_resumed(id, kind, Err(SyncError::Bug(bug.clone())), &group.ring)
        .await
        .unwrap();
    assert!(ana.database().operation_pending::<PendingRecord>(id).await.unwrap().is_some());
    assert_eq!(group.bugs.take(), std::slice::from_ref(&bug));

    ana.database().finish_operation(id).await.unwrap();
    ana.sync
        .history
        .settle_resumed(id, kind, Err(SyncError::Bug(bug.clone())), &group.ring)
        .await
        .unwrap();
    assert_eq!(group.bugs.take(), [bug]);
    ana.database().close().await.unwrap();
}

/// Start a loop over `device`'s sequence.
async fn started(device: &Device) -> SyncLoop {
    let (codes, _) = codes(device, Keychain::in_memory("sync-loop-retry").unwrap());
    let worker = SyncLoop::new(device.sync.clone(), codes);
    worker.start().await.unwrap();
    worker
}

/// Ana's store on one device, its loop started and its first pass ended.
async fn synced_loop(group: &Group) -> (Device, SyncLoop) {
    let ana = group.device(1).await;
    group.create(&ana).await;
    let worker = started(&ana).await;
    LastPass::follow(ana.database()).wait_for(|last| *last == Some(LastPass::Synced)).await;
    (ana, worker)
}

async fn retried(device: &Device) -> coven_sync_base::RetryAnswer {
    device.sync.history.waits.retry_requested().await.unwrap()
}

/// What a retry came to, within the test's patience.
async fn answer(answer: coven_sync_base::RetryAnswer) -> RetryOutcome {
    tokio::time::timeout(HANG_GUARD, answer).await.expect("the retry was answered")
}

fn unsynced(last: &Option<LastPass>) -> bool {
    matches!(last, Some(LastPass::Failed { .. } | LastPass::Offline { .. }))
}

fn rate_limited(seconds: u64) -> coven_storage::test_utils::Faults {
    coven_storage::test_utils::Faults {
        fail_next: 1,
        failure: coven_storage::StorageFailure::RateLimited,
        retry_after: Some(seconds),
        ..coven_storage::test_utils::Faults::none()
    }
}

/// Refuse the key `device` reads the floor with.
async fn refuse_floor(group: &Group, device: &Device) {
    let floor = coven_storage::ObjectPath::floor(group.store);
    device
        .storage
        .set_faults(coven_storage::test_utils::Faults {
            read_failures: [(floor, coven_storage::StorageFailure::Authentication)].into(),
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
}

async fn effect(device: &Device) -> RetryEffect {
    device.database().read(RetryEffect::read).await.unwrap()
}

/// Ana pulls to refresh: the pass her retry runs answers her (§6.7).
#[tokio::test]
async fn a_retry_is_answered_by_the_pass_it_runs() {
    let group = Group::new();
    let (ana, worker) = synced_loop(&group).await;
    let outcome = answer(retried(&ana).await).await;
    assert!(
        matches!(outcome, RetryOutcome::Synced { finished_at } if finished_at == UNIX_EPOCH),
        "{outcome:?}"
    );
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// Ben pulls to refresh while a pass is already running. That pass read the
/// store before he asked, so it is not his answer: it ends synced, and the
/// next pass, which the provider refuses, answers him (IO
/// `running_pass_skips`).
#[tokio::test]
async fn a_retry_during_a_pass_is_answered_by_the_next_pass() {
    let group = Group::new();
    let (ana, worker) = synced_loop(&group).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let floor = coven_storage::ObjectPath::floor(group.store);
    ana.storage.hold_next_read(floor, entered, resumed).await;
    worker.sync_now().unwrap();
    entering.await.unwrap();
    let asked = retried(&ana).await;
    // The held read's response is fixed; the next request is refused.
    ana.storage
        .set_faults(coven_storage::test_utils::Faults {
            fail_next: 1,
            failure: coven_storage::StorageFailure::PermissionDenied,
            ..coven_storage::test_utils::Faults::none()
        })
        .await;
    resume.send(()).unwrap();
    let outcome = answer(asked).await;
    assert!(
        matches!(&outcome, RetryOutcome::Failed(PassFailure::Failed {
            error: SyncFailure::Storage(error)
        }) if error.failure() == coven_storage::StorageFailure::PermissionDenied),
        "{outcome:?}"
    );
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// The provider asked for a cooldown: a pull to refresh says when it ends,
/// at once, and runs no pass (IO `held_answers`).
#[tokio::test]
async fn a_retry_during_a_cooldown_says_when_it_ends() {
    let group = Group::new();
    let (ana, worker) = synced_loop(&group).await;
    ana.storage.set_faults(rate_limited(200)).await;
    worker.sync_now().unwrap();
    LastPass::follow(ana.database()).wait_for(unsynced).await;
    worker.parked_from_now().await;
    let requests = ana.storage.request_count();
    let outcome = answer(retried(&ana).await).await;
    let ends = UNIX_EPOCH + Duration::from_secs(200);
    assert!(matches!(outcome, RetryOutcome::CoolingDown { until } if until == ends), "{outcome:?}");
    worker.parked_from_now().await;
    assert_eq!(ana.storage.request_count(), requests, "a pass ran in the cooldown");
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// An operation's pass meets a provider cooldown. Retrying the operation
/// makes it due, but the next attempt still starts no request before the
/// cooldown ends (E6).
#[tokio::test]
async fn a_retried_operation_still_waits_out_a_provider_cooldown() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let steps = ana.sync.invites().operation_steps();
    let operation = ana
        .database()
        .write_as(move |sql| steps.create_circle(&sql, "Gifts".into()).map(|(_, id)| id))
        .await
        .unwrap();
    ana.storage.set_faults(rate_limited(200)).await;
    let worker = started(&ana).await;
    LastPass::follow(ana.database()).wait_for(unsynced).await;
    let steps = ana.sync.invites().operation_steps();
    ana.database()
        .write_as(move |sql| steps.retry_pending_operation(&sql, operation))
        .await
        .unwrap();
    worker.parked_from_now().await;
    let requests = ana.storage.request_count();
    let outcome = answer(retried(&ana).await).await;
    assert!(matches!(outcome, RetryOutcome::CoolingDown { .. }), "{outcome:?}");
    worker.parked_from_now().await;
    assert_eq!(ana.storage.request_count(), requests, "the operation started a request");

    group.clock.set(UNIX_EPOCH + Duration::from_secs(201));
    let outcome = answer(retried(&ana).await).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    let finished: Option<coven_sync_base::FreshChangeOutcome> = ana
        .database()
        .read(move |sql| {
            Ok::<_, coven_database::DbError>(sql.query_row(
                "SELECT outcome FROM coven_operations WHERE operation=?1",
                [operation.0],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert!(finished.is_some());
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// Ana's app offers Retry Now only while the published effect is a pass.
/// The provider answers 429 with Retry-After: before the status shows the
/// failure, the effect says when the cooldown ends, and her retry is
/// answered with that end at once. When the cooldown ends, the effect is a
/// pass again with no one asking, and her retry runs one.
#[tokio::test]
async fn a_cooldown_is_published_as_the_retry_answers_it() {
    let group = Group::new();
    let (ana, worker) = synced_loop(&group).await;
    assert_eq!(effect(&ana).await, RetryEffect::Pass);
    let outcome = answer(retried(&ana).await).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    ana.storage.set_faults(rate_limited(200)).await;
    worker.sync_now().unwrap();
    LastPass::follow(ana.database()).wait_for(unsynced).await;
    let until = UNIX_EPOCH + Duration::from_secs(200);
    assert_eq!(effect(&ana).await, RetryEffect::CoolingDown { until });
    worker.parked_from_now().await;
    let requests = ana.storage.request_count();
    let outcome = answer(retried(&ana).await).await;
    assert!(
        matches!(outcome, RetryOutcome::CoolingDown { until: at } if at == until),
        "{outcome:?}"
    );
    worker.parked_from_now().await;
    assert_eq!(ana.storage.request_count(), requests, "a pass ran in the cooldown");
    group.clock.set(UNIX_EPOCH + Duration::from_secs(200));
    RetryEffect::follow(ana.database()).wait_for(|effect| *effect == RetryEffect::Pass).await;
    let outcome = answer(retried(&ana).await).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}

/// The effect is published before the status a failed pass leaves: an app
/// reading it the moment the failure shows already sees that a retry would
/// fail. A network report during the pass makes the owner read the database
/// before it next plans, so only the publication the pass makes as it ends
/// can be in place by then.
#[tokio::test]
async fn a_failed_pass_publishes_its_effect_before_its_status() {
    let group = Group::new();
    let (ana, worker) = synced_loop(&group).await;
    refuse_floor(&group, &ana).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let floor = coven_storage::ObjectPath::floor(group.store);
    ana.storage.hold_next_read(floor, entered, resumed).await;
    worker.sync_now().unwrap();
    entering.await.unwrap();
    ana.sync.history.waits.report_network();
    // The pass before the held one ended synced, so the failure is the held
    // pass's own.
    let mut shown = LastPass::follow(ana.database());
    resume.send(()).unwrap();
    shown.wait_for(unsynced).await;
    assert_eq!(effect(&ana).await, RetryEffect::Failed);
    worker.close().await.unwrap();
    ana.database().close().await.unwrap();
}
