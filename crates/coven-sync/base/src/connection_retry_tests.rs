//! The network report and the connection's wait (§6.7; IO `WaitingNetwork`).

use super::*;
use crate::retry_waits::tests::{due, Fixture};
use coven_foundation::clock::Clock;
use coven_storage::{CloudProvider, Cooldown, StorageError, StorageFailure};
use std::time::Duration;

const SYNC: RetrySubject = RetrySubject::Sync;

/// A failed pass on a network failure the provider answered or not.
async fn fail(
    retry: &mut ConnectionRetry,
    database: &StoreDatabase,
    waits: &RetryWaits,
    answered: bool,
) {
    let reason = crate::PendingReason::Storage {
        provider: CloudProvider::S3,
        failure: StorageFailure::Network,
        answered,
    };
    let error = SyncError::Storage(StorageError::Failure(StorageFailure::Network));
    retry
        .failed(database, waits, reason, waits.app_actions(), error, crate::connection_failure)
        .await
        .unwrap();
}

async fn report(waits: &RetryWaits) -> bool {
    waits.report_network();
    waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap()
}

/// Ana's phone failed twice with no network and waits two seconds. Her
/// report ends the wait at once; the next failure continues the backoff.
#[tokio::test]
async fn a_report_ends_an_offline_wait_and_keeps_its_backoff() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    for _ in 0..2 {
        fail(&mut retry, &database, &waits, false).await;
    }
    assert!(!due(&database, &waits, SYNC).await);
    assert!(report(&waits).await);
    assert!(due(&database, &waits, SYNC).await);
    let ended = database.retry_wait(SYNC).await.unwrap().unwrap();
    assert_eq!(
        (ended.failures, ended.not_before, ended.wait),
        (2, fixture.clock.now(), Duration::ZERO)
    );
    // Reports coalesce: none arrived since, and a second ends nothing new.
    assert!(!waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    assert!(report(&waits).await);
    assert_eq!(database.retry_wait(SYNC).await.unwrap(), Some(ended));
    fail(&mut retry, &database, &waits, false).await;
    let next = database.retry_wait(SYNC).await.unwrap().unwrap();
    assert_eq!((next.failures, next.wait), (3, Duration::from_secs(4)));
    assert!(!due(&database, &waits, SYNC).await);
    database.close().await.unwrap();
}

/// Ana's phone failed five times to reach her Mac, which slept. `report` says
/// that the Mac is back, or that she needs it: the wait ends at once and keeps
/// its failure count, and the provider cooldown stays (§6.7).
async fn a_report_of_the_computer_ends_the_wait_for_it(report: fn(&RetryWaits)) {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    for _ in 0..5 {
        let reason = crate::PendingReason::Storage {
            provider: CloudProvider::OwnComputer,
            failure: StorageFailure::ComputerNotReached,
            answered: false,
        };
        let error = SyncError::Storage(StorageFailure::ComputerNotReached.into());
        retry
            .failed(
                &database,
                &waits,
                reason,
                waits.app_actions(),
                error,
                crate::connection_failure,
            )
            .await
            .unwrap();
    }
    assert!(!due(&database, &waits, SYNC).await);
    // Two reports before the owner acts end the wait once.
    report(&waits);
    report(&waits);
    assert!(waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    assert!(!waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    assert!(due(&database, &waits, SYNC).await);
    assert_eq!(database.retry_wait(SYNC).await.unwrap().unwrap().failures, 5);
    waits.record(Duration::from_secs(600)).await.unwrap();
    report(&waits);
    assert!(waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    assert!(!due(&database, &waits, SYNC).await);
    database.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_report_of_the_computer_ends_the_wait_for_it;
    a_found_computer_ends_the_wait_for_it(RetryWaits::report_found);
    a_needed_computer_ends_the_wait_for_it(RetryWaits::report_needed);
}

/// The person's retries and the networks are counted apart from the other reports.
#[tokio::test]
async fn retries_and_networks_are_counted_apart() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let counts = || (waits.retries(), waits.networks(), waits.network_reported());
    waits.report_network();
    waits.report_found();
    waits.report_needed();
    assert_eq!(counts(), (0, 1, 3));
    waits.report(crate::retry_waits::Ending::Every);
    assert_eq!(counts(), (1, 1, 4));
    database.close().await.unwrap();
}

/// A provider that answered decided the wait, and its cooldown holds every
/// consumer: a new network changes neither (§6.7).
#[tokio::test]
async fn a_report_leaves_an_answered_wait_and_the_provider_cooldown() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    fail(&mut retry, &database, &waits, true).await;
    let answered = database.retry_wait(SYNC).await.unwrap();
    assert!(report(&waits).await);
    assert_eq!(database.retry_wait(SYNC).await.unwrap(), answered);
    assert!(!due(&database, &waits, SYNC).await);
    // An offline wait ends, but a live cooldown still holds the pass.
    fail(&mut retry, &database, &waits, false).await;
    waits.record(Duration::from_secs(600)).await.unwrap();
    assert!(report(&waits).await);
    assert!(database.retry_wait(SYNC).await.unwrap().unwrap().wait.is_zero());
    assert!(!due(&database, &waits, SYNC).await);
    fixture.advance(599);
    assert!(!due(&database, &waits, SYNC).await);
    fixture.advance(1);
    assert!(due(&database, &waits, SYNC).await);
    database.close().await.unwrap();
}

/// The ended wait is saved with no full wait left, so reopening never arms
/// the old one again, even after the wall clock moved back (IO
/// `ended_reopens_due`, `kept_wait_returns`). A pass that then succeeds
/// clears it like any wait.
#[tokio::test]
async fn an_ended_wait_stays_ended_across_reopening() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    for _ in 0..9 {
        fail(&mut retry, &database, &waits, false).await;
    }
    assert!(report(&waits).await);
    database.close().await.unwrap();
    fixture.clock.set(fixture.clock.now() - Duration::from_secs(100));
    let (database, waits) = fixture.open().await;
    assert!(due(&database, &waits, SYNC).await);
    assert_eq!(waits.next_due(|subject| *subject == SYNC), Some(Duration::ZERO));
    retry.succeeded(&database, &waits).await.unwrap();
    database.close().await.unwrap();
    let (database, _) = fixture.open().await;
    assert_eq!(database.retry_wait(SYNC).await.unwrap(), None);
    assert!(database.pending::<PendingRecord>().await.unwrap().is_empty());
    database.close().await.unwrap();
}

/// Ana's phone can't reach storage. The connection's record keeps the
/// failure's text as its cause, the text the last pass keeps, so an app
/// shows why from the record alone (E5).
#[tokio::test]
async fn a_failed_pass_writes_its_error_as_the_connections_cause() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    fail(&mut retry, &database, &waits, false).await;
    let records = database.pending::<PendingRecord>().await.unwrap();
    let [connection] = records.as_slice() else { panic!("one record: {records:?}") };
    assert_eq!(connection.subject, PendingSubject::Connection);
    let shown = crate::LastPass::from(crate::connection_failure(SyncError::Storage(
        StorageError::Failure(StorageFailure::Network),
    )));
    let crate::LastPass::Offline { error, .. } = shown else { panic!("{shown:?}") };
    assert_eq!(connection.cause.as_deref(), Some(error.as_str()));
    database.close().await.unwrap();
}

/// A wait whose save failed holds for the app (§6.7): a report is no
/// permission to retry it.
#[tokio::test]
async fn a_report_leaves_a_wait_held_for_the_app() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    fail(&mut retry, &database, &waits, false).await;
    let saved = database.retry_wait(SYNC).await.unwrap();
    // The next attempt's wait could not be saved.
    waits.hold(SYNC);
    assert!(report(&waits).await);
    assert_eq!(database.retry_wait(SYNC).await.unwrap(), saved);
    fixture.advance(3600);
    assert!(!due(&database, &waits, SYNC).await);
    database.close().await.unwrap();
}

/// A report whose end failed to save is not used up: the connection's wait
/// keeps its backoff, and acting again ends it (§6.7).
#[tokio::test]
async fn a_report_whose_end_failed_to_save_ends_the_wait_next_time() {
    let fixture = Fixture::new().await;
    let (database, waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    fail(&mut retry, &database, &waits, false).await;
    let saved = database.retry_wait(SYNC).await.unwrap();
    database.fail_retry_ends(1).await;
    waits.report_network();
    assert!(waits.end_reported_waits(crate::NetworkOwner::Connection).await.is_err());
    assert_eq!(database.retry_wait(SYNC).await.unwrap(), saved);
    assert!(!due(&database, &waits, SYNC).await);
    assert!(waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    assert!(due(&database, &waits, SYNC).await);
    // Acted on: nothing is left for the next plan.
    assert!(!waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap());
    database.close().await.unwrap();
}

/// One step of the connection's wait for the IO `WaitingNetwork` comparison.
#[derive(Clone, Copy)]
enum Step {
    Advance(u64),
    Back(u64),
    /// A pass when it is due, failing with no provider response (`false`) or
    /// after the provider answered (`true`); a report may arrive while it
    /// runs, or, when no pass is due, in its place.
    Attempt {
        answered: bool,
        during: Option<Report>,
    },
    Report(Report),
    Reopen,
}

#[derive(Clone, Copy)]
enum Report {
    Network,
    /// The app found the computer that keeps the store.
    Found,
    /// The person needs that computer now.
    Needed,
    Retry,
}

impl Report {
    fn send(self, waits: &RetryWaits) {
        match self {
            Self::Network => waits.report_network(),
            Self::Found => waits.report_found(),
            Self::Needed => waits.report_needed(),
            Self::Retry => {
                waits.report(crate::retry_waits::Ending::Every);
            }
        }
    }

    fn op(self) -> &'static str {
        match self {
            Self::Network => "signal",
            Self::Found => "found",
            Self::Needed => "needed",
            Self::Retry => "retry",
        }
    }
}

/// The model's actions for `steps`: the connection acts on a report that
/// arrives during a pass after the pass, so the model hears it right after.
fn model_actions(steps: &[Step]) -> Vec<serde_json::Value> {
    use serde_json::json;
    let mut actions = Vec::new();
    for step in steps {
        match *step {
            Step::Advance(seconds) => actions.push(json!({"op":"advance","seconds":seconds})),
            Step::Back(seconds) => actions.push(json!({"op":"back","seconds":seconds})),
            Step::Attempt { answered, during } => {
                actions.push(json!({"op":"attempt","prereq":u8::from(answered),"raced":[]}));
                if let Some(report) = during {
                    actions.push(json!({"op": report.op()}));
                }
            }
            Step::Report(report) => actions.push(json!({"op": report.op()})),
            Step::Reopen => actions.push(json!({"op":"reopen"})),
        }
    }
    actions
}

/// Run `steps` on the connection's wait, and report each attempt's due and
/// the saved failure count after it.
async fn connection_history(steps: &[Step]) -> serde_json::Value {
    let fixture = Fixture::new().await;
    let (mut database, mut waits) = fixture.open().await;
    let mut retry = ConnectionRetry::Automatic;
    let mut observed = Vec::new();
    for step in steps {
        match *step {
            Step::Advance(seconds) => fixture.advance(seconds),
            Step::Back(seconds) => {
                fixture.clock.set(fixture.clock.now() - Duration::from_secs(seconds));
            }
            Step::Attempt { answered, during } => {
                let ready = due(&database, &waits, SYNC).await;
                if ready {
                    if let Some(report) = during {
                        report.send(&waits);
                    }
                    fail(&mut retry, &database, &waits, answered).await;
                } else if let Some(report) = during {
                    // No pass ran, so the report arrives between passes.
                    report.send(&waits);
                }
                waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap();
                let failures =
                    database.retry_wait(SYNC).await.unwrap().map_or(0, |wait| wait.failures);
                observed.push(serde_json::json!({"due": ready, "failures": failures}));
            }
            Step::Report(report) => {
                report.send(&waits);
                waits.end_reported_waits(crate::NetworkOwner::Connection).await.unwrap();
            }
            Step::Reopen => {
                database.close().await.unwrap();
                (database, waits) = fixture.open().await;
                retry = ConnectionRetry::open(&database).await.unwrap();
            }
        }
    }
    database.close().await.unwrap();
    serde_json::json!(observed)
}

/// IO `WaitingNetwork` through the connection's wait: offline and answered
/// failures, network reports, the finds and needs of the computer that keeps
/// the store, and the person's retry between passes and during them, time passing, the wall clock set back, and reopening after a
/// report ended a wait. Compares, after each attempted pass, whether it was
/// due and the saved failure count with the IO model's `evidence` case.
#[tokio::test]
#[ignore = "requires COVEN_IO_LEAN"]
async fn io_differential_network_reports() {
    use Report::{Found, Needed, Network, Retry};
    use Step::{Advance, Attempt, Back, Reopen, Report as Reported};
    let offline = |during| Attempt { answered: false, during };
    let answered = |during| Attempt { answered: true, during };
    let mut histories = vec![vec![
        offline(None),
        offline(None),
        Reported(Network),
        offline(None),
        Reported(Network),
        Reported(Network),
        Back(100),
        Reopen,
        offline(None),
        offline(Some(Network)),
        offline(None),
        answered(None),
        Reported(Network),
        answered(None),
        Advance(16),
        answered(None),
        answered(Some(Network)),
        answered(None),
        Reported(Retry),
        answered(None),
        answered(Some(Retry)),
        Back(1_000),
        Reopen,
        answered(None),
        Advance(300),
        offline(None),
        Back(50),
        Reopen,
        offline(None),
        Reported(Found),
        offline(None),
        Reported(Needed),
        offline(Some(Found)),
        offline(Some(Needed)),
        answered(None),
        Reported(Found),
        Reported(Needed),
        answered(None),
    ]];
    // Pseudo-random histories over the same steps.
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut pick = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for _ in 0..6 {
        let mut steps = Vec::new();
        for _ in 0..40 {
            let reports = [Network, Found, Needed, Retry];
            let report = |choice| (choice > 0).then(|| reports[choice as usize - 1]);
            steps.push(match pick(8) {
                0 => Advance(pick(400)),
                1 => Back(pick(400)),
                2 => Reported(reports[pick(4) as usize]),
                3 => Reopen,
                4 | 5 => offline(report(pick(5))),
                _ => answered(report(pick(5))),
            });
        }
        histories.push(steps);
    }
    let mut actual = Vec::new();
    let mut inputs = Vec::new();
    for steps in &histories {
        actual.push(connection_history(steps).await);
        inputs.push(serde_json::json!({"check": "evidence", "actions": model_actions(steps)}));
    }
    assert_eq!(actual, crate::test_support::io_runner(&inputs), "{inputs:?}");
}
