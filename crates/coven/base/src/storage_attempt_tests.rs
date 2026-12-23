//! The connection attempts of a started loop, run on a database and the retry
//! waits against a connection the test answers for: backoff, holds, what
//! retries hear, and how stopping ends them (§6.7, E5).

use super::*;
use crate::test_support::{answer, failed, TestStore};
use coven_foundation::clock::{within, Clock, FixedClock};
use coven_sync::{
    PassFailure, PendingRecord, PendingSubject, RequiredUpdate, RetryAnswer, RetryEffect,
    RetryOutcome, RetryWaits, StatusFailure, SyncFailure,
};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, UNIX_EPOCH};
use tokio::sync::{oneshot, watch, MutexGuard};

/// The connection an attempt connects, which answers as the test sets it.
struct Target {
    /// What the next attempt fails with.
    failure: std::sync::Mutex<Option<SyncError>>,
    /// Panic in the next attempt, as a bug in connecting would.
    panics: AtomicBool,
    /// Say the next attempt is connecting, then wait to be resumed.
    held: std::sync::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    connections: watch::Sender<usize>,
    loops_started: watch::Sender<usize>,
    connected: tokio::sync::Mutex<bool>,
}

impl Connects for Target {
    type Held<'a> = HeldTarget<'a>;

    fn awaited(
        &self,
        attempt: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        attempt
    }

    async fn hold(&self) -> Self::Held<'_> {
        HeldTarget { target: self, connected: self.connected.lock().await }
    }

    async fn location(&self) -> Result<Option<StorageConfig>, SyncError> {
        Ok(Some(StorageConfig::S3 {
            bucket: "household".into(),
            region: "us-east-1".into(),
            endpoint: None,
            profile: None,
        }))
    }
}

struct HeldTarget<'a> {
    target: &'a Target,
    connected: MutexGuard<'a, bool>,
}

impl HeldConnection for HeldTarget<'_> {
    fn is_connected(&self) -> bool {
        *self.connected
    }

    async fn connect(&mut self) -> Result<(), SyncError> {
        self.target.connections.send_modify(|connections| *connections += 1);
        let gate = self.target.held.lock().unwrap().take();
        if let Some((entered, resume)) = gate {
            entered.send(()).unwrap();
            resume.await.unwrap();
        }
        assert!(!self.target.panics.swap(false, Ordering::SeqCst), "connecting panicked");
        if let Some(failure) = self.target.failure.lock().unwrap().take() {
            return Err(failure);
        }
        *self.connected = true;
        Ok(())
    }

    async fn start_loop(&mut self) -> Option<Result<(), SyncError>> {
        if !*self.connected {
            return None;
        }
        self.target.loops_started.send_modify(|started| *started += 1);
        Some(Ok(()))
    }
}

struct Fixture {
    store: TestStore,
    clock: Arc<FixedClock>,
    waits: Arc<RetryWaits>,
    attempts: Arc<ConnectionAttempts>,
    target: Arc<Target>,
}

impl Fixture {
    async fn new() -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        Self::open(TestStore::new().await, clock).await
    }

    async fn open(store: TestStore, clock: Arc<FixedClock>) -> Self {
        let waits = RetryWaits::open(store.database.clone(), clock.clone()).await.unwrap();
        let waits = Arc::new(waits);
        let attempts = Arc::new(ConnectionAttempts::new(store.database.clone(), waits.clone()));
        let target = Arc::new(Target {
            failure: Default::default(),
            panics: Default::default(),
            held: Default::default(),
            connections: watch::channel(0).0,
            loops_started: watch::channel(0).0,
            connected: Default::default(),
        });
        Self { store, clock, waits, attempts, target }
    }

    /// Close the store and open it again, as the app's next launch does.
    async fn reopen(self) -> Self {
        self.attempts.end().await.unwrap();
        let Self { store, clock, waits, attempts, target: _ } = self;
        drop((waits, attempts));
        Self::open(store.reopen().await, clock).await
    }

    /// Start connecting, or tell the attempt under way, as starting sync does.
    async fn start(&self) -> Result<(), SyncError> {
        if self.attempts.under_way().await {
            return Ok(self.attempts.started_again().await?);
        }
        self.attempts.begin(self.target.clone()).await
    }

    fn fail_next(&self, failure: SyncError) {
        *self.target.failure.lock().unwrap() = Some(failure);
    }

    /// Hold the next attempt as it connects: the first answer says it is
    /// there, and the second lets it go on.
    fn hold_next(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, entering) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *self.target.held.lock().unwrap() = Some((entered, resumed));
        (entering, resume)
    }

    fn advance(&self, duration: Duration) {
        self.clock.set(self.clock.now() + duration);
    }

    fn connections(&self) -> usize {
        *self.target.connections.borrow()
    }

    /// Wait until an attempt has connected and started the loop.
    async fn connected(&self) {
        let mut started = self.target.loops_started.subscribe();
        within(started.wait_for(|started| *started > 0))
            .await
            .expect("an attempt connects")
            .unwrap();
    }

    /// Wait until the last pass is one `expected` accepts.
    async fn last_pass(&self, expected: impl FnMut(&Option<LastPass>) -> bool) -> Option<LastPass> {
        LastPass::follow(&self.store.database).wait_for(expected).await
    }

    async fn effect(&self) -> RetryEffect {
        RetryEffect::follow(&self.store.database).latest().await
    }

    async fn retry(&self) -> RetryAnswer {
        self.waits.retry_requested().await.unwrap()
    }

    async fn wait(&self) -> Option<coven_database::RetryWait> {
        self.store.database.retry_wait(coven_database::RetrySubject::Sync).await.unwrap()
    }
}

fn storage(failure: StorageFailure) -> SyncError {
    StorageError::from(failure).into()
}

/// A network failure that received no reply.
fn unanswered() -> SyncError {
    let source = std::io::Error::new(std::io::ErrorKind::NotConnected, "offline");
    StorageFailure::Network.with_source(source).into()
}

/// A network failure whose text names its attempt, so the last pass each
/// attempt leaves differs from the one before.
fn attempt_failure(attempt: u32) -> SyncError {
    StorageFailure::Network.with_source(format!("attempt {attempt}")).into()
}

async fn attempt_failed(f: &Fixture, attempt: u32) {
    let text = format!("attempt {attempt}");
    f.last_pass(|last| {
        matches!(last, Some(LastPass::Offline { error, .. } | LastPass::Failed { error, .. }) if error.contains(&text))
    })
    .await;
}

#[tokio::test]
async fn a_failed_attempt_shows_in_the_status_and_connects_after_its_backoff() {
    let f = Fixture::new().await;
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    f.last_pass(|last| {
        matches!(last, Some(LastPass::Failed { failure: StatusFailure::Storage(failure), .. } | LastPass::Offline { failure, .. })
            if *failure == StorageFailure::Network)
    })
    .await;
    f.advance(Duration::from_secs(30));
    f.connected().await;
    f.attempts.end().await.unwrap();
}

/// A custody failure clears by itself, as a locked keychain does once
/// unlocked: the attempt after the backoff reads the credentials again (§19.1).
#[tokio::test]
async fn a_custody_failure_is_tried_again_after_its_backoff() {
    let f = Fixture::new().await;
    f.fail_next(SyncError::SecureStorage(KeyError::Unavailable("the keychain is locked".into())));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    assert!(f.wait().await.is_some());
    f.advance(Duration::from_secs(30));
    f.connected().await;
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn a_repeated_start_keeps_the_attempt_waiting_in_backoff() {
    let f = Fixture::new().await;
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    f.start().await.unwrap();
    f.advance(Duration::from_secs(30));
    f.connected().await;
    assert_eq!(f.connections(), 2);
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn a_start_after_a_stop_during_backoff_owns_a_replacement_attempt() {
    let f = Fixture::new().await;
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    f.attempts.end().await.unwrap();
    f.start().await.unwrap();
    f.advance(Duration::from_secs(30));
    f.connected().await;
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn stopping_a_failing_attempt_does_not_wait_for_its_backoff() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    entering.await.unwrap();
    let attempts = f.attempts.clone();
    let stopping = tokio::spawn(async move { attempts.end().await });
    resume.send(()).unwrap();
    within(stopping)
        .await
        .expect("stopping must wake an attempt even while its request is in flight")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn connection_backoff_keeps_its_deadline_and_exponent_across_reopening() {
    let f = Fixture::new().await;
    f.fail_next(attempt_failure(1));
    f.start().await.unwrap();
    attempt_failed(&f, 1).await;
    for failures in 1..=4 {
        let wait = f.wait().await.expect("persisted connection wait");
        assert_eq!(wait.failures, failures);
        assert_eq!(wait.wait, Duration::from_secs(1 << (failures - 1)));
        if failures < 4 {
            // Each attempt's failure names it, so the one shown is its own;
            // the attempt records its wait before it.
            f.fail_next(attempt_failure(failures + 1));
            f.advance(wait.wait);
            attempt_failed(&f, failures + 1).await;
        }
    }
    let persisted = f.wait().await.unwrap();
    f.advance(Duration::from_secs(4));
    let f = f.reopen().await;
    assert_eq!(f.wait().await, Some(persisted));
    f.fail_next(attempt_failure(5));
    f.start().await.unwrap();
    f.advance(Duration::from_secs(3));
    f.attempts.parked().await;
    assert_eq!(f.connections(), 0, "four seconds remain after reopening");
    f.advance(Duration::from_secs(1));
    attempt_failed(&f, 5).await;
    let next = f.wait().await.unwrap();
    assert_eq!(next.failures, 5);
    assert_eq!(next.wait, Duration::from_secs(16));
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn an_unanswered_failure_is_offline() {
    let f = Fixture::new().await;
    f.fail_next(unanswered());
    f.start().await.unwrap();
    let shown = f.last_pass(failed).await;
    assert!(
        matches!(shown, Some(LastPass::Offline { failure: StorageFailure::Network, .. })),
        "{shown:?}"
    );
    f.attempts.end().await.unwrap();
}

/// `failure`, which a person clears, is not tried again by time, but by new
/// credentials.
async fn waits_for_new_credentials(failure: StorageFailure) {
    let f = Fixture::new().await;
    f.fail_next(storage(failure));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    assert!(f.wait().await.is_none());
    f.advance(Duration::from_secs(600));
    f.attempts.parked().await;
    assert_eq!(f.connections(), 1, "{failure:?} must not retry by time");
    // New credentials are a new connection to try.
    f.waits.connection_changed();
    f.connected().await;
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn an_authentication_failure_waits_for_new_credentials_without_a_timer() {
    waits_for_new_credentials(StorageFailure::Authentication).await;
}

#[tokio::test]
async fn a_protocol_failure_waits_for_new_credentials_without_a_timer() {
    waits_for_new_credentials(StorageFailure::Protocol).await;
}

/// Storage refuses Dan permission. Each start tries once more, since he may
/// have fixed the permission at the provider: the first is refused again, and
/// the second connects.
#[tokio::test]
async fn each_start_tries_a_refused_permission_once_more() {
    let f = Fixture::new().await;
    f.fail_next(storage(StorageFailure::PermissionDenied));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    f.attempts.parked().await;
    f.fail_next(storage(StorageFailure::PermissionDenied));
    f.start().await.unwrap();
    f.attempts.parked().await;
    assert_eq!(f.connections(), 2);
    assert_eq!(f.effect().await, RetryEffect::Failed);
    f.start().await.unwrap();
    f.connected().await;
    assert_eq!(f.connections(), 3);
    f.attempts.end().await.unwrap();
}

/// Dan fixes the permission and starts sync while an attempt's refused
/// request is still in flight: that attempt fails, and another connects with
/// no further start (IO `start_during_pass_retries`).
#[tokio::test]
async fn a_start_during_a_refused_attempt_is_tried_after_it() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::PermissionDenied));
    f.start().await.unwrap();
    entering.await.unwrap();
    f.start().await.unwrap();
    resume.send(()).unwrap();
    f.connected().await;
    assert_eq!(f.connections(), 2);
    f.attempts.end().await.unwrap();
}

#[tokio::test]
async fn stopping_an_inflight_failure_preserves_its_delay_for_the_next_start() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    entering.await.unwrap();
    let attempts = f.attempts.clone();
    let stopping = tokio::spawn(async move { attempts.end().await });
    resume.send(()).unwrap();
    stopping.await.unwrap().unwrap();
    f.start().await.unwrap();
    assert_eq!(f.wait().await.unwrap().wait, Duration::from_secs(1));
    f.advance(Duration::from_secs(1));
    f.connected().await;
    f.attempts.end().await.unwrap();
}

/// An attempt already running when Ana and Ben pull to refresh fails, but it
/// started before they asked: the next attempt connects, and leaves both
/// requests to the loop's first pass (IO `concurrent_requests_share`).
#[tokio::test]
async fn retries_during_an_attempt_share_the_next_pass() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    entering.await.unwrap();
    let ana = f.retry().await;
    let ben = f.retry().await;
    resume.send(()).unwrap();
    f.connected().await;
    let finished_at = f.clock.now();
    let pass = f.waits.begin_pass().await.unwrap().expect("the loop's first pass may run");
    pass.answer(&RetryOutcome::Synced { finished_at });
    for outcome in [answer(ana).await, answer(ben).await] {
        assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    }
    // The failed attempt and one more, for both requests.
    assert_eq!(f.connections(), 2);
    f.attempts.end().await.unwrap();
}

/// A failed attempt answers with its cause; a failure a person clears
/// answers with itself at once, making no attempt.
#[tokio::test]
async fn failed_and_held_attempts_answer_failed_with_their_cause() {
    let f = Fixture::new().await;
    f.fail_next(unanswered());
    f.start().await.unwrap();
    f.last_pass(failed).await;
    f.fail_next(unanswered());
    let outcome = answer(f.retry().await).await;
    assert!(matches!(outcome, RetryOutcome::Failed(PassFailure::Offline { .. })), "{outcome:?}");
    f.fail_next(storage(StorageFailure::Authentication));
    let outcome = answer(f.retry().await).await;
    assert!(refused_key(&outcome), "{outcome:?}");
    let connections = f.connections();
    let outcome = answer(f.retry().await).await;
    assert!(refused_key(&outcome), "{outcome:?}");
    assert_eq!(f.connections(), connections);
    f.attempts.end().await.unwrap();
}

fn refused_key(outcome: &RetryOutcome) -> bool {
    matches!(outcome, RetryOutcome::Failed(PassFailure::Failed {
        error: SyncFailure::Storage(error)
    }) if error.failure() == StorageFailure::Authentication)
}

/// Stopping answers a retry still waiting `NotSyncing`, and leaves the attempt
/// already running to answer its own; so does asking while stopped (IO
/// `stop_lets_pass_answer`, `stopped_answers_at_once`).
#[tokio::test]
async fn stopping_answers_waiting_retries_not_syncing() {
    let f = Fixture::new().await;
    let outcome = answer(f.retry().await).await;
    assert!(matches!(outcome, RetryOutcome::NotSyncing), "{outcome:?}");
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    f.last_pass(failed).await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::Network));
    // This retry ends the backoff; the attempt it starts takes it.
    let taken = f.retry().await;
    entering.await.unwrap();
    let waiting = f.retry().await;
    // Stopping answers the waiting retry before the attempt it waits for ends.
    let attempts = f.attempts.clone();
    let stopping = tokio::spawn(async move { attempts.end().await });
    let outcome = answer(waiting).await;
    assert!(matches!(outcome, RetryOutcome::NotSyncing), "{outcome:?}");
    resume.send(()).unwrap();
    let outcome = answer(taken).await;
    assert!(matches!(outcome, RetryOutcome::Failed(_)), "{outcome:?}");
    stopping.await.unwrap().unwrap();
    let outcome = answer(f.retry().await).await;
    assert!(matches!(outcome, RetryOutcome::NotSyncing), "{outcome:?}");
}

/// The upload worker panics while an attempt waits out its backoff: the
/// attempt ends on the halt, the last pass is failed with the halt's bug, and
/// no attempt runs after it to write over it; a start fails with the bug (E15,
/// IO `halt`).
#[tokio::test]
async fn a_halt_ends_a_waiting_attempt() {
    let f = Fixture::new().await;
    f.fail_next(attempt_failure(1));
    f.start().await.unwrap();
    attempt_failed(&f, 1).await;
    f.attempts.parked().await;
    f.fail_next(attempt_failure(2));
    let bug = crate::task::Bug::new("the upload worker", "the upload of a photo broke");
    f.waits.sync_halted(bug.clone()).await.unwrap();
    // Past the attempt's backoff: an attempt still running would try again.
    f.advance(Duration::from_secs(600));
    f.attempts.parked().await;
    assert_eq!(f.connections(), 1, "an attempt ran after the halt");
    let shown = f.last_pass(|last| matches!(last, Some(LastPass::Failed { .. }))).await;
    let Some(LastPass::Failed { error, .. }) = shown else { panic!("no failure shown") };
    assert!(error.contains(&bug.message), "{error}");
    let started = f.start().await;
    assert!(
        matches!(&started, Err(SyncError::WorkerFailed(heard)) if heard == &bug),
        "{started:?}"
    );
    f.attempts.end().await.unwrap();
}

/// A panic connecting answers the retries it took, reaches the app's bug sink
/// and shows as the last pass (E15).
#[tokio::test]
async fn a_panicking_attempt_reaches_the_apps_bug_sink() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.start().await.unwrap();
    entering.await.unwrap();
    let retried = f.retry().await;
    f.target.panics.store(true, Ordering::SeqCst);
    resume.send(()).unwrap();
    let outcome = answer(retried).await;
    let RetryOutcome::Failed(PassFailure::Failed { error: SyncFailure::Other(error) }) = &outcome
    else {
        panic!("the retry heard no failure: {outcome:?}");
    };
    let [bug] = <[_; 1]>::try_from(f.store.bugs.take()).expect("the sink heard the one bug");
    assert_eq!(
        (bug.operation, bug.message.as_str()),
        ("connect to storage", "connecting panicked")
    );
    assert_eq!(
        bug.location.as_ref().map(|at| at.file.as_str()),
        Some(file!()),
        "the bug names where connecting panicked"
    );
    assert!(
        matches!(error.downcast_ref::<SyncError>(), Some(SyncError::WorkerFailed(heard)) if *heard == bug),
        "{error:?}"
    );
    f.last_pass(|last| {
        matches!(last, Some(LastPass::Failed { error, .. }) if error.contains("connecting panicked"))
    })
    .await;
    f.attempts.end().await.unwrap();
}

/// Saving a failed attempt's wait fails on a bug: it reaches the sink once
/// (E15).
#[tokio::test]
async fn a_bug_saving_a_failed_attempts_wait_reaches_the_sink() {
    let f = Fixture::new().await;
    let (entering, resume) = f.hold_next();
    f.fail_next(storage(StorageFailure::Network));
    f.start().await.unwrap();
    entering.await.unwrap();
    f.store.database.test_panic_in_next_write("the connection's wait broke").await.unwrap();
    resume.send(()).unwrap();
    let bug = within(f.store.bugs.next()).await.expect("the sink hears it");
    assert_eq!(bug.message, "the connection's wait broke");
    f.attempts.end().await.unwrap();
    assert!(f.store.bugs.take().is_empty(), "the sink heard the bug once");
}

/// An attempt publishes what a retry would do. An offline backoff leaves a
/// pass: Carol's retry ends it and the attempt it runs answers her. An
/// authentication failure is published before she hears of it, and her next
/// retry is answered with it, making no attempt. Stopping publishes that sync
/// isn't running, as the retry answers then.
#[tokio::test]
async fn an_attempt_publishes_what_its_retries_get() {
    let f = Fixture::new().await;
    assert_eq!(f.effect().await, RetryEffect::NotSyncing);
    f.fail_next(unanswered());
    f.start().await.unwrap();
    f.last_pass(failed).await;
    assert_eq!(f.effect().await, RetryEffect::Pass);
    f.fail_next(storage(StorageFailure::Authentication));
    let outcome = answer(f.retry().await).await;
    assert!(refused_key(&outcome), "{outcome:?}");
    assert_eq!(f.effect().await, RetryEffect::Failed);
    let connections = f.connections();
    let outcome = answer(f.retry().await).await;
    assert!(refused_key(&outcome), "{outcome:?}");
    assert_eq!(f.connections(), connections);
    f.attempts.end().await.unwrap();
    assert_eq!(f.effect().await, RetryEffect::NotSyncing);
    let outcome = answer(f.retry().await).await;
    assert!(matches!(outcome, RetryOutcome::NotSyncing), "{outcome:?}");
}

/// Dan's key is refused, so his start fails on a failure a person
/// clears. He stops sync and starts it again, which tries the key again: it is
/// refused the same way and ends as the first did, with the same last pass.
/// His app's live query of the retry effect still hears the stop and the
/// start, since each changes whether sync runs (E5).
#[tokio::test]
async fn a_live_query_hears_a_start_held_for_the_reason_the_last_was() {
    let f = Fixture::new().await;
    let mut effect = RetryEffect::follow(&f.store.database);
    f.fail_next(storage(StorageFailure::Authentication));
    f.start().await.unwrap();
    let held = f.last_pass(failed).await;
    effect.wait_for(|effect| *effect == RetryEffect::Failed).await;
    f.attempts.end().await.unwrap();
    effect.wait_for(|effect| *effect == RetryEffect::NotSyncing).await;
    f.fail_next(storage(StorageFailure::Authentication));
    f.start().await.unwrap();
    // The new attempt is a pass the row lets run, and the refusal holds it
    // again.
    within(f.target.connections.subscribe().wait_for(|made| *made > 1))
        .await
        .expect("the new start connects")
        .unwrap();
    effect.wait_for(|effect| *effect == RetryEffect::Failed).await;
    assert_eq!(f.last_pass(failed).await, held);
    f.attempts.end().await.unwrap();
}

/// Eve's connection last failed for an update of her app, which no retry
/// clears, and her app stopped after the failure was saved but before the
/// status showed it. When she starts sync again, the attempt shows the
/// failure, and publishes that a retry would fail before it does: no moment of
/// the start shows the failure while a retry still says sync isn't running.
#[tokio::test]
async fn a_held_start_publishes_its_effect_before_its_status() {
    let f = Fixture::new().await;
    let update = RequiredUpdate::CovenFormat { version: u16::MAX };
    f.store
        .database
        .record_pending(PendingRecord::new(
            PendingSubject::Connection,
            PendingReason::UpdateRequired(update),
        ))
        .await
        .unwrap();
    let mut followed: coven_database::test_utils::Followed<
        (Option<Vec<u8>>, String),
        coven_database::DbError,
    > = coven_database::test_utils::Followed::new(
        f.store.database.subscribe(
            coven_database::test_utils::LiveSql::of(
                "SELECT s.last_pass,e.effect FROM coven_sync_status AS s,coven_retry_effect AS e",
                |r| Ok((r.get::<_, Option<Vec<u8>>>(0)?, r.get::<_, String>(1)?)),
            )
            .one(),
        ),
    );
    let (before, effect) = followed.next().await;
    assert_eq!(effect, "not_syncing");
    f.start().await.unwrap();
    loop {
        let (last_pass, effect): (Option<Vec<u8>>, String) = followed.next().await;
        if last_pass != before {
            assert_eq!(effect, "failed", "{last_pass:?}");
            break;
        }
    }
    f.attempts.end().await.unwrap();
}

/// Two attempts answered 429 with a one-second Retry-After leave a two-second
/// connection backoff that outlasts the cooldown. Dan stops and starts sync,
/// so the connection's first attempt waits them out. When the cooldown ends,
/// the effect is a pass again with no one asking, though the backoff still
/// holds the attempt: his retry would end it, and it does.
#[tokio::test]
async fn the_first_attempt_publishes_a_cooldowns_end_within_its_backoff() {
    let f = Fixture::new().await;
    let second = Duration::from_secs(1);
    let mut effect = RetryEffect::follow(&f.store.database);
    for attempt in 1..=2 {
        // The provider's answer records its cooldown before the attempt
        // fails with it.
        let (entering, resume) = f.hold_next();
        f.fail_next(storage(StorageFailure::RateLimited));
        match attempt {
            1 => f.start().await.unwrap(),
            _ => f.advance(second),
        }
        entering.await.unwrap();
        coven_storage::Cooldown::record(f.waits.as_ref(), second).await.unwrap();
        resume.send(()).unwrap();
        let cooling = RetryEffect::CoolingDown { until: f.clock.now() + second };
        effect.wait_for(|effect| *effect == cooling).await;
        // The cooldown shows before the attempt has failed: advancing the
        // clock then would move the wait the failure records with it.
        f.attempts.parked().await;
    }
    f.attempts.end().await.unwrap();
    let backoff = f.wait().await.unwrap();
    assert_eq!((backoff.failures, backoff.wait), (2, Duration::from_secs(2)));
    assert_eq!(f.effect().await, RetryEffect::NotSyncing);
    f.start().await.unwrap();
    let until = f.clock.now() + second;
    effect.wait_for(|effect| *effect == RetryEffect::CoolingDown { until }).await;
    // Starting publishes the cooldown before the attempt plans; it plans
    // and waits, so the cooldown ends while it waits.
    f.attempts.parked().await;
    let connections = f.connections();
    f.advance(second);
    effect.wait_for(|effect| *effect == RetryEffect::Pass).await;
    assert_eq!(f.connections(), connections, "the backoff still holds the attempt");
    let retried = f.retry().await;
    f.connected().await;
    let finished_at = f.clock.now();
    let pass = f.waits.begin_pass().await.unwrap().expect("the loop's first pass may run");
    pass.answer(&RetryOutcome::Synced { finished_at });
    let outcome = answer(retried).await;
    assert!(matches!(outcome, RetryOutcome::Synced { .. }), "{outcome:?}");
    f.attempts.end().await.unwrap();
}
