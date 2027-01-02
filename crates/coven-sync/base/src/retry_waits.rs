//! The shared retry schedule (§6.7, §21.2).
//!
//! Durable rows hold each wait's wall-clock deadline `T` and full wait `W`;
//! this owner keeps the monotonic timer a running session enforces: a wait
//! is over when the clock's elapsed time reaches its deadline or its timer
//! fires, whichever the clock reports first.
//! Opening arms `max(0, min(T - now, W))`, so a clock moved back cannot
//! stretch a wait and one moved forward can only shorten it. The provider
//! cooldown applies to every consumer of the store's connection: no
//! subject is due while it lasts, whatever its own wait, and an app retry
//! overrides only the subject's ordinary wait.

use crate::{PendingReason, SyncError};
use coven_database::{DbError, RetrySubject, RetryWait, StoreDatabase};
use coven_foundation::clock::ClockRef;
use coven_foundation::counted::{Count, CountWatch};
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::{retry_delay, ObjectPath, StorageError, StorageFailure};
use futures_util::FutureExt;
use std::{
    collections::{btree_map::Entry, BTreeMap},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

type Timer = futures_util::future::Shared<Pin<Box<dyn Future<Output = ()> + Send>>>;

/// A wake for the work an owner retries next.
pub type Wake = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The wait a reopened store arms for a persisted `T` and `W`.
pub(crate) fn restart_wait(not_before: SystemTime, now: SystemTime, wait: Duration) -> Duration {
    not_before.duration_since(now).unwrap_or(Duration::ZERO).min(wait)
}

/// One installation's retry schedule. Construct when the store opens and
/// inject the same owner into operations, file transfers, the sync loop and
/// every provider connection.
pub struct RetryWaits {
    clock: ClockRef,
    /// Absent for a read-only handle, whose cooldowns last for its session.
    database: Option<StoreDatabase>,
    /// Shared with the writer's steps that change what `coven_retry_effect`
    /// shows, which read the live cooldown as they change it
    /// (`retry_answer.rs`).
    state: Arc<Mutex<WaitSchedule>>,
    /// What each waiting operation's wait names, and whether it changed.
    evidence: Mutex<operation_evidence::OperationEvidence>,
    /// How many actions `app_actions` counts, read as each attempt begins
    /// (`connection_retry.rs`), and watched by the upload worker.
    app_actions: Count,
    /// Bumped whenever a failed attempt arms a new wait or an action counts, so
    /// an owner waiting on the earlier schedule plans again.
    rearmed: Count,
    /// The network reports, and how far each owner acted on them.
    network: network_report::Reports,
    /// The person's retry requests waiting for a pass (`retry_answer.rs`).
    requests: Mutex<retry_answer::RetryRequests>,
    /// Whether `coven_retry_effect` says sync is started, as its last step
    /// committed it: uploads run only then (§17.4).
    syncing: tokio::sync::watch::Sender<bool>,
    /// The reason last logged for each subject's failure.
    failures: crate::failure_log::FailureLog,
    /// The bug of a store-wide worker's panic that halted sync for the rest
    /// of this store's session (`sync_halted`), once one has.
    halted: tokio::sync::watch::Sender<Option<coven_foundation::task::Bug>>,
}

/// Hears sync start and stop, so the upload worker runs only while it is
/// started (`RetryWaits::syncing`, §17.4).
pub struct SyncingWatch(tokio::sync::watch::Receiver<bool>);

impl SyncingWatch {
    /// Resolves at the next start or stop; an error once the schedule is
    /// gone.
    pub async fn changed(&mut self) -> Result<(), tokio::sync::watch::error::RecvError> {
        self.0.changed().await
    }
}

#[derive(Default)]
struct WaitSchedule {
    armed: BTreeMap<RetrySubject, Armed>,
    /// The waits before storage is asked again whether an object is still
    /// there, by its path. They delay no work of their own, so nothing wakes
    /// for one. The person's retry ends the saved waits, and each is then
    /// armed anew from what was saved.
    presence: BTreeMap<ObjectPath, Armed>,
}

struct Armed {
    /// The persisted `T` this deadline enforces.
    not_before: SystemTime,
    /// Monotonic deadline and its timer; `None` waits for the app.
    timer: Option<(Duration, Timer)>,
    /// When the wait ends by the store's clock, fixed as it is armed so
    /// every report of one wait names one instant; the timer, not this,
    /// ends it. `None` without a timer, or when the clock cannot represent
    /// the instant.
    ends: Option<SystemTime>,
    /// Its owner has evaluated it since its wait ended, so the ended wait
    /// needs no further wake.
    seen: bool,
}

impl Armed {
    fn over(&self, elapsed: Duration) -> bool {
        self.timer
            .as_ref()
            .is_some_and(|(due, timer)| *due <= elapsed || timer.clone().now_or_never().is_some())
    }
}

impl RetryWaits {
    /// Arm every persisted wait with the restart rule (§6.7).
    pub async fn open(database: StoreDatabase, clock: ClockRef) -> Result<Self, DbError> {
        let waits = database.retry_waits().await?;
        let owner = Self {
            clock,
            database: Some(database),
            state: Arc::default(),
            evidence: Mutex::new(operation_evidence::OperationEvidence::new()),
            app_actions: Count::new(),
            rearmed: Count::new(),
            network: network_report::Reports::new(),
            requests: Mutex::new(retry_answer::RetryRequests::new()),
            failures: crate::failure_log::FailureLog::new(),
            syncing: tokio::sync::watch::channel(false).0,
            halted: tokio::sync::watch::channel(None).0,
        };
        for (subject, wait) in waits {
            let armed = owner.restarted(&wait);
            owner.lock().armed.insert(subject, armed);
        }
        owner.watch_persisted().await?;
        Ok(owner)
    }

    /// A read-only handle cannot persist: its cooldowns hold only its own requests.
    pub fn in_memory(clock: ClockRef) -> Self {
        Self {
            clock,
            database: None,
            state: Arc::default(),
            evidence: Mutex::new(operation_evidence::OperationEvidence::new()),
            app_actions: Count::new(),
            rearmed: Count::new(),
            network: network_report::Reports::new(),
            requests: Mutex::new(retry_answer::RetryRequests::new()),
            failures: crate::failure_log::FailureLog::new(),
            syncing: tokio::sync::watch::channel(false).0,
            halted: tokio::sync::watch::channel(None).0,
        }
    }

    /// Log that `subject` failed with `reason` because of `error`, when its
    /// reason appears or changes (`FailureLog::failed`). Returns whether it
    /// was logged.
    pub fn log_failure(
        &self,
        subject: impl Into<crate::failure_log::Logged>,
        reason: &PendingReason,
        error: &(dyn std::error::Error + 'static),
    ) -> bool {
        self.failures.failed(subject.into(), reason, error)
    }

    /// How many failures were logged so far.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn failures_logged(&self) -> usize {
        self.failures.count()
    }

    /// The subject's work advanced past a failure `ended` accepts: a later
    /// failure is new and logs again.
    pub fn failure_cleared(
        &self,
        subject: impl Into<crate::failure_log::Logged>,
        ended: impl Fn(&PendingReason) -> bool,
    ) {
        self.failures.cleared(&subject.into(), ended);
    }

    /// Forget the logged failures of pin requests not in `live`, which have
    /// ended.
    pub fn retain_kept_failures(&self, live: &std::collections::BTreeSet<i64>) {
        self.failures.retain_kept(live);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WaitSchedule> {
        lock_unpoisoned(&self.state)
    }

    fn cooling(state: &WaitSchedule, elapsed: Duration) -> bool {
        state.armed.get(&RetrySubject::Provider).is_some_and(|armed| !armed.over(elapsed))
    }

    /// The next wait after an unsuccessful attempt: the backoff continues
    /// from `previous`, and `T` is persisted with `W` before waiting.
    pub fn next(&self, previous: Option<&RetryWait>) -> Result<RetryWait, SyncError> {
        let failures = previous.map_or(0, |wait| wait.failures).saturating_add(1);
        self.ending_in(failures, retry_delay(failures - 1))
    }

    /// The wait after `failures` failures in a row, over once `wait` has
    /// passed from now.
    fn ending_in(&self, failures: u32, wait: Duration) -> Result<RetryWait, SyncError> {
        let not_before = self.clock.now().checked_add(wait).ok_or_else(|| {
            StorageFailure::InvalidConfiguration
                .with_source("clock cannot represent a retry deadline")
        })?;
        Ok(RetryWait { failures, not_before, wait })
    }

    /// The next wait of a download for an original that the computer keeping
    /// the store could not read (§20.3): one minute after the first failure,
    /// twice as long after each that follows, and never more than an hour. A
    /// person puts an original back in minutes or days, not seconds, and each
    /// try wakes their computer's disk.
    pub fn next_for_original(&self, previous: Option<&RetryWait>) -> Result<RetryWait, SyncError> {
        const LONGEST: Duration = Duration::from_secs(60 * 60);
        let failures = previous.map_or(0, |wait| wait.failures).saturating_add(1);
        let minutes = 1u64.checked_shl(failures - 1).unwrap_or(u64::MAX);
        let wait = Duration::from_secs(minutes.saturating_mul(60)).min(LONGEST);
        self.ending_in(failures, wait)
    }

    /// Enforce a persisted wait monotonically from now, by the restart rule:
    /// time that passed since its `T` was computed counts toward it, so it
    /// ends no later than the `T` it reports.
    pub fn arm(&self, subject: RetrySubject, wait: &RetryWait) {
        let armed = self.restarted(wait);
        self.lock().armed.insert(subject, armed);
        self.rearmed.raise();
    }

    /// The saved wait `saved`, armed from now by the restart rule.
    fn restarted(&self, saved: &RetryWait) -> Armed {
        let left = restart_wait(saved.not_before, self.clock.now(), saved.wait);
        self.armed(saved.not_before, left)
    }

    /// A wait enforcing `not_before`, over once `wait` has passed from now.
    fn armed(&self, not_before: SystemTime, wait: Duration) -> Armed {
        let timer = (self.clock.elapsed() + wait, self.clock.wait_out(wait).shared());
        let ends = self.clock.now().checked_add(wait);
        Armed { not_before, timer: Some(timer), ends, seen: false }
    }

    /// Hear sync start and stop, as `coven_retry_effect` commits it.
    pub fn syncing(&self) -> SyncingWatch {
        SyncingWatch(self.syncing.subscribe())
    }

    /// Whether sync is started now, as `coven_retry_effect` last committed
    /// it: starting and stopping write the row. A store opens stopped, and
    /// a read-only handle never starts.
    pub fn started(&self) -> bool {
        *self.syncing.borrow()
    }

    /// The bug that halted sync for the rest of this store's session, if
    /// one has (`sync_halted`).
    pub fn halted(&self) -> Option<coven_foundation::task::Bug> {
        self.halted.borrow().clone()
    }

    /// Resolves with the bug that halts sync, once one has: the connection's
    /// owner then ends as on its own panic.
    pub fn halt(
        &self,
    ) -> impl std::future::Future<Output = coven_foundation::task::Bug> + Send + 'static {
        let mut halted = self.halted.subscribe();
        async move {
            let bug = halted.wait_for(Option::is_some).await.ok().and_then(|bug| bug.clone());
            match bug {
                Some(bug) => bug,
                // The sender goes only with the store, and the owner with it.
                None => std::future::pending().await,
            }
        }
    }

    /// Changes whenever a failed attempt arms a new wait or an action counts.
    pub fn rearmed(&self) -> CountWatch {
        self.rearmed.watch()
    }

    /// How many times what permits a try has changed: new credentials, a
    /// new connection, as coven makes after an iCloud account change, or a
    /// start of sync. A connection failure that a person clears waits for the
    /// next (IO `Loop.acts`).
    pub fn app_actions(&self) -> u64 {
        self.app_actions.count()
    }

    /// Hear each action `app_actions` counts.
    pub fn app_actions_watch(&self) -> CountWatch {
        self.app_actions.watch()
    }

    /// Count one such action and wake the connection's owner, which plans
    /// again.
    pub(crate) fn count_app_action(&self) {
        self.app_actions.raise();
        self.rearmed.raise();
    }

    /// A wait that could not be persisted holds until the app retries; it is
    /// never permission to retry at once (§6.7).
    pub fn hold(&self, subject: RetrySubject) {
        self.lock().armed.insert(
            subject,
            Armed { not_before: SystemTime::UNIX_EPOCH, timer: None, ends: None, seen: false },
        );
    }

    /// The subject's work succeeded, changed or waits for the app instead.
    pub fn forget(&self, subject: RetrySubject) {
        self.lock().armed.remove(&subject);
    }

    /// The operation advanced or finished: its wait, the evidence its wait
    /// named and its logged failure all end.
    pub fn operation_advanced(&self, id: coven_database::OperationId) {
        self.clear_evidence(id);
        self.forget(RetrySubject::Operation(id));
        self.failures.cleared_operation(id);
    }

    /// The app retried the operation: its wait ends, and a later failure is
    /// new.
    pub fn retried(&self, id: coven_database::OperationId) {
        self.forget(RetrySubject::Operation(id));
        self.failures.cleared_operation(id);
    }

    /// Keep only the waits `keep` accepts: an owner lets go of those whose
    /// work has ended.
    pub fn retain(&self, keep: impl Fn(&RetrySubject) -> bool) {
        self.lock().armed.retain(|subject, _| keep(subject));
    }

    /// Forget the audiences' waits that are in none of `live`, whose
    /// audiences no longer wait.
    pub fn retain_audiences(&self, live: &std::collections::BTreeSet<i64>) {
        self.retain(|subject| match subject {
            RetrySubject::Audience(id) => live.contains(id),
            _ => true,
        });
    }

    /// Forget operation waits whose operations no longer exist.
    pub fn retain_operations(
        &self,
        live: &std::collections::BTreeSet<coven_database::OperationId>,
    ) {
        self.retain(|subject| match subject {
            RetrySubject::Operation(id) => live.contains(id),
            _ => true,
        });
        self.retain_evidence(live);
        self.failures.retain_operations(live);
    }

    /// Whether automatic work on the subject may start now, given its
    /// persisted wait. No subject is due while the provider cooldown lasts.
    /// An absent row means the work advanced or the app retried it, unless
    /// this session holds the subject because persisting its wait failed.
    /// An operation's wait can also end by evidence (`operation_evidence.rs`).
    pub fn due(&self, subject: RetrySubject, persisted: Option<&RetryWait>) -> bool {
        let elapsed = self.clock.elapsed();
        let Some(persisted) = persisted else {
            let mut state = self.lock();
            if state.armed.get(&subject).is_some_and(|armed| armed.timer.is_none()) {
                return false;
            }
            state.armed.remove(&subject);
            return !Self::cooling(&state, elapsed);
        };
        // The persisted wait is enforced in this session, and read, under
        // one lock: between two locks another owner could forget it.
        let mut state = self.lock();
        let armed = self.enforcing(&mut state.armed, subject, persisted);
        let over = armed.over(elapsed);
        armed.seen |= over;
        !Self::cooling(&state, elapsed) && over
    }

    /// The wait in `waits` that enforces `persisted` for `key`: a row armed
    /// before this session, or replaced since, is armed by the restart rule.
    fn enforcing<'waits, K: Ord>(
        &self,
        waits: &'waits mut BTreeMap<K, Armed>,
        key: K,
        persisted: &RetryWait,
    ) -> &'waits mut Armed {
        match waits.entry(key) {
            Entry::Occupied(entry) => {
                let armed = entry.into_mut();
                if armed.not_before != persisted.not_before && armed.timer.is_some() {
                    *armed = self.restarted(persisted);
                }
                armed
            }
            Entry::Vacant(entry) => entry.insert(self.restarted(persisted)),
        }
    }

    /// Whether storage may be asked again whether the object at `path` is
    /// still there: `persisted`, the wait saved with it, is over or there is
    /// none, and no provider cooldown lasts (§17.10).
    pub fn presence_due(&self, path: &ObjectPath, persisted: Option<&RetryWait>) -> bool {
        let elapsed = self.clock.elapsed();
        let mut state = self.lock();
        let over = persisted.is_none_or(|persisted| {
            self.enforcing(&mut state.presence, path.clone(), persisted).over(elapsed)
        });
        over && !Self::cooling(&state, elapsed)
    }

    /// Enforce `wait`, just saved with the object at `path`, from now.
    pub fn arm_presence(&self, path: &ObjectPath, wait: &RetryWait) {
        let armed = self.restarted(wait);
        self.lock().presence.insert(path.clone(), armed);
    }

    /// The object at `path` is gone, or its record is: its wait ends.
    pub fn forget_presence(&self, path: &ObjectPath) {
        self.lock().presence.remove(path);
    }

    /// The owner evaluated the subject's work without running it, e.g.
    /// because its condition waits for the app: an ended wait needs no wake.
    pub fn seen(&self, subject: RetrySubject) {
        let elapsed = self.clock.elapsed();
        if let Some(armed) = self.lock().armed.get_mut(&subject) {
            armed.seen |= armed.over(elapsed);
        }
    }

    /// The live provider cooldown's remaining wait.
    pub fn cooldown(&self) -> Option<Duration> {
        let elapsed = self.clock.elapsed();
        let state = self.lock();
        let armed = state.armed.get(&RetrySubject::Provider)?;
        if armed.over(elapsed) {
            return None;
        }
        let (due, _) = armed.timer.as_ref()?;
        Some(due.saturating_sub(elapsed).max(Duration::from_nanos(1)))
    }

    /// How long until the subject's own wait is over, cooldown aside; `None`
    /// when it waits on no timer.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn remaining(&self, subject: RetrySubject) -> Option<Duration> {
        let elapsed = self.clock.elapsed();
        let state = self.lock();
        let armed = state.armed.get(&subject)?;
        let (due, _) = armed.timer.as_ref()?;
        Some(if armed.over(elapsed) { Duration::ZERO } else { due.saturating_sub(elapsed) })
    }

    /// End one subject's wait now, as the person's retry ends every ordinary
    /// wait (§6.7): it keeps its failure count, so the next failure continues
    /// the backoff, and is saved ended, so no reopen arms it again. A wait
    /// this session holds because saving it failed is released. The provider
    /// cooldown holds.
    pub async fn end_wait(&self, subject: RetrySubject) -> Result<(), SyncError> {
        let Some(database) = &self.database else {
            self.forget(subject);
            return Ok(());
        };
        let select = move |waits: &[(RetrySubject, RetryWait)],
                           _: &[crate::PendingRecord],
                           _: &[coven_database::FileUpload],
                           _: &[coven_database::PinRequest]| {
            waits
                .iter()
                .filter(|(held, wait)| *held == subject && !wait.wait.is_zero())
                .map(|(held, _)| *held)
                .collect()
        };
        match database
            .end_retry_waits::<crate::PendingRecord>(self.clock.now(), select)
            .await?
            .first()
        {
            Some((subject, wait)) => self.arm(*subject, wait),
            None => self.forget(subject),
        }
        Ok(())
    }

    /// How long until the earliest armed subject `matching` is due by its
    /// deadline, cooldown included; `None` when nothing it covers waits on a timer.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn next_due(&self, matching: impl Fn(&RetrySubject) -> bool) -> Option<Duration> {
        let elapsed = self.clock.elapsed();
        let state = self.lock();
        let cooldown = state
            .armed
            .get(&RetrySubject::Provider)
            .and_then(|armed| armed.timer.as_ref())
            .map_or(Duration::ZERO, |(due, _)| *due);
        state
            .armed
            .iter()
            .filter(|(subject, _)| **subject != RetrySubject::Provider && matching(subject))
            .filter_map(|(_, armed)| armed.timer.as_ref())
            .map(|(due, _)| (*due).max(cooldown).saturating_sub(elapsed))
            .min()
    }

    /// Resolves when the earliest armed subject `matching` is due: its timer
    /// and any live provider cooldown have both fired. A wait that ended
    /// after its owner last evaluated it wakes at once; one the owner has
    /// evaluated since wakes nothing until new evidence or a new wait.
    /// `None` when nothing it covers waits on a timer.
    pub fn next_wake(&self, matching: impl Fn(&RetrySubject) -> bool) -> Option<Wake> {
        let elapsed = self.clock.elapsed();
        let state = self.lock();
        let earliest = state
            .armed
            .iter()
            .filter(|(subject, armed)| {
                **subject != RetrySubject::Provider
                    && matching(subject)
                    && !(armed.seen && armed.over(elapsed))
            })
            .filter_map(|(_, armed)| armed.timer.clone())
            .min_by_key(|(due, _)| *due)?;
        let cooldown = state
            .armed
            .get(&RetrySubject::Provider)
            .filter(|armed| !armed.over(elapsed))
            .and_then(|armed| armed.timer.clone());
        Some(Box::pin(async move {
            earliest.1.await;
            if let Some((_, cooldown)) = cooldown {
                cooldown.await;
            }
        }))
    }

    /// Resolves when the live provider cooldown ends.
    pub fn cooldown_wake(&self) -> Option<Wake> {
        let elapsed = self.clock.elapsed();
        let state = self.lock();
        let armed =
            state.armed.get(&RetrySubject::Provider).filter(|armed| !armed.over(elapsed))?;
        let (_, timer) = armed.timer.clone()?;
        Some(Box::pin(timer))
    }

    /// Persist the subject's next wait after an unsuccessful attempt, then
    /// enforce it. A persistence failure holds the subject for the app.
    pub async fn fail(
        &self,
        subject: RetrySubject,
        previous: Option<&RetryWait>,
    ) -> Result<(), SyncError> {
        let wait = self.next(previous)?;
        let Some(database) = &self.database else {
            self.arm(subject, &wait);
            return Ok(());
        };
        match database.record_retry(subject, wait).await {
            Ok(()) => {
                self.arm(subject, &wait);
                Ok(())
            }
            Err(error) => {
                self.hold(subject);
                Err(error.into())
            }
        }
    }
}

#[async_trait::async_trait]
impl coven_storage::Cooldown for RetryWaits {
    fn remaining(&self) -> Option<Duration> {
        self.cooldown()
    }

    /// Arm first, so no consumer in this session retries, then persist it
    /// with what it makes a retry do, in one transaction
    /// (`retry_answer.rs`). A cooldown never shortens one already live.
    async fn record(&self, wait: Duration) -> Result<(), StorageError> {
        if self.cooldown().is_some_and(|remaining| remaining >= wait) {
            return Ok(());
        }
        let not_before = self.clock.now().checked_add(wait).ok_or_else(|| {
            StorageFailure::InvalidConfiguration.with_source("clock cannot represent a cooldown")
        })?;
        let cooldown = RetryWait { failures: 0, not_before, wait };
        self.arm(RetrySubject::Provider, &cooldown);
        match &self.database {
            Some(database) => database
                .record_cooldown(cooldown, self.live_cooldown())
                .await
                .map_err(|error| match error {
                    coven_database::DbError::Bug(bug) => bug.into(),
                    error => StorageFailure::File.with_source(error),
                }),
            None => Ok(()),
        }
    }
}

#[path = "operation_evidence.rs"]
mod operation_evidence;

#[path = "network_report.rs"]
mod network_report;
pub use network_report::Ending;
pub use network_report::NetworkOwner;

#[path = "retry_answer.rs"]
mod retry_answer;
pub use retry_answer::{PassRequests, RetryAnswer, RetryEffect, RetryOutcome};

#[cfg(test)]
#[path = "retry_waits_tests.rs"]
pub(crate) mod tests;
