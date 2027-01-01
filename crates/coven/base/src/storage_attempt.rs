//! The started loop's connection attempts: one task at a time, which
//! connects under the connection backoff until it succeeds or a later start,
//! stop or close supersedes it. While it lives, reads and pins that need
//! storage wait (§17.7).

use super::*;
use coven_foundation::locks::lock_unpoisoned;
use std::future::Future;

/// What a connection attempt connects.
pub(super) trait Connects: Send + Sync + 'static {
    /// The connection, which the attempt holds from before it plans until its
    /// loop has started.
    type Held<'a>: HeldConnection;

    /// `attempt`, with reads and pins that need storage waiting from this
    /// call until it ends.
    fn awaited(
        &self,
        attempt: impl Future<Output = ()> + Send + 'static,
    ) -> impl Future<Output = ()> + Send + 'static;

    fn hold(&self) -> impl Future<Output = Self::Held<'_>> + Send;

    /// Where the attempt connects, if storage is set up.
    fn location(&self) -> impl Future<Output = Result<Option<StorageConfig>, SyncError>> + Send;
}

/// A connection while no one else may change it.
pub(super) trait HeldConnection: Send {
    /// Whether the connection is made already, as a call that needed it
    /// while the attempt waited makes it.
    fn is_connected(&self) -> bool;

    fn connect(&mut self) -> impl Future<Output = Result<(), SyncError>> + Send;

    /// Start the connection's loop; `None` when no connection is made.
    fn start_loop(&mut self) -> impl Future<Output = Option<Result<(), SyncError>>> + Send;
}

struct Attempt {
    epoch: u64,
    task: crate::task::OwnedTask,
    /// Each time the attempt has taken everything that can wake its
    /// backoff and waits.
    #[cfg(any(test, feature = "test-utils"))]
    parks: coven_sync::Parks,
}

/// The connection attempts of one store, at most one live at a time.
pub(super) struct ConnectionAttempts {
    database: coven_database::StoreDatabase,
    waits: Arc<coven_sync::RetryWaits>,
    /// Changed by a new start, stop or close: an attempt acts only while no
    /// later request has superseded it.
    epoch: AtomicU64,
    /// Wakes an attempt's backoff when stopping is requested.
    stopped: tokio::sync::Notify,
    /// The latest attempt, awaited when stopping and closing.
    current: std::sync::Mutex<Option<Attempt>>,
}

impl ConnectionAttempts {
    pub(super) fn new(
        database: coven_database::StoreDatabase,
        waits: Arc<coven_sync::RetryWaits>,
    ) -> Self {
        Self {
            database,
            waits,
            epoch: AtomicU64::new(0),
            stopped: tokio::sync::Notify::new(),
            current: std::sync::Mutex::new(None),
        }
    }

    /// Whether the latest attempt runs and nothing has superseded it. One
    /// that is superseded or has ended is awaited and forgotten.
    pub(super) async fn under_way(&self) -> bool {
        let previous = {
            let mut current = lock_unpoisoned(&self.current);
            if current.as_ref().is_some_and(|attempt| {
                attempt.epoch == self.epoch.load(Ordering::SeqCst) && !attempt.task.is_finished()
            }) {
                return true;
            }
            current.take()
        };
        if let Some(previous) = previous {
            previous.task.ended().await;
        }
        false
    }

    /// Start an attempt to connect `target`, as its own task.
    pub(super) async fn begin<C: Connects>(
        self: &Arc<Self>,
        target: Arc<C>,
    ) -> Result<(), SyncError> {
        let epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        // The attempt is the start of the first pass: retries wait for it.
        self.waits.sync_started().await?;
        let owner = self.clone();
        let ending = self.clone();
        let connects = target.clone();
        let parks = coven_sync::Parks::new();
        #[cfg(any(test, feature = "test-utils"))]
        let attempt_parks = parks.clone();
        let database = self.database.clone();
        let running = target.awaited(async move {
            // Closing drops the attempt where it waits, and its owner then
            // answers the retries it took.
            if database.until_closing(owner.run(connects, epoch, parks)).await.is_err() {
                tracing::debug!("the store closed during a connection attempt");
            }
        });
        let task = crate::task::spawn_owned(
            "connect to storage",
            self.database.bugs().clone(),
            running,
            |bug| async move { ending.panicked(bug).await },
        );
        *lock_unpoisoned(&self.current) = Some(Attempt {
            epoch,
            task,
            #[cfg(any(test, feature = "test-utils"))]
            parks: attempt_parks,
        });
        Ok(())
    }

    /// Sync was started while the latest attempt runs. The attempt goes on
    /// in its backoff, but a failure that a person clears holds it no more:
    /// the start says the person may have cleared it at the provider.
    pub(super) async fn started_again(&self) -> Result<(), DbError> {
        self.waits.started_again().await
    }

    /// Supersede the running attempt without waiting for it.
    pub(super) fn supersede(&self) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// Supersede the running attempt, answer the retries still waiting
    /// `NotSyncing`, and wait until the attempt has ended. Answers whether
    /// the retries heard so.
    pub(super) async fn end(&self) -> Result<(), DbError> {
        self.supersede();
        let stopped = self.waits.sync_stopped().await;
        self.stopped.notify_waiters();
        let attempt = lock_unpoisoned(&self.current).take();
        if let Some(attempt) = attempt {
            attempt.task.ended().await;
        }
        stopped
    }

    /// Wait until the latest attempt has taken everything ready for it and
    /// waits, or has ended.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) async fn parked(&self) {
        let parked =
            lock_unpoisoned(&self.current).as_ref().map(|attempt| attempt.parks.parked_from_now());
        if let Some(parked) = parked {
            parked.await;
        }
    }

    /// The connection attempt panicked with `bug`, which has gone to the
    /// store's bug sink: the last pass is recorded failed with it, sync
    /// stops, and the retries waiting, those the attempt took among them,
    /// are answered with it as `SyncError::WorkerFailed` (E15).
    async fn panicked(&self, bug: crate::task::Bug) {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "the attempt has ended either way; a bug has gone to the sink, and any other failed write has failed the handle, which reports it"
        )]
        let _ = self.shown(LastPass::failed(SyncError::WorkerFailed(bug.clone()))).await;
        if let Err(error) = self.waits.sync_panicked(bug).await {
            tracing::debug!(
                "stopping sync after the attempt's panic failed: {}",
                self.reported(error)
            );
        }
    }

    /// Build the started loop's first client, retrying under the connection
    /// backoff until it connects or stopping is requested. Each attempt is
    /// the start of a pass: a failed one answers the retries it took, and a
    /// connected one leaves them to the loop's first pass (IO `RetryAnswer`).
    async fn run<C: Connects>(
        self: Arc<Self>,
        target: Arc<C>,
        epoch: u64,
        parks: coven_sync::Parks,
    ) {
        let _running = parks.running();
        let superseded = || self.epoch.load(Ordering::SeqCst) != epoch;
        let mut rearmed = self.waits.rearmed();
        let mut retry = match coven_sync::ConnectionRetry::open(&self.database).await {
            Ok(retry) => retry,
            Err(error) => {
                return self.give_up(coven_sync::connection_failure(self.reported(error))).await
            }
        };
        if let Err(error) = self.waits.holds(&retry).await {
            return self.give_up(coven_sync::connection_failure(self.reported(error))).await;
        }
        if let Some(failure) = retry.held(&self.waits) {
            if self.shown(failure.clone().into()).await.is_err() {
                return self.stopped().await;
            }
        }
        loop {
            // Register before I/O: stop may arrive while the request is in flight.
            let stopped = self.stopped.notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            if superseded() {
                break;
            }
            // A worker's panic halted sync: the attempt ends as on its own
            // panic (E15).
            if let Some(bug) = self.waits.halted() {
                return self.panicked(bug).await;
            }
            // The app's network report ends a wait for the network, and the
            // person's retry any wait (§6.7).
            if let Err(error) =
                self.waits.end_reported_waits(coven_sync::NetworkOwner::Connection).await
            {
                return self.give_up(coven_sync::connection_failure(self.reported(error))).await;
            }
            // The cooldown's end changes what the person's retry would do,
            // even while the connection's backoff still holds. Taken before
            // the write below, so a cooldown that ends after it wakes the
            // attempt to write that.
            let cooldown = self.waits.cooldown_wake();
            // A held pass answers the retries acted on at once, and a
            // cooldown that ended is written.
            if let Err(error) = self.waits.answer_held(&retry).await {
                return self.give_up(coven_sync::connection_failure(self.reported(error))).await;
            }
            let previous = match self.database.retry_wait(coven_database::RetrySubject::Sync).await
            {
                Ok(wait) => wait,
                Err(error) => {
                    return self.give_up(coven_sync::connection_failure(self.reported(error))).await
                }
            };
            if retry.held(&self.waits).is_some()
                || !self.waits.due(coven_database::RetrySubject::Sync, previous.as_ref())
            {
                let wake =
                    self.waits.next_wake(|subject| *subject == coven_database::RetrySubject::Sync);
                tokio::select! {
                    biased;
                    never = parks.polling() => match never {},
                    () = async { if let Some(wake) = wake { wake.await } else { std::future::pending().await } } => {}
                    () = async { if let Some(cooldown) = cooldown { cooldown.await } else { std::future::pending().await } } => {}
                    () = stopped => {}
                    _ = self.waits.halt() => {}
                    changed = rearmed.changed() => if changed.is_err() { return self.stopped().await },
                    never = parks.parked() => match never {},
                }
                continue;
            }
            let mut live = target.hold().await;
            if superseded() {
                break;
            }
            // The attempt begins only as the retry effect's row lets it: a
            // cooldown that began since the plan holds it, and it plans
            // again.
            let requests = match self.waits.begin_pass().await {
                Ok(Some(requests)) => requests,
                Ok(None) => continue,
                Err(error) => {
                    return self.give_up(coven_sync::connection_failure(self.reported(error))).await
                }
            };
            // Location identifies the provider even if decoding or reading its
            // credentials fails. A location read itself is a local disk failure.
            let actions = self.waits.app_actions();
            // A call that needed the connection made it while the attempt
            // waited for the lock: the attempt starts its loop.
            let result = match target.location().await {
                Ok(Some(_)) if live.is_connected() => Ok(()),
                Ok(Some(location)) => live.connect().await.map_err(|error| {
                    let reason = error.pending_reason(location.provider());
                    (error, reason)
                }),
                Ok(None) => Err((SyncError::NoStorage, PendingReason::NoStorage)),
                Err(error) => {
                    let (failure, source) = error.into_shared();
                    Err((SyncError::Failed { failure, source }, PendingReason::Failed(failure)))
                }
            };
            match result {
                // The stop or close that superseded the attempt waits for
                // it, then releases what it connected.
                Ok(()) if superseded() => {
                    requests.answer(&coven_sync::RetryOutcome::NotSyncing);
                    return;
                }
                Ok(()) => {
                    if let Err(error) = self.waits.return_requests(requests).await {
                        return self
                            .give_up(coven_sync::connection_failure(self.reported(error)))
                            .await;
                    }
                    match live.start_loop().await {
                        Some(Ok(())) => {}
                        Some(Err(error)) => {
                            #[expect(
                                clippy::let_underscore_must_use,
                                reason = "the attempt ends either way; a bug has gone to the sink, and any other failed write has failed the handle, which reports it"
                            )]
                            let _ = self
                                .shown(coven_sync::connection_failure(self.reported(error)).into())
                                .await;
                        }
                        // Connecting installs the connection's loop; without
                        // one, nothing plans the returned retries.
                        None => self.stopped().await,
                    }
                    return;
                }
                Err((error, reason)) => {
                    let error = self.reported(error);
                    let failed = retry
                        .failed(
                            &self.database,
                            &self.waits,
                            reason,
                            actions,
                            error,
                            coven_sync::connection_failure,
                        )
                        .await;
                    drop(live);
                    match failed {
                        Ok(failure) => {
                            // What a retry would do changes with the failure
                            // before the person hears it or the row records
                            // it.
                            if let Err(error) = self.waits.holds(&retry).await {
                                let error = self.reported(error);
                                return requests.answer(
                                    &coven_sync::PassFailure::Failed { error: error.into() }.into(),
                                );
                            }
                            requests.answer(&failure.clone().into());
                            if superseded() {
                                break;
                            }
                            if self.shown(failure.into()).await.is_err() {
                                return self.stopped().await;
                            }
                        }
                        Err(failure) => {
                            // Sync stops before the person hears why.
                            self.give_up(failure.clone()).await;
                            return requests.answer(&failure.into());
                        }
                    }
                }
            }
        }
        // Superseded: the stop or close that did so says sync isn't
        // running, and stopping records the location, once this ends.
    }

    /// `error`, once a bug it carries has gone to the store's bug sink:
    /// nobody waits for the attempt, so its failures reach no caller (E15).
    fn reported(&self, error: impl Into<SyncError>) -> SyncError {
        crate::task::reported(self.database.bugs().as_ref(), error.into())
    }

    /// Write how the attempt failed as the last pass. The attempt writes on
    /// its own, so a bug its write fails on goes to the store's bug sink;
    /// any other failed write has failed the handle (E15).
    pub(super) async fn shown(&self, failure: LastPass) -> Result<(), SyncError> {
        let written = failure.record(&self.database).await.map_err(SyncError::from);
        written.map_err(|error| self.reported(error))
    }

    /// An attempt that cannot go on shows why; no pass follows it.
    async fn give_up(&self, failure: coven_sync::PassFailure) {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "the attempt ends either way; a bug has gone to the sink, and any other failed write has failed the handle, which reports it"
        )]
        let _ = self.shown(failure.into()).await;
        self.stopped().await;
    }

    /// No connection plans after an attempt ends: the waiting retries hear
    /// so. A failed write has answered them with its failure, and its bug
    /// has gone to the sink or it has failed the handle, so the attempt ends
    /// either way.
    async fn stopped(&self) {
        if let Err(error) = self.waits.sync_stopped().await {
            tracing::debug!("stopping sync failed: {}", self.reported(error));
        }
    }
}

#[cfg(test)]
#[path = "storage_attempt_tests.rs"]
pub(super) mod tests;
