//! Connection requests, attempts and their lifetime.

use super::*;
use coven_foundation::locks::lock_unpoisoned;

impl attempt::Connects for StorageConnections {
    type Held<'a> = HeldLive<'a>;

    fn awaited(
        &self,
        attempt: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let coming = self.files.expect_connection();
        async move {
            let _coming = coming;
            attempt.await
        }
    }

    async fn hold(&self) -> Self::Held<'_> {
        HeldLive { owner: self, live: self.live.lock().await }
    }

    /// The recorded location, or that of a setup past its point of no
    /// return, which the attempt finishes (§11.6).
    async fn location(&self) -> Result<Option<StorageConfig>, SyncError> {
        if let Some(location) = self.codes.location().await? {
            return Ok(Some(location));
        }
        if !self.runs.setup_finishing() {
            return Ok(None);
        }
        Ok(coven_sync::SetupJournal::running(&self.database)
            .await?
            .and_then(|journal| journal.location().cloned()))
    }
}

/// The store's connection, locked for a connection attempt.
pub(super) struct HeldLive<'a> {
    owner: &'a StorageConnections,
    live: tokio::sync::MutexGuard<'a, ConnectionState>,
}

impl attempt::HeldConnection for HeldLive<'_> {
    fn is_connected(&self) -> bool {
        matches!(&*self.live, ConnectionState::Active(_))
    }

    async fn connect(&mut self) -> Result<(), SyncError> {
        self.owner.connect(&mut self.live).await
    }

    async fn start_loop(&mut self) -> Option<Result<(), SyncError>> {
        match &*self.live {
            ConnectionState::Active(connected) => Some(connected.sync_loop.start().await),
            ConnectionState::Released | ConnectionState::Loaded(_) => None,
        }
    }
}

impl StorageConnections {
    /// Start the loop with the store keys this session holds. Without a
    /// connection, the first pass builds the provider client from custody's
    /// credentials, failing and backing off like any pass (E5). Started
    /// already, sync goes on, trying again a failure that a person clears.
    pub async fn start(self: &Arc<Self>) -> Result<(), SyncError> {
        let _call = self.lock_open().await?;
        self.start_locked().await
    }

    /// Start the loop, as `start` does, for a caller holding the call lock:
    /// a setup past its point of no return starts it for the connection
    /// that finishes it (§11.6).
    pub(super) async fn start_locked(self: &Arc<Self>) -> Result<(), SyncError> {
        let keys = self.with_keys(|keys| Ok(keys.clone()))?;
        if let Some(key) = Sequence::missing_store_key(&self.database, &keys).await? {
            return Err(SyncError::KeyUnavailable { audience: coven_merge::Audience::Store, key });
        }
        // Before the first attempt, so a change during one that is refused
        // counts (§6.7).
        if let Some(location) = attempt::Connects::location(&**self).await? {
            self.follow_account(&location);
        }
        if self.attempts.under_way().await {
            return Ok(self.attempts.started_again().await?);
        }
        let live = self.live.lock().await;
        if let ConnectionState::Active(connected) = &*live {
            self.attempts.supersede();
            return connected.sync_loop.start().await;
        }
        // Credentials may have been entered since the store opened without
        // them: record what custody holds now.
        // A setup past its point of no return connects with its own
        // credentials until it finishes (§11.6).
        let finishing = self.runs.setup_finishing();
        if !finishing && !self.location.configured() {
            self.location.record_custody().await?;
        }
        if !finishing && !self.location.configured() {
            return Ok(());
        }
        self.attempts.begin(self.clone()).await?;
        Ok(())
    }

    /// Stop after the active pass, with each upload stopped at its next part,
    /// release the provider
    /// client, then record the location as custody holds it; keys,
    /// credentials and location remain (E5). Retry requests no pass has
    /// taken are answered `NotSyncing` first. Stopping holds the call lock
    /// throughout, so a start asked meanwhile begins after it, and it
    /// finishes even if the caller stops waiting. A failed write has failed
    /// the handle, and a failed release is recorded as the last pass's
    /// failure; stopping goes on, and the failure is returned.
    pub async fn stop(self: &Arc<Self>) -> Result<(), SyncError> {
        let owner = self.clone();
        let stopping = async move {
            let _call = owner.lock_calls().await;
            let stopped = owner.attempts.end().await;
            let released = owner.release(&mut *owner.live.lock().await).await;
            let published = owner.publish_released(released).await;
            stopped.map_err(SyncError::from).and(published)
        };
        crate::task::spawn_completing("stop sync", self.database.bugs().clone(), stopping).await?
    }

    /// Request a pass while started.
    pub fn sync_now(&self) {
        if let Some(control) = lock_unpoisoned(&self.control).as_ref() {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a closed loop has nothing to sync; the sync state says why"
            )]
            let _ = control.sync_now();
        }
    }

    /// The person needs the computer that keeps the store now (§6.7). Where no
    /// other computer keeps it, nothing waits for one.
    pub fn computer_needed(&self) {
        if let Some(computer) = &self.another_computer {
            computer.needed();
        }
    }

    /// Once the connection is released, record whether storage is set up
    /// here as custody holds it now; a release failure, or a failure reading
    /// custody, is recorded as the last pass's failure with its cause.
    pub(super) async fn publish_released(
        &self,
        result: Result<(), SyncError>,
    ) -> Result<(), SyncError> {
        let result = result.and_then(|()| self.location.custody());
        match result {
            Ok(location) => self.location.record(location, None).await,
            Err(error) => {
                let (failure, source) = error.into_shared();
                self.show(LastPass::failed(coven_sync::SyncFailure::Other(source.clone()))).await?;
                Err(SyncError::Failed { failure, source })
            }
        }
    }

    /// End the connection's work, then release custody owners. Closing the
    /// database's store has dropped what waits on the network.
    pub async fn close(&self) -> Result<(), SyncError> {
        self.files.closing();
        // A sharing job being followed stops here; the next open resumes it.
        self.dropbox.close().await;
        // A change it acts on may begin an attempt, so it ends first.
        self.stop_following().await;
        let stopped = self.attempts.end().await;
        let _call = self.lock_calls().await;
        // The server judges devices over the connection, which goes next.
        self.end_serving().await;
        let released = self.release(&mut *self.live.lock().await).await;
        if let Some(computer) = &self.another_computer {
            computer.close().await;
        }
        self.codes.close().await;
        let keys = lock_unpoisoned(&self.keys).take();
        self.sign_in.close().await;
        drop(keys);
        #[cfg(any(test, feature = "test-utils"))]
        let released = match lock_unpoisoned(&self.close_failure).take() {
            Some(failure) => released.and(Err(failure)),
            None => released,
        };
        released.and(stopped.map_err(SyncError::from))
    }

    /// Make the next close return `failure` once it has closed.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_next_close(&self, failure: SyncError) {
        *lock_unpoisoned(&self.close_failure) = Some(failure);
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl StorageConnections {
    /// Wait until a call finds the call lock held and waits, after this
    /// call.
    pub fn call_waits_from_now(&self) -> impl std::future::Future<Output = ()> {
        let mut waits = self.call_waits.subscribe();
        let now = *waits.borrow_and_update();
        async move {
            coven_foundation::clock::within(waits.wait_for(|waits| *waits > now))
                .await
                .expect("a call waits for the call lock")
                .expect("the call lock's waits are kept");
        }
    }

    /// Wait until downloads have found the limit full `count` more times.
    pub fn downloads_waiting_from_now(
        &self,
        count: usize,
    ) -> impl std::future::Future<Output = ()> {
        self.transfers.downloads_waiting_from_now(count)
    }

    /// Wait until a pause is asked of the connection's sync loop after
    /// this call.
    pub fn pause_asked_from_now(&self) -> impl std::future::Future<Output = ()> {
        lock_unpoisoned(&self.control)
            .as_ref()
            .expect("a connection's sync loop")
            .pause_asked_from_now()
    }

    /// Wait until the connection attempt, the connection's sync loop, the
    /// upload worker and the download worker, those running, have in turn each
    /// taken everything that was ready after the one before it parked, and
    /// wait: whatever the caller and the earlier ones did has been seen.
    pub async fn parked(&self) {
        self.attempts.parked().await;
        let sync = lock_unpoisoned(&self.control).as_ref().map(|control| control.parked_from_now());
        if let Some(sync) = sync {
            sync.await;
        }
        self.files.uploads_parked_from_now().await;
        self.files.downloads_parked_from_now().await;
    }

    /// Hold the connection's passes, or let them run again, leaving sync
    /// as started or stopped as it is: while started, uploads run beside
    /// held passes, as during a connection change (§17.4).
    pub async fn hold_passes(&self, held: bool) {
        let live = self.live.lock().await;
        let ConnectionState::Active(live) = &*live else {
            panic!("passes are held on a connection");
        };
        if held {
            live.sync_loop.pause().await.unwrap();
        } else {
            live.sync_loop.resume().unwrap();
        }
    }
}

#[cfg(test)]
#[path = "storage_control_tests.rs"]
mod tests;
