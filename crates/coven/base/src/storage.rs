//! Application storage setup, credential custody and connection control.

use crate::{
    error::{setup_error, unlock_error},
    *,
};
use coven_crypto::custody::{KeySession, PersonEntries};
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::progress::ProgressReport;
use coven_kept_objects::KeptObjects;
use coven_storage::{
    providers::{OAuthExchange, OAuthFlow, StorageConnector},
    ConnectionCredentials, ProviderAuth, PublicationGate, SetupWaits, Storage, StorageConnection,
    StorageCredentials,
};
use coven_sync::{
    DeviceCredentials, LastPass, RestoreCodes, Sequence, SequenceState, SequenceSync,
    SessionSignIn, SyncLoop,
};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

/// Whether this device's custody holds opened store keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreKeyState {
    /// Store keys are held by custody.
    Available,
    /// Store keys must be opened from this member's sealed copy.
    Locked,
}

/// The configured location and the result of opening this device's keys.
#[derive(Clone, Debug)]
pub struct ConnectedStorage {
    /// The connected provider location.
    pub storage: StorageConfig,
    /// This device's key availability.
    pub key_state: StoreKeyState,
}

/// Storage setup's committed connection and this member's restore code.
#[derive(Clone, Debug)]
pub struct StorageSetup {
    /// The location and availability of its store keys.
    pub connection: ConnectedStorage,
    /// The code for restoring this member on another installation.
    pub restore_code: SecretText,
}

/// What using a new S3 key did (E9, §14.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessKeyUsed {
    /// The key id this member's access record named before the call, when
    /// the call recorded another: the key the person deletes in the
    /// provider's console. None when the record already named the new key.
    pub replaced: Option<String>,
}

/// Where a setup call reports its steps, for the handle to forward to the app.
pub type SetupProgress = tokio::sync::watch::Sender<Option<Progress<StorageSetupStep>>>;

/// A read-only handle publishes nothing.
pub struct NoPublications;

impl PublicationGate for NoPublications {
    fn check(&self, _: &ObjectPath) -> Result<(), StorageError> {
        Err(StorageFailure::PermissionDenied.with_source("a read-only handle publishes nothing"))
    }
}

/// One provider connection's sequence owner and loop.
struct Live {
    sync: Arc<SequenceSync>,
    sync_loop: SyncLoop,
}

/// Bootstrap retains its loaded provider before its sequence worker is needed.
enum ConnectionState {
    Released,
    Loaded(Arc<StorageConnection>),
    Active(Live),
}

/// A store's storage connection, if any, and what connects, sets up and changes
/// it.
pub struct StorageConnections {
    /// The store's credential owner, connected or not; a change that needs
    /// the connection is given its sequence owner.
    codes: RestoreCodes,
    database: coven_database::StoreDatabase,
    files: coven_sync::Files,
    /// The objects of the folder that the store's storage is in, when this
    /// computer keeps the store.
    objects: KeptObjects,
    identity: Arc<KeySession<MemberIdentity>>,
    /// The person's entries, for each connection's sequence owner.
    person: Arc<PersonEntries>,
    /// The sequence state whose gate every connection publishes through.
    state: Arc<SequenceState>,
    /// The history that this installation applied, whichever connection reads
    /// it: the computer that keeps the store judges each device by it.
    applied: Arc<coven_sync::AppliedHistory>,
    directory: StoreDir,
    waits: Arc<coven_sync::RetryWaits>,
    transfers: Arc<coven_storage::TransferBudget>,
    keys: std::sync::Mutex<Option<Arc<KeySession<StoreKeyring>>>>,
    connector: Arc<dyn StorageConnector>,
    /// The session's sign-in, until setup publishes it.
    sign_in: Arc<sign_in::StorageSignIn>,
    /// The folders that sign-in can set the store up in.
    folders: folders::FolderChoices,
    /// The connection, if any; held while it changes or works.
    live: tokio::sync::Mutex<ConnectionState>,
    /// The connection's loop, for requests that return at once.
    control: std::sync::Mutex<Option<SyncLoop>>,
    /// The location's record, which says whether starting connects.
    location: location::LocationRecord,
    /// The started loop's connection attempts.
    attempts: Arc<attempt::ConnectionAttempts>,
    /// What follows the account the location's provider signs in to outside
    /// coven, while sync is started.
    account: std::sync::Mutex<Option<account::AccountFollower>>,
    /// How connections reach the computer that keeps the store.
    reach: Arc<coven_storage::ComputerReach>,
    /// The way to that computer, followed where it is another one.
    another_computer: Option<computer::AnotherComputer>,
    /// The relay that the app named, through which devices reach this computer
    /// while it serves the store.
    relay: Option<coven_storage::Relay>,
    device: DeviceId,
    ids: IdSourceRef,
    clock: ClockRef,
    calls: tokio::sync::Mutex<()>,
    /// How many times a call has found the call lock held and waited.
    #[cfg(any(test, feature = "test-utils"))]
    call_waits: tokio::sync::watch::Sender<usize>,
    /// A failure the next close returns after closing, for a test of what
    /// follows a failed close.
    #[cfg(any(test, feature = "test-utils"))]
    close_failure: std::sync::Mutex<Option<SyncError>>,
    /// Whether the account follower panics at the next change, as a bug in
    /// acting on one would.
    #[cfg(any(test, feature = "test-utils"))]
    account_panics: std::sync::atomic::AtomicBool,
    /// The new Dropbox folders being made, which hold no call lock (§20.3).
    dropbox: Arc<dropbox_folder::DropboxFolders>,
    /// The server of the store that this computer keeps, while the app has it
    /// on.
    serving: std::sync::Mutex<Option<coven_storage::ComputerServer>>,
    /// This session's storage setup: where it stands and its journal (E5).
    runs: Arc<setup_run::SetupRuns>,
}

impl StorageConnections {
    /// The connections of one open store, with none made yet. `computer` is
    /// the key of the computer that keeps it, where that is another one, which
    /// they reach through `reach`. `relay` is the relay that the app named, for
    /// the computer that keeps the store itself.
    pub fn new(
        database: coven_database::StoreDatabase,
        files: coven_sync::Files,
        objects: KeptObjects,
        identity: Arc<KeySession<MemberIdentity>>,
        person: Arc<PersonEntries>,
        credentials: Arc<DeviceCredentials>,
        codes: RestoreCodes,
        state: Arc<SequenceState>,
        directory: StoreDir,
        waits: Arc<coven_sync::RetryWaits>,
        transfers: Arc<coven_storage::TransferBudget>,
        keys: Arc<KeySession<StoreKeyring>>,
        connector: Arc<dyn StorageConnector>,
        oauth: Option<OAuthFlow>,
        clients: Option<OAuthExchange>,
        authentication: Option<Arc<SessionSignIn>>,
        storage: Option<Arc<StorageConnection>>,
        configured: bool,
        computer: Option<coven_crypto::ComputerKey>,
        reach: Arc<coven_storage::ComputerReach>,
        relay: Option<coven_storage::Relay>,
        keychain: Arc<coven_crypto::custody::StoreKeychain>,
        setup_finishing: bool,
        device: DeviceId,
        ids: IdSourceRef,
        clock: ClockRef,
    ) -> Self {
        let sign_in = Arc::new(sign_in::StorageSignIn::new(oauth, clients, authentication));
        let folders =
            folders::FolderChoices::new(connector.clone(), sign_in.clone(), waits.clone());
        let dropbox = Arc::new(dropbox_folder::DropboxFolders::new(
            database.clone(),
            keychain.clone(),
            connector.clone(),
            sign_in.clone(),
            waits.clone(),
            clock.clone(),
        ));
        let runs = Arc::new(setup_run::SetupRuns::new(database.clone(), keychain, setup_finishing));
        let location = location::LocationRecord::new(database.clone(), credentials, configured);
        let attempts = Arc::new(attempt::ConnectionAttempts::new(database.clone(), waits.clone()));
        let another_computer = computer.map(|computer| {
            let (reach, waits) = (reach.clone(), waits.clone());
            computer::AnotherComputer::follow(computer, reach, waits, database.clone())
        });
        Self {
            codes,
            database,
            files,
            objects,
            identity,
            person,
            state,
            applied: Arc::new(coven_sync::AppliedHistory::unread()),
            directory,
            waits,
            transfers,
            keys: std::sync::Mutex::new(Some(keys)),
            connector,
            sign_in,
            folders,
            live: tokio::sync::Mutex::new(match storage {
                Some(storage) => ConnectionState::Loaded(storage),
                None => ConnectionState::Released,
            }),
            control: std::sync::Mutex::new(None),
            location,
            attempts,
            account: std::sync::Mutex::new(None),
            reach,
            another_computer,
            relay,
            device,
            ids,
            clock,
            calls: tokio::sync::Mutex::new(()),
            #[cfg(any(test, feature = "test-utils"))]
            call_waits: tokio::sync::watch::channel(0).0,
            #[cfg(any(test, feature = "test-utils"))]
            close_failure: std::sync::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            account_panics: std::sync::atomic::AtomicBool::new(false),
            dropbox,
            serving: std::sync::Mutex::new(None),
            runs,
        }
    }

    /// Initialize a loaded connection when a caller first needs its sequence owner.
    async fn ready(&self, live: &mut ConnectionState) -> Result<(), SyncError> {
        if let ConnectionState::Loaded(storage) = &*live {
            let storage = storage.clone();
            self.attach(live, storage).await?;
        }
        Ok(())
    }

    fn store(&self) -> StoreId {
        self.directory.id()
    }

    /// Write how sync failed outside a pass's end, starting or stopping, as
    /// the last pass's failure, in the step that fails (E5). A failed write
    /// has failed the store's handle with its cause, which the caller
    /// returns.
    pub async fn show(&self, failure: LastPass) -> Result<(), SyncError> {
        failure.record(&self.database).await.map_err(SyncError::from)
    }

    /// The storage location recorded for the store, if setup has recorded one.
    pub async fn storage_config(&self) -> Result<Option<StorageConfig>, SyncError> {
        let _call = self.lock_open().await?;
        self.codes.location().await
    }

    /// Run `use_keys` on this session's store keys, holding the keys lock
    /// throughout so closing cannot take them away mid-use. `StoreClosed`
    /// once they are gone.
    fn with_keys<T>(
        &self,
        use_keys: impl FnOnce(&Arc<KeySession<StoreKeyring>>) -> Result<T, KeyError>,
    ) -> Result<T, KeyError> {
        let keys = lock_unpoisoned(&self.keys);
        use_keys(keys.as_ref().ok_or(KeyError::StoreClosed)?)
    }

    /// The call lock, which one call holds at a time; a test hears each
    /// call that finds it held and waits.
    pub(super) async fn lock_calls(&self) -> tokio::sync::MutexGuard<'_, ()> {
        #[cfg(any(test, feature = "test-utils"))]
        match self.calls.try_lock() {
            Ok(call) => return call,
            Err(_) => self.call_waits.send_modify(|waits| *waits += 1),
        }
        self.calls.lock().await
    }

    async fn lock_open(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, KeyError> {
        let call = self.lock_calls().await;
        self.with_keys(|_| Ok(()))?;
        Ok(call)
    }

    /// Run `work`, a call that waits on the network or on a person while it
    /// keeps a lock closing takes, until it ends or the store begins closing,
    /// which drops it where it waits: `StoreClosed` then.
    fn unless_closing<'a, T: 'a, E: From<KeyError> + 'a>(
        &'a self,
        work: impl Future<Output = Result<T, E>> + 'a,
    ) -> impl Future<Output = Result<T, E>> + 'a {
        let ran = self.database.until_closing(work);
        async move {
            match ran.await {
                Ok(done) => done,
                Err(_closed) => Err(KeyError::StoreClosed.into()),
            }
        }
    }

    /// Run `run` under the call lock, in a task of its own.
    // The task owns both the call and its lock until it finishes or the store
    // closes, even if the awaiting app future is dropped. Sign-in deliberately
    // does not spawn.
    pub async fn call<T, E, F>(
        self: &Arc<Self>,
        run: impl FnOnce(Arc<Self>) -> F + Send + 'static,
    ) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<KeyError>
            + From<crate::task::TaskFailed>
            + crate::task::CarriesBug
            + Send
            + 'static,
        F: Future<Output = Result<T, E>> + Send,
    {
        let owner = self.clone();
        let call = async move {
            let _call = owner.lock_open().await?;
            owner.unless_closing(run(owner.clone())).await
        };
        crate::task::spawn_completing("storage call", self.database.bugs().clone(), call).await?
    }

    /// Compose a sequence owner and its loop on `storage` as this store's
    /// connection.
    async fn attach(
        &self,
        live: &mut ConnectionState,
        storage: Arc<StorageConnection>,
    ) -> Result<(), SyncError> {
        let sync = self.sequence(storage.clone(), live).await?;
        self.files.set_storage(Some(storage), std::future::ready(Ok(()))).await?;
        self.activate(live, sync, false).await
    }

    /// Compose a candidate without replacing the committed connection.
    async fn sequence(
        &self,
        storage: Arc<StorageConnection>,
        previous: &ConnectionState,
    ) -> Result<Arc<SequenceSync>, SyncError> {
        if let ConnectionState::Active(previous) = previous {
            return Ok(Arc::new(previous.sync.reconnect(storage)));
        }
        let keys = self.with_keys(|keys| Ok(keys.clone()))?;
        Ok(Arc::new(
            SequenceSync::open(
                self.database.clone(),
                storage,
                self.directory.clone(),
                self.device,
                keys,
                self.identity.clone(),
                self.person.clone(),
                self.state.clone(),
                self.clock.clone(),
                self.ids.clone(),
                self.waits.clone(),
                self.files.clone(),
                self.applied.clone(),
            )
            .await?,
        ))
    }

    /// Install the sequence owner only after connection custody commits.
    async fn activate(
        &self,
        live: &mut ConnectionState,
        sync: Arc<SequenceSync>,
        start: bool,
    ) -> Result<(), SyncError> {
        let sync_loop = SyncLoop::new(sync.clone(), self.codes.clone());
        let started = if start { sync_loop.start().await } else { Ok(()) };
        *lock_unpoisoned(&self.control) = Some(sync_loop.clone());
        *live = ConnectionState::Active(Live { sync, sync_loop });
        started
    }

    /// Run `work` with the active connection's passes held: uploads run
    /// beside them, as during a connection change (§17.4). Work that fails
    /// or panics lets the passes run again, keeping a failure to resume them
    /// as cleanup; work that succeeds leaves them held for the caller to
    /// end. Unwound, a panic would leave them held for as long as the store
    /// stays open (E15).
    async fn with_passes_held<T>(
        live: &ConnectionState,
        work: impl std::future::Future<Output = Result<T, SyncError>>,
    ) -> Result<T, SyncError> {
        let ConnectionState::Active(previous) = live else {
            return work.await;
        };
        previous.sync_loop.pause().await?;
        let done = crate::task::caught("work with the passes held", work)
            .await
            .unwrap_or_else(|bug| Err(SyncError::Bug(bug)));
        done.map_err(|error| Self::resume_passes(live, error))
    }

    /// Let the passes `with_passes_held` held run again after `failure`,
    /// keeping a failure to resume them as cleanup.
    fn resume_passes(live: &ConnectionState, failure: SyncError) -> SyncError {
        let ConnectionState::Active(previous) = live else {
            return failure;
        };
        match previous.sync_loop.resume() {
            Ok(()) => failure,
            Err(cleanup) => SyncError::cleanup(failure, cleanup),
        }
    }

    /// Leave the connection released. An active one closes after its pass,
    /// with its transfers stopped (§17.9), and after the credential change running on it, even
    /// one whose caller stopped waiting. Retries waiting for a pass wait on,
    /// for the connection that replaces it.
    async fn close_live(&self, live: &mut ConnectionState) -> Result<(), SyncError> {
        lock_unpoisoned(&self.control).take();
        match std::mem::replace(live, ConnectionState::Released) {
            ConnectionState::Active(previous) => {
                let result = previous.sync_loop.close().await;
                self.codes.settled().await;
                result
            }
            ConnectionState::Released | ConnectionState::Loaded(_) => Ok(()),
        }
    }

    /// End the sync loop: the account is followed no more, retries waiting
    /// for a pass are answered `NotSyncing`, as no connection plans
    /// afterwards, and the connection's owners close after its active pass.
    /// Answers whether the retries heard so, then whether the owners closed.
    async fn end_loop(
        &self,
        live: &mut ConnectionState,
    ) -> (Result<(), DbError>, Result<(), SyncError>) {
        self.stop_following().await;
        let stopped = self.waits.sync_stopped().await;
        (stopped, self.close_live(live).await)
    }

    /// Release the current connection after its active pass, with its transfers stopped,
    /// with the files' provider client.
    async fn release(&self, live: &mut ConnectionState) -> Result<(), SyncError> {
        self.stop_following().await;
        let stopped = self.waits.sync_stopped().await;
        self.disconnect(live).await.and(stopped.map_err(SyncError::from))
    }

    /// Leave the connection released, as `close_live` does, with the files'
    /// provider client.
    async fn disconnect(&self, live: &mut ConnectionState) -> Result<(), SyncError> {
        let closed = self.close_live(live).await;
        let released = self.files.set_storage(None, std::future::ready(Ok(()))).await;
        closed.and(released)
    }

    /// Connect with custody's credentials unless this session already has a
    /// connection, without starting the loop.
    pub async fn connected(&self) -> Result<(), SyncError> {
        self.unless_closing(async {
            let mut live = self.live.lock().await;
            if let ConnectionState::Active(_) = &*live {
                return Ok(());
            }
            self.connect(&mut live).await
        })
        .await
    }

    /// Finish a setup past its point of no return (§11.6), or else reach the
    /// recorded location with custody's credentials, removing what recorded
    /// detection runs left there (§20.7). A setup whose claim is refused is
    /// undone, and the connection is then made on the committed credentials,
    /// with the refusal left as the setup's outcome; a setup that a stop for
    /// good ends fails the connection with the stop (§20.8). A device that
    /// the computer that keeps the store told of its stop connects no more
    /// (§14.1).
    async fn connect(&self, live: &mut ConnectionState) -> Result<(), SyncError> {
        if self.runs.setup_finishing() {
            if let Some(journal) = coven_sync::SetupJournal::running(&self.database).await? {
                let setup = journal.id();
                match self.resume_setup(live, journal).await? {
                    Ok(()) => return Ok(()),
                    Err(setup::SetupEnd::Refused(refusal)) => tracing::warn!(
                        ?setup,
                        "a resumed setup is refused and undone, connecting as before it: {refusal}"
                    ),
                    Err(setup::SetupEnd::Stopped(stop)) => return Err(stop),
                }
            }
        }
        if let ConnectionState::Loaded(storage) = live {
            let storage = storage.clone();
            return self.attach(live, storage).await;
        }
        if let Some(told) = self.database.told_stop().await? {
            let identity = self.identity.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
            return Err(self.state.stop_told(told, identity.member()));
        }
        let data = self.codes.connection().await?.ok_or(SyncError::NoStorage)?;
        self.connect_with(live, data).await
    }

    /// Reach the recorded location with `data`'s credentials, as a
    /// connection made from custody does; the credentials may not be in
    /// custody yet.
    async fn connect_with(
        &self,
        live: &mut ConnectionState,
        data: ConnectionCredentials,
    ) -> Result<(), SyncError> {
        let storage = self
            .connector
            .connect(
                data.location.clone(),
                self.codes.provider_auth(data.credentials).await?,
                self.device,
                self.state.clone(),
                self.waits.clone(),
                self.transfers.clone(),
            )
            .await?;
        storage.check_location_claim(self.store()).await?;
        record_reached(&self.codes, &self.database, self.store(), &data.location, &storage).await?;
        self.attach(live, storage).await
    }

    /// Whether this session holds the store's keys.
    pub fn key_state(&self) -> Result<StoreKeyState, KeyError> {
        let held = self.with_keys(|keys| keys.read())?;
        Ok(match held {
            Some(_) => StoreKeyState::Available,
            None => StoreKeyState::Locked,
        })
    }

    /// Sign in with `access`'s provider, and keep the sign-in for this session
    /// until setup publishes it.
    pub async fn authenticate(&self, access: OAuthAccess) -> Result<(), StorageSetupError> {
        let _call = self.lock_open().await?;
        self.unless_closing(self.sign_in.authenticate(access)).await
    }

    /// Before a store's first setup at a location every member reaches
    /// whole, check that it holds nothing but this store (§20.3). Reads only,
    /// so it runs before setup's first write; a location that holds several
    /// stores, and a reconnect, check nothing here.
    async fn check_new_location(
        &self,
        journal: &coven_sync::SetupJournal,
        config: &StorageConfig,
        auth: ProviderAuth,
        waits: &SetupWaits,
        progress: &mut ProgressReport<StorageSetupStep>,
    ) -> Result<(), StorageSetupError> {
        if !journal.creating() || !config.holds_one_store() {
            return Ok(());
        }
        let checking = self.connector.check_new_store(config.clone(), auth, self.store(), waits);
        setup_step::single(progress, StorageSetupStep::CheckingLocation, checking).await?;
        Ok(())
    }

    async fn check_location(&self, config: &StorageConfig) -> Result<(), StorageSetupError> {
        if self
            .codes
            .location()
            .await
            .map_err(setup_error)?
            .is_some_and(|recorded| !recorded.same_location(config))
        {
            return Err(StorageSetupError::LocationChangeUnsupported);
        }
        Ok(())
    }

    fn forget_keys(&self) -> Result<(), KeyError> {
        self.with_keys(|keys| keys.forget())
    }

    /// Read the store's keys into this session and connect.
    pub async fn unlock(self: &Arc<Self>) -> Result<ConnectedStorage, StoreKeyUnlockError> {
        self.call(|owner| async move {
            // A setup still finishing connects with its own credentials, so
            // this device may have committed none (§20.8).
            if !owner.runs.setup_finishing()
                && owner.codes.connection().await.map_err(unlock_error)?.is_none()
            {
                return Err(StoreKeyUnlockError::NoStorage);
            }
            let mut live = owner.live.lock().await;
            owner.release(&mut live).await.map_err(unlock_error)?;
            owner.connect(&mut live).await.map_err(unlock_error)?;
            let unlocked = match &*live {
                ConnectionState::Active(candidate) => candidate.sync.sequence().unlock().await,
                _ => Err(SyncError::NoStorage),
            };
            if let Err(error) = unlocked {
                let error = match owner.release(&mut live).await {
                    Ok(()) => error,
                    Err(cleanup) => SyncError::cleanup(error, cleanup),
                };
                let error = match owner.publish_released(Ok(())).await {
                    Ok(()) => error,
                    Err(cleanup) => SyncError::cleanup(error, cleanup),
                };
                return Err(unlock_error(error));
            }
            // Connected without syncing.
            owner.publish_released(Ok(())).await.map_err(unlock_error)?;
            let location =
                owner.codes.location().await.map_err(unlock_error)?.ok_or_else(|| {
                    unlock_error(
                        DbError::Invariant { what: "a connected store records its location" }
                            .into(),
                    )
                })?;
            Ok(ConnectedStorage { storage: location, key_state: StoreKeyState::Available })
        })
        .await
    }

    /// Load a store a join published once it found its admission, before
    /// anything of it was loaded: connect, through the connection the join
    /// made, and read forward with the keys its copies opened, sending each
    /// of loading's steps to `progress` (§13.2, §13.4). The loop doesn't
    /// start; a failure leaves the store as a failed pass would, for the
    /// loop's passes to go on from.
    pub async fn load_joined(
        self: &Arc<Self>,
        progress: tokio::sync::watch::Sender<Option<Progress<coven_database::LoadStep>>>,
    ) -> Result<(), SyncError> {
        self.call(|owner| async move {
            let load = async {
                let mut live = owner.live.lock().await;
                if !matches!(&*live, ConnectionState::Active(_)) {
                    owner.connect(&mut live).await?;
                }
                let ConnectionState::Active(candidate) = &*live else {
                    return Err(SyncError::NoStorage);
                };
                candidate.sync.sequence().load_joined(progress).await
            };
            match &owner.another_computer {
                Some(computer) => computer.during_join(load).await,
                None => load.await,
            }
        })
        .await
    }

    /// Drop this session's store keys and the connection that uses them.
    pub async fn forget_store_keys(self: &Arc<Self>) -> Result<(), KeyError> {
        self.call(|owner| async move {
            let mut live = owner.live.lock().await;
            let result = async {
                Self::with_passes_held(
                    &live,
                    owner
                        .files
                        .set_storage(None, async { owner.forget_keys().map_err(SyncError::from) }),
                )
                .await?;
                let (stopped, released) = owner.end_loop(&mut live).await;
                // Forgetting succeeded. A worker release failure is recorded
                // as the last pass's failure; no later custody read can turn
                // removal into an error. Stopping writes nothing else the
                // sync state reads. A failed write has failed the handle.
                if let Err(error) = released {
                    owner.show(LastPass::failed(error)).await?;
                }
                Ok(stopped?)
            }
            .await;
            result.map_err(|error| match error {
                SyncError::SecureStorage(error) => error,
                SyncError::Database(DbError::StoreClosed) => KeyError::StoreClosed,
                // A bug is the call's own `Bug`, never custody that is
                // unavailable (E15).
                error => match crate::task::CarriesBug::bug(&error) {
                    Some(bug) => KeyError::Bug(bug.clone()),
                    None => KeyError::Unavailable(Box::new(error)),
                },
            })
        })
        .await
    }
}

#[path = "storage_account.rs"]
mod account;

#[path = "storage_attempt.rs"]
mod attempt;

#[path = "storage_computer.rs"]
mod computer;

#[path = "storage_control.rs"]
mod control;

#[path = "storage_folders.rs"]
mod folders;

#[path = "storage_dropbox_folder.rs"]
mod dropbox_folder;
pub use dropbox_folder::{settle_opened_folders, OpenedFolders};

#[path = "storage_s3.rs"]
mod s3;

#[path = "storage_setup_oauth.rs"]
mod setup_oauth;

#[path = "storage_serving.rs"]
mod serving;
#[path = "storage_setup_own_computer.rs"]
mod setup_own_computer;

#[path = "storage_setup_step.rs"]
mod setup_step;
pub use setup_step::StorageSetupStep;

#[path = "storage_setup.rs"]
mod setup;
#[cfg(any(test, feature = "test-utils"))]
pub use setup::refused;

#[path = "storage_setup_run.rs"]
mod setup_run;
pub use setup_run::settle_opened;
pub use setup_run::SetupCancellation;
#[cfg(any(test, feature = "test-utils"))]
pub use setup_run::SetupHook;
#[cfg(any(test, feature = "test-utils"))]
pub use setup_run::SetupStop;

#[path = "storage_sign_in.rs"]
mod sign_in;

#[path = "storage_location.rs"]
mod location;
pub use location::record_opened;

#[path = "storage_admin.rs"]
mod admin;
pub use admin::GuidedAccessKey;

#[path = "storage_operations.rs"]
mod operations;

/// Record what `storage`, a new connection to `location` whose claim it
/// checked, finds as it attaches: the folder's label as its provider names it
/// now, so a rename since the last connection shows (§20.2), and the end of
/// each detection run whose probes it removed (§20.7).
pub(crate) async fn record_reached(
    codes: &RestoreCodes,
    database: &coven_database::StoreDatabase,
    store: StoreId,
    location: &StorageConfig,
    storage: &StorageConnection,
) -> Result<(), SyncError> {
    // A computer that keeps the store tells its name and addresses as this
    // device connects, and the introduction records them.
    if location.provider() != coven_storage::CloudProvider::OwnComputer {
        codes.record_labels(&storage.labelled_config().await?).await?;
    }
    s3::end_detection_runs(database, store, location, storage).await
}

/// How this member reaches storage over `storage` signed in with
/// `credentials`: the S3 key, the signed-in account, or the computer that
/// keeps the store (§20.2).
pub async fn member_access(
    credentials: &StorageCredentials,
    storage: &StorageConnection,
) -> Result<coven_format::MemberAccess, coven_storage::StorageError> {
    Ok(match credentials {
        StorageCredentials::S3(keys) => {
            coven_format::MemberAccess::S3AccessKey { access_key_id: keys.access_key_id.clone() }
        }
        StorageCredentials::OAuth(_) | StorageCredentials::CloudKit => {
            coven_format::MemberAccess::ProviderAccount(storage.account().await?)
        }
        StorageCredentials::OwnComputer(_) => {
            let StorageConfig::OwnComputer { key, .. } = storage.config() else {
                unreachable!("these credentials connect to a computer alone")
            };
            coven_format::MemberAccess::KeepingComputer { key }
        }
    })
}

/// The entry recording `access` as `member`'s own, when history records
/// another: setup and restore keep the recorded access the one the member
/// uses (§14.2).
pub fn access_change(
    state: &coven_database::StoreState,
    member: MemberId,
    access: coven_format::MemberAccess,
) -> Result<Option<coven_format::admin::StoreChange>, SyncError> {
    let recorded =
        state.active_member(&member).ok_or(SyncError::Removed(coven_database::Removal::Member))?;
    let current = recorded.access.as_ref().is_some_and(|held| held.same_credential(&access));
    Ok((!current).then_some(coven_format::admin::StoreChange::SetAccess { member, access }))
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
