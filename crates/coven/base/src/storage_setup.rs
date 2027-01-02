//! Storage setup as an operation (§11.6, §20.8). Setup journals itself
//! before its first write to storage, keeping the credentials it connects
//! with apart from the committed ones. Until its point of no return a
//! cancel or a failure undoes it, and opening the store undoes one a crash
//! cut. Past that point it finishes: in the call, or after a crash in the
//! first connection attempt, with the credentials it kept. Only finishing
//! commits the connection. A claim refused past the point ends it, and so
//! does a stop for good on either side of it.

use super::*;
use crate::error::reported_stop;
use coven_database::{DeviceStop, StorageSetupOutcome};
use coven_storage::{CheckEnd, OwnComputerAccess};
use coven_sync::{DeviceIdEvidence, SetupJournal};
#[cfg(any(test, feature = "test-utils"))]
use setup_run::{crashed, SetupHook};
use setup_run::{SetupCall, SetupCancellation, SetupFailure, SetupStop};

/// How a setup past its point of no return ended with no connection, and the
/// error that says why.
pub(super) enum SetupEnd {
    /// A claim was refused before it landed, which is about this setup alone.
    Refused(SyncError),
    /// The device has stopped for good, whatever it connects with.
    Stopped(SyncError),
}

impl SetupEnd {
    fn map(self, change: impl FnOnce(SyncError) -> SyncError) -> Self {
        match self {
            Self::Refused(error) => Self::Refused(change(error)),
            Self::Stopped(error) => Self::Stopped(change(error)),
        }
    }

    fn into_error(self) -> SyncError {
        match self {
            Self::Refused(error) | Self::Stopped(error) => error,
        }
    }
}

/// The connections a setup past its point of no return finishes on: the
/// store's, which it commits, and the one its own requests go through.
struct FinishingConnections {
    storage: Arc<StorageConnection>,
    setup: Arc<StorageConnection>,
}

/// A setup failure, and the undo or start that failed after it.
#[derive(Debug, thiserror::Error)]
#[error("{operation}; cleanup failed: {cleanup}")]
struct SetupCleanup {
    operation: StorageSetupError,
    #[source]
    cleanup: SyncError,
}

pub(super) fn with_cleanup(operation: StorageSetupError, cleanup: SyncError) -> StorageSetupError {
    StorageSetupError::Internal(Box::new(SetupCleanup { operation, cleanup }))
}

impl StorageConnections {
    /// Cancel this session's setup (E5): before its point of no return it
    /// undoes what it wrote; past it, it finishes.
    pub fn cancel_setup(&self) -> SetupCancellation {
        self.runs.cancel_setup()
    }

    /// Have the next setup stop or wait at one of its stops.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_setup_hook(&self, hook: SetupHook) {
        self.runs.test_setup_hook(hook);
    }

    /// Journal `call`'s setup before its first write to storage (§11.6).
    pub(super) async fn begin_setup(
        &self,
        call: SetupCall,
        credentials: &StorageCredentials,
    ) -> Result<SetupJournal, StorageSetupError> {
        self.runs.reached(SetupStop::Called).await?;
        let creating = self.codes.location().await.map_err(setup_error)?.is_none();
        self.runs.begin_setup(call, creating, credentials).await
    }

    /// Run setup's `steps` under `journal`. A failure before the point of no
    /// return undoes setup. One after it leaves setup finishing, unless a
    /// refusal or a stop for good ended it: the connection the store had
    /// closes, and an attempt starts that finishes setup as it connects
    /// (§11.6; `SetupConnection` in the sequence proofs).
    pub(super) async fn run_setup<T>(
        self: &Arc<Self>,
        mut journal: SetupJournal,
        steps: impl AsyncFnOnce(&mut SetupJournal) -> Result<T, SetupFailure>,
    ) -> Result<T, StorageSetupError> {
        let failure = match steps(&mut journal).await {
            Ok(done) => return Ok(done),
            Err(failure) => failure,
        };
        #[cfg(any(test, feature = "test-utils"))]
        if crashed(&failure.error) {
            return Err(failure.error);
        }
        if journal.location().is_none() {
            return Err(self.runs.undo_setup(&journal, failure).await);
        }
        let error = failure.error;
        if self.runs.setup_finishing() {
            let closed = self.disconnect(&mut *self.live.lock().await).await;
            if let Err(cleanup) = SyncError::after_cleanup(closed, self.start_locked().await) {
                return Err(with_cleanup(error, cleanup));
            }
        }
        Err(error)
    }

    /// Check and connect `config` reached through `auth`, under `journal`.
    /// A new OAuth sign-in is `sign_in`, the session custody `auth`
    /// refreshes in until setup commits it to device custody. Reconnecting
    /// then loads what other devices published; a cancel still undoes setup
    /// meanwhile. Then setup passes its point of no return and finishes.
    /// The setup call's own requests, its checks and its claims, go through
    /// a connection made beside the store's that takes the call's `waits`
    /// and sends rate-limited requests again while they allow; the store's
    /// connection, which the sequence, the files and the sync loop keep,
    /// never does (§20.8). Its steps go to `progress`, from `Connecting` on.
    pub(super) async fn setup_connection(
        self: &Arc<Self>,
        journal: &mut SetupJournal,
        config: StorageConfig,
        auth: ProviderAuth,
        sign_in: Option<Arc<SessionSignIn>>,
        waits: SetupWaits,
        progress: &mut ProgressReport<StorageSetupStep>,
    ) -> Result<StorageSetup, SetupFailure> {
        progress.begin(StorageSetupStep::Connecting, 1);
        let credentials = auth.credentials();
        let storage = self
            .connector
            .connect(
                config.clone(),
                auth,
                self.device,
                self.state.clone(),
                self.waits.clone(),
                self.transfers.clone(),
            )
            .await?;
        let setup = Arc::new(storage.during_setup(waits));
        if !journal.creating() {
            setup.check_location_claim(self.store()).await?;
        }
        // The folder's label as this sign-in reads it, never one the app
        // passed (§20.2).
        let config = setup.labelled_config().await?;
        let path = ObjectPath::file(self.store(), self.device, ObjectId(self.ids.new_id()));
        let checked =
            check_provider(&setup, &self.state, path, || self.runs.check_cancel().is_err());
        match checked.await.map_err(setup_error)? {
            Ok(CheckEnd::Passed) => {}
            Ok(CheckEnd::Stopped) => return Err(StorageSetupError::Cancelled.into()),
            Err(error) => return Err(error.into()),
        }
        progress.done(1);
        self.runs.reached(SetupStop::Checked).await?;
        self.runs.check_cancel()?;
        let mut live = self.live.lock().await;
        let sync = self.sequence(storage.clone(), &live).await.map_err(setup_error)?;
        // The claims, and the catch-up an existing store needs, are the
        // setup call's own requests, sent on its connection.
        let claiming = Arc::new(sync.reconnect(setup.clone()));
        if !journal.creating() {
            let relayed = std::sync::Mutex::new(&mut *progress);
            let loading = claiming
                .subscribe_progress()
                .forward(claiming.sequence().unlock_admitted(), |load| {
                    lock_unpoisoned(&relayed).relay(setup_step::loading(load))
                });
            // Loading claims nothing, so a cancel still undoes setup.
            tokio::select! {
                biased;
                () = self.runs.cancelled() => return Err(StorageSetupError::Cancelled.into()),
                loaded = loading => loaded.map_err(SetupFailure::reading)?,
            }
        }
        self.runs.pass_point(journal, config.clone()).await?;
        self.runs.reached(SetupStop::Claiming).await?;
        let restore_code = self
            .finish_setup(
                &mut live,
                journal,
                sync,
                claiming,
                FinishingConnections { storage, setup },
                credentials,
                sign_in,
                false,
                Some(self),
                progress,
            )
            .await
            .and_then(|claimed| claimed.map_err(SetupEnd::into_error))
            .map_err(setup_error)?;
        Ok(StorageSetup {
            connection: ConnectedStorage { storage: config, key_state: StoreKeyState::Available },
            restore_code,
        })
    }

    /// Finish a setup that a failure or a crash left past its point of no
    /// return, connecting with the credentials it kept, as the next
    /// connection does (§11.6). An OAuth sign-in refreshes in this session's
    /// custody until finishing commits it. The inner error says how setup
    /// ended with no connection.
    pub(super) async fn resume_setup(
        &self,
        live: &mut ConnectionState,
        journal: SetupJournal,
    ) -> Result<Result<(), SetupEnd>, SyncError> {
        let location = journal
            .location()
            .ok_or(DbError::Invariant { what: "a finishing setup is past its point of no return" })?
            .clone();
        let credentials = self.runs.kept_credentials()?;
        let (auth, sign_in) = match &credentials {
            StorageCredentials::S3(keys) => (ProviderAuth::S3(keys.clone()), None),
            StorageCredentials::CloudKit => (ProviderAuth::CloudKit, None),
            StorageCredentials::OwnComputer(access) => {
                let introduction = self.codes.introduction();
                let (access, objects) = (access.clone(), self.objects.clone());
                let reach = self.reach.clone();
                (ProviderAuth::own_computer(access, objects, introduction, reach), None)
            }
            StorageCredentials::StorageService(access) => {
                let (access, introduction) = (access.clone(), self.codes.introduction());
                (ProviderAuth::StorageService { access, introduction }, None)
            }
            StorageCredentials::OAuth(tokens) => {
                let sign_in = self.sign_in.session(tokens.clone());
                let auth = ProviderAuth::OAuth { tokens: tokens.clone(), custody: sign_in.clone() };
                (auth, Some(sign_in))
            }
        };
        let storage = self
            .connector
            .connect(
                location,
                auth,
                self.device,
                self.state.clone(),
                self.waits.clone(),
                self.transfers.clone(),
            )
            .await?;
        let sync = self.sequence(storage.clone(), live).await?;
        let claiming = Arc::new(sync.reconnect(storage.clone()));
        let mut progress =
            ProgressReport::new(tokio::sync::watch::channel(None).0, self.clock.clone());
        self.finish_setup(
            live,
            &journal,
            sync,
            claiming,
            FinishingConnections { storage: storage.clone(), setup: storage },
            credentials,
            sign_in,
            true,
            None,
            &mut progress,
        )
        .await
        .map(|claimed| claimed.map(drop))
    }

    /// Past the point of no return: claim what creating the store or a
    /// changed access needs on the candidate's own connection, commit its
    /// store connection, make each file here stored when this computer keeps
    /// the store (§20.3), end the journal row with its outcome and install
    /// `sync`. With `starting`, the
    /// owner of this connection, start its loop and follow the location's
    /// account (§11.6, §6.7). A reconnect resumed after a crash catches up
    /// first, when `catch_up`. A claim refused before it landed undoes setup,
    /// and a stop for good ends it: the inner error says which, and the outer
    /// one is any other failure, which may leave setup finishing.
    #[expect(
        clippy::too_many_arguments,
        reason = "the call and a crash's resumption differ in each"
    )]
    async fn finish_setup(
        &self,
        live: &mut ConnectionState,
        journal: &SetupJournal,
        sync: Arc<SequenceSync>,
        claiming: Arc<SequenceSync>,
        candidate: FinishingConnections,
        credentials: StorageCredentials,
        sign_in: Option<Arc<SessionSignIn>>,
        catch_up: bool,
        starting: Option<&Arc<Self>>,
        progress: &mut ProgressReport<StorageSetupStep>,
    ) -> Result<Result<SecretText, SetupEnd>, SyncError> {
        let location = journal
            .location()
            .ok_or(DbError::Invariant { what: "a finishing setup is past its point of no return" })?
            .clone();
        // The location the setup commits below, which the row records once
        // it has.
        let committed = location.clone();
        let FinishingConnections { storage, setup } = candidate;
        let access = member_access(&credentials, &setup).await?;
        // The old provider remains installed until every fallible step
        // succeeds. Its stopped or started state survives a claim that ends
        // setup; after any other failure, `run_setup` closes it.
        let prepared = Self::with_passes_held(live, async {
            let claimed = if journal.creating() {
                progress.begin(StorageSetupStep::CreatingStore, 1);
                match setup.claim_location(self.store()).await {
                    Ok(()) => self.claim_creation(&claiming, access, progress).await,
                    Err(error) => Err(error.into()),
                }
            } else {
                self.claim_access(&claiming, access, catch_up, progress).await
            };
            let slot = match claimed {
                Ok(slot) => slot,
                Err(error) => return self.end_unclaimed(journal, error).await.map(Err),
            };
            self.runs.reached(SetupStop::Created).await?;
            let keeps = matches!(
                credentials,
                StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(_))
            );
            let (commit, restore_code) = self
                .codes
                .prepare_setup(ConnectionCredentials { location, credentials }, sign_in)
                .await?;
            // Claims may use file transfers; only the custody commit, and on
            // the computer that keeps the store the change of each file here
            // to a stored one, run inside the transfer exclusion needed to
            // replace their provider.
            let ready = async {
                drop(commit()?);
                if keeps {
                    self.runs.reached(SetupStop::Keeping).await?;
                    self.files.keep_store().await?;
                }
                Ok(())
            };
            self.files.set_storage(Some(storage.clone()), ready).await?;
            self.runs.reached(SetupStop::Committed).await?;
            Ok::<_, SyncError>(Ok((slot, restore_code)))
        })
        .await;
        let (slot, restore_code) = match prepared? {
            Ok(claimed) => claimed,
            // Setup ended with nothing claimed: the earlier connection's
            // passes go on.
            Err(ended) => return Ok(Err(ended.map(|error| Self::resume_passes(live, error)))),
        };
        let outcome = match slot {
            Some(slot) => StorageSetupOutcome::Landed(slot),
            None => StorageSetupOutcome::Satisfied,
        };
        self.runs.finish_setup(journal, outcome).await?;
        self.runs.reached(SetupStop::Finished).await?;
        // The row has ended, so these are credentials nothing uses. They are
        // the provider's secrets, so a delete that fails fails the setup's
        // end to its caller, after the connection below is activated: the
        // setup stands, and a call that retries the delete finds it done
        // (an absent entry succeeds).
        let deleted = self.runs.delete_setup_credentials();
        // The picker is done with: no new Dropbox folder is waited for.
        let folders_ended = self.dropbox.end().await;
        let released = self.close_live(live).await;
        let started = self.activate(live, storage, sync, starting.is_some()).await;
        // Ahead of the cleanup's failures below, which leave the connection up.
        if let Some(owner) = starting {
            owner.follow_account(&committed);
        }
        // Custody and provider are committed, and setup read the store to its
        // end. Worker failures now belong to the sync state; setup must
        // return the connection it published. A row that can't be written
        // has failed the handle, which every later call reports; what it
        // would have recorded goes to the log.
        let recorded = coven_database::RecordedLocation::Connected(committed);
        if let Err(written) = self.location.record(recorded, Some(self.clock.now())).await {
            tracing::warn!("storage set up after setup can't be recorded: {written}");
        }
        if let Err(error) = SyncError::after_cleanup(released, started) {
            let failure = LastPass::failed(error);
            if let Err(written) = self.show(failure.clone()).await {
                tracing::warn!(
                    ?failure,
                    "how sync failed after setup can't be recorded: {written}"
                );
            }
        }
        deleted.map_err(SyncError::from)?;
        folders_ended?;
        Ok(Ok(restore_code))
    }

    /// What a claim that failed with `error`, past the point of no return,
    /// leaves. A stop for good ends setup, and so does a refusal (§11.6,
    /// §20.8). Any other failure is the outer error, and leaves setup
    /// finishing.
    async fn end_unclaimed(
        &self,
        journal: &SetupJournal,
        error: SyncError,
    ) -> Result<SetupEnd, SyncError> {
        if let Some(stop) = reported_stop(&error) {
            return self.runs.stop_setup(journal, stop, error).await.map(SetupEnd::Stopped);
        }
        if !refused(&error) {
            return Err(error);
        }
        // The device's removal can take the slot of the claim: reading on,
        // setup then finds that the applied state refuses the change (§20.8).
        if matches!(error, SyncError::Rejected(_)) {
            if let Some(stop) = self.database.device_stop().await? {
                let stopped = self.stop_error(stop)?;
                return self.runs.stop_setup(journal, stop, stopped).await.map(SetupEnd::Stopped);
            }
        }
        self.runs.refuse_setup(journal, error).await.map(SetupEnd::Refused)
    }

    /// The error that reports `stop`, which the applied state shows.
    fn stop_error(&self, stop: DeviceStop) -> Result<SyncError, SyncError> {
        Ok(match stop {
            DeviceStop::Removed(removal) => SyncError::Removed(removal),
            DeviceStop::Replaced => SyncError::DeviceIdInUse(DeviceIdEvidence::Replaced),
            DeviceStop::MemberKeysReplaced => {
                let identity = self.identity.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
                SyncError::MemberKeysReplaced { member: identity.member(), by: None }
            }
            DeviceStop::Copied => {
                return Err(DbError::Invariant { what: "the applied state shows no copy" }.into())
            }
        })
    }

    /// Create the store, once its location is claimed where it holds one
    /// store (§20.3): send the slot 1 creation decided, then claim Set up
    /// storage (§10.3). A crash may have left either sent or applied: they
    /// are settled first, and an applied one claims nothing more.
    async fn claim_creation(
        &self,
        sync: &Arc<SequenceSync>,
        access: coven_format::MemberAccess,
        progress: &mut ProgressReport<StorageSetupStep>,
    ) -> Result<Option<coven_merge::Slot>, SyncError> {
        sync.operations().publish_creation().await?;
        sync.operations()
            .administer_at(coven_format::admin::StoreChange::SetUpStorage { access })
            .await?;
        progress.done(1);
        Ok(Some(coven_merge::Slot::FIRST))
    }

    /// Record changed access for an existing device (§10.1, §14.2), once a
    /// reconnect resumed after a crash has caught up, when `catch_up`.
    async fn claim_access(
        &self,
        sync: &Arc<SequenceSync>,
        access: coven_format::MemberAccess,
        catch_up: bool,
        progress: &mut ProgressReport<StorageSetupStep>,
    ) -> Result<Option<coven_merge::Slot>, SyncError> {
        if catch_up {
            sync.sequence().unlock_admitted().await?;
        }
        let member = self.identity.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let state = self.database.store_state().await?;
        match access_change(&state, member.member(), access)? {
            Some(change) => {
                let recording = sync.operations().administer_at(change);
                setup_step::single(progress, StorageSetupStep::RecordingAccess, recording).await
            }
            None => Ok(None),
        }
    }
}

/// Run the provider check (§20.8) on `connection` with a sealed test object
/// at `path`, which `state` lets the check publish, stopping between its
/// steps once `stopped` answers true. The outer error is a failure to seal
/// the object; the inner one the check's.
pub(super) async fn check_provider(
    connection: &StorageConnection,
    state: &coven_sync::SequenceState,
    path: ObjectPath,
    stopped: impl Fn() -> bool,
) -> Result<Result<CheckEnd, StorageCheckError>, SyncError> {
    let plaintext = b"coven storage check";
    let header = coven_format::file::FileHeader::new(plaintext.len() as u64);
    let key = coven_crypto::FileKey::generate()?;
    let mut bytes = header.encode().to_vec();
    bytes.extend(header.seal_chunk(&key, path.as_str(), 0, plaintext).map_err(
        |error| match error {
            coven_format::file::FileError::Format(error) => SyncError::from(error),
            coven_format::file::FileError::Crypto(error) => SyncError::from(error),
        },
    )?);
    let _permit = state.permit_provider_check(&path);
    Ok(coven_storage::check_provider(connection, &path, &bytes, stopped).await)
}

/// Whether a claim past the point of no return was refused before it
/// landed: another store holds the location or slot 1, or the caught-up
/// history refuses the access change. Any other failure is retried.
#[cfg_attr(
    not(any(test, feature = "test-utils")),
    expect(unreachable_pub, reason = "only test support exports it")
)]
pub fn refused(error: &SyncError) -> bool {
    match error {
        SyncError::Rejected(_) | SyncError::StoreOwner => true,
        SyncError::Storage(error) => matches!(
            error.failure(),
            StorageFailure::StoreExists | StorageFailure::OwnLocationRequired
        ),
        _ => false,
    }
}

#[cfg(test)]
#[path = "storage_setup_tests.rs"]
mod tests;
