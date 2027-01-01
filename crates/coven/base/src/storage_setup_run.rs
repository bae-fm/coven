//! Where this session's storage setup stands, and its journal (§11.6): the
//! run a cancel reads, the point of no return, and the credentials setup
//! keeps apart from the committed ones until it finishes.

use super::*;
use crate::error::reported_stop;
use coven_crypto::custody::StoreKeychain;
use coven_database::{
    DeviceStop, OperationRejection, StorageSetupOutcome, StoreDatabase, UndoCause,
};
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::StorageCredentials;
use coven_sync::SetupJournal;

/// Where this session's storage setup stands, which a cancel reads (E5).
enum SetupRun {
    /// No setup runs.
    Idle,
    /// A setup call has started and journaled nothing yet; `cancelled` once
    /// the app asked to cancel it, which it keeps until it journals.
    Called { cancelled: bool },
    /// A setup checks the provider; `cancelled` once the app asked to
    /// cancel it.
    Checking { cancelled: bool },
    /// A setup is past its point of no return: this session's, or one a
    /// crash cut, which the first connection finishes.
    Finishing,
}

/// A setup call from its start until it journals itself, when a cancel
/// already reaches it (§11.6). A call that ends before its journal ends it.
pub(super) struct SetupCall(Arc<std::sync::Mutex<SetupRun>>);

impl SetupCall {
    /// The call has journaled itself: it checks the provider now, keeping
    /// a cancel that came before. Answers whether one did.
    fn journaled(self) -> Result<bool, StorageSetupError> {
        let mut run = lock_unpoisoned(&self.0);
        match *run {
            SetupRun::Called { cancelled } => {
                *run = SetupRun::Checking { cancelled };
                Ok(cancelled)
            }
            SetupRun::Idle | SetupRun::Checking { .. } | SetupRun::Finishing => {
                Err(setup_error(DbError::Invariant { what: "a setup call runs alone" }.into()))
            }
        }
    }
}

impl Drop for SetupCall {
    fn drop(&mut self) {
        let mut run = lock_unpoisoned(&self.0);
        if matches!(*run, SetupRun::Called { .. }) {
            *run = SetupRun::Idle;
        }
    }
}

/// What cancelling storage setup did (E5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupCancellation {
    /// Setup hadn't reached its point of no return: it undoes what it
    /// wrote and fails with `StorageSetupError::Cancelled`.
    Undoing,
    /// Setup is past its point of no return, and finishes.
    Finishing,
    /// No setup is running.
    NoSetup,
}

/// A place between two of setup's steps, where a test stops it as a crash
/// would, or holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    not(any(test, feature = "test-utils")),
    expect(unreachable_pub, reason = "only test support exports it")
)]
pub enum SetupStop {
    /// Its call has started and journaled nothing.
    Called,
    /// Its row and credentials are journaled.
    Journaled,
    /// S3 detection is done.
    Detected,
    /// The provider check is done.
    Checked,
    /// Its row is past the point of no return.
    Claiming,
    /// What it claims has landed.
    Created,
    /// On the computer that keeps the store: the credentials are committed,
    /// and no file here is stored yet.
    Keeping,
    /// The connection is committed.
    Committed,
    /// Its row has ended.
    Finished,
}

/// What a test does to the next setup at one of its stops.
#[cfg(any(test, feature = "test-utils"))]
pub enum SetupHook {
    /// Stop there as a crash would: the call returns at once, undoing and
    /// finishing nothing.
    Crash(SetupStop),
    /// Say it got there on `entered`, then wait for `resume`.
    Pause {
        /// The stop to pause at.
        at: SetupStop,
        /// Sent once setup is at the stop.
        entered: tokio::sync::oneshot::Sender<()>,
        /// Setup goes on when this resolves.
        resume: tokio::sync::oneshot::Receiver<()>,
    },
}

/// The error a crash hook stops setup with.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, thiserror::Error)]
#[error("setup stopped as a crash would")]
struct Crashed;

/// Whether `error` is a crash hook's.
#[cfg(any(test, feature = "test-utils"))]
pub(super) fn crashed(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if error.is::<Crashed>() {
            return true;
        }
        cause = error.source();
    }
    false
}

/// Why setup's steps failed, with nothing having ended the setup yet: what
/// the app is told, and the stop for good behind it, when that is why.
pub(super) struct SetupFailure {
    /// The failure the app is told of.
    pub(super) error: StorageSetupError,
    /// How the device has stopped for good, if the failure reports it.
    stop: Option<DeviceStop>,
}

impl SetupFailure {
    /// The failure of a step that reads the store and answered `error`.
    pub(super) fn reading(error: SyncError) -> Self {
        Self { stop: reported_stop(&error), error: setup_error(error) }
    }
}

impl From<StorageSetupError> for SetupFailure {
    fn from(error: StorageSetupError) -> Self {
        Self { error, stop: None }
    }
}

impl From<StorageError> for SetupFailure {
    fn from(error: StorageError) -> Self {
        StorageSetupError::from(error).into()
    }
}

impl From<StorageCheckError> for SetupFailure {
    fn from(error: StorageCheckError) -> Self {
        StorageSetupError::from(error).into()
    }
}

/// Settle a setup a crash cut, as the store opens (§11.6, §20.8). A reconnect
/// on a device that the applied state stops for good ends as stopped, on
/// either side of its point of no return. Otherwise one before that point is
/// undone, with the storage folder that a first setup made, and one past it
/// stays for the first connection to finish. A setup
/// that ends here has its credentials deleted, and `coven_operations` lists
/// how it ended. Credentials a finished setup left behind go too. Answers
/// whether a setup is finishing.
pub async fn settle_opened(
    database: &StoreDatabase,
    keychain: &Arc<StoreKeychain>,
) -> Result<bool, SyncError> {
    let running = SetupJournal::running(database).await?;
    // A reconnect runs on an installation that has opened the sequence, so its
    // applied state says whether it has stopped. A setup that creates the
    // store may have been cut before that.
    let stop = match &running {
        Some(journal) if !journal.creating() => database.device_stop().await?,
        _ => None,
    };
    let past_point = running.as_ref().is_some_and(|journal| journal.location().is_some());
    if stop.is_none() && past_point {
        return Ok(true);
    }
    let outcome = match stop {
        Some(stop) => StorageSetupOutcome::Stopped(stop),
        None => StorageSetupOutcome::Undone(UndoCause::Interrupted),
    };
    // Past its point a setup's row ends before its credentials go, as when a
    // stop ends it in a session: a row still finishing connects with them.
    let (ends_first, ends_last) = match past_point {
        true => (running, None),
        false => (None, running),
    };
    if let Some(journal) = ends_first {
        journal.end(database, outcome.clone()).await?;
    }
    if ends_last.as_ref().is_some_and(SetupJournal::creating) {
        delete_storage_folder(database).await?;
    }
    let kept = keychain.clone();
    let bugs = database.bugs().clone();
    crate::task::blocking_completing("delete storage setup's credentials", bugs, move || {
        if kept.setup_credentials()?.is_some() {
            kept.delete_setup_credentials()?;
        }
        Ok::<_, KeyError>(())
    })
    .await??;
    if let Some(journal) = ends_last {
        journal.end(database, outcome).await?;
    }
    Ok(false)
}

/// Delete the storage folder that a first setup made before it was undone
/// (§20.3). The store has no location yet, so a folder there is that setup's,
/// and on another provider there is none.
async fn delete_storage_folder(database: &StoreDatabase) -> Result<(), SyncError> {
    let storage = database.kept_storage()?;
    let bugs = database.bugs().clone();
    crate::task::blocking_completing("delete an undone setup's storage folder", bugs, move || {
        storage.delete().map_err(StorageError::from)
    })
    .await??;
    Ok(())
}

/// This session's storage setup: its state, its cancel signal, its journal
/// and the credentials it keeps.
pub(super) struct SetupRuns {
    database: StoreDatabase,
    /// This store's device-only entries, where a setup keeps its own
    /// credentials until it finishes (§11.6).
    keychain: Arc<StoreKeychain>,
    /// Shared with the [`SetupCall`] that ends a call before its journal.
    run: Arc<std::sync::Mutex<SetupRun>>,
    /// Wakes a setup checking the provider when the app cancels it.
    cancel_asked: tokio::sync::Notify,
    /// What the next setup does at one of its stops, for a test.
    #[cfg(any(test, feature = "test-utils"))]
    hook: std::sync::Mutex<Option<SetupHook>>,
}

impl SetupRuns {
    /// `finishing` once opening found a setup past its point of no return.
    pub(super) fn new(
        database: StoreDatabase,
        keychain: Arc<StoreKeychain>,
        finishing: bool,
    ) -> Self {
        Self {
            database,
            keychain,
            run: Arc::new(std::sync::Mutex::new(match finishing {
                true => SetupRun::Finishing,
                false => SetupRun::Idle,
            })),
            cancel_asked: tokio::sync::Notify::new(),
            #[cfg(any(test, feature = "test-utils"))]
            hook: std::sync::Mutex::new(None),
        }
    }

    /// Cancel this session's setup (E5): before its point of no return it
    /// undoes what it wrote; past it, it finishes.
    pub(super) fn cancel_setup(&self) -> SetupCancellation {
        let answer = match &mut *lock_unpoisoned(&self.run) {
            SetupRun::Idle => SetupCancellation::NoSetup,
            SetupRun::Called { cancelled } | SetupRun::Checking { cancelled } => {
                *cancelled = true;
                SetupCancellation::Undoing
            }
            SetupRun::Finishing => SetupCancellation::Finishing,
        };
        self.cancel_asked.notify_waiters();
        answer
    }

    /// Whether a setup is past its point of no return and not yet finished.
    pub(super) fn setup_finishing(&self) -> bool {
        matches!(*lock_unpoisoned(&self.run), SetupRun::Finishing)
    }

    /// `Cancelled` once the app has cancelled the setup checking now.
    pub(super) fn check_cancel(&self) -> Result<(), StorageSetupError> {
        match *lock_unpoisoned(&self.run) {
            SetupRun::Checking { cancelled: true } => Err(StorageSetupError::Cancelled),
            _ => Ok(()),
        }
    }

    /// Resolves once the app has cancelled the setup checking now.
    pub(super) async fn cancelled(&self) {
        loop {
            let notified = self.cancel_asked.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.check_cancel().is_err() {
                return;
            }
            notified.await;
        }
    }

    /// Where a test stops or holds setup.
    pub(super) async fn reached(
        &self,
        #[cfg_attr(
            not(any(test, feature = "test-utils")),
            expect(unused_variables, reason = "only tests stop setup")
        )]
        at: SetupStop,
    ) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let hook = {
                let mut held = lock_unpoisoned(&self.hook);
                match &*held {
                    Some(SetupHook::Crash(stop) | SetupHook::Pause { at: stop, .. })
                        if *stop == at =>
                    {
                        held.take()
                    }
                    _ => None,
                }
            };
            match hook {
                Some(SetupHook::Crash(_)) => {
                    return Err(StorageFailure::Network.with_source(Crashed));
                }
                Some(SetupHook::Pause { entered, resume, .. }) => {
                    entered.send(()).expect("the test waits for the pause");
                    resume.await.expect("the test resumes the pause");
                }
                None => {}
            }
        }
        Ok(())
    }

    /// Have the next setup stop or wait at one of its stops.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn test_setup_hook(&self, hook: SetupHook) {
        *lock_unpoisoned(&self.hook) = Some(hook);
    }

    /// Start a setup call, which a cancel reaches from now on (§11.6).
    /// Refused while another runs, or one past its point of no return is
    /// still finishing.
    pub(super) fn start_setup(&self) -> Result<SetupCall, StorageSetupError> {
        let mut run = lock_unpoisoned(&self.run);
        if !matches!(*run, SetupRun::Idle) {
            return Err(StorageSetupError::SetupRunning);
        }
        *run = SetupRun::Called { cancelled: false };
        Ok(SetupCall(self.run.clone()))
    }

    /// Journal `call`'s setup before its first write to storage: its row,
    /// `creating` when it makes the store, then `credentials`, kept apart
    /// from the committed ones (§11.6). A cancel that came before the row
    /// undoes it at once.
    pub(super) async fn begin_setup(
        &self,
        call: SetupCall,
        creating: bool,
        credentials: &StorageCredentials,
    ) -> Result<SetupJournal, StorageSetupError> {
        let journal = SetupJournal::start(&self.database, creating).await.map_err(setup_error)?;
        match call.journaled() {
            Ok(false) => {}
            Ok(true) => return Err(self.undo_setup(&journal, StorageSetupError::Cancelled).await),
            Err(error) => return Err(self.undo_setup(&journal, error).await),
        }
        let kept = credentials
            .encode()
            .map_err(StorageSetupError::from)
            .and_then(|bytes| Ok(self.keychain.set_setup_credentials(&bytes)?));
        if let Err(error) = kept {
            return Err(self.undo_setup(&journal, error).await);
        }
        self.reached(SetupStop::Journaled).await?;
        Ok(journal)
    }

    /// Undo a setup before its point of no return: the storage folder that a
    /// first setup made on this computer goes, then its credentials, then its
    /// row ends cancelled, stopped when `failure` reports a stop for
    /// good, or else undone with its error (§11.6, §20.8). Nothing it wrote
    /// to storage is state: a test object or a probe is space.
    pub(super) async fn undo_setup(
        &self,
        journal: &SetupJournal,
        failure: impl Into<SetupFailure>,
    ) -> StorageSetupError {
        let SetupFailure { error, stop } = failure.into();
        let outcome = match (&error, stop) {
            (StorageSetupError::Cancelled, _) => StorageSetupOutcome::Cancelled,
            (_, Some(stop)) => StorageSetupOutcome::Stopped(stop),
            (error, None) => {
                StorageSetupOutcome::Undone(UndoCause::Failed { error: error.to_string() })
            }
        };
        match self.drop_setup(journal, outcome).await {
            Ok(()) => error,
            Err(cleanup) => setup::with_cleanup(error, cleanup),
        }
    }

    /// Undo a setup whose claim was refused before anything it claimed
    /// landed: its row ends with the refusal, and its credentials go (§11.2,
    /// §11.6). Returns the refusal once setup is undone; the error is the
    /// refusal with the failure that kept setup from being undone.
    pub(super) async fn refuse_setup(
        &self,
        journal: &SetupJournal,
        error: SyncError,
    ) -> Result<SyncError, SyncError> {
        let outcome = match &error {
            SyncError::Rejected(reason) => StorageSetupOutcome::Rejected(reason.clone()),
            SyncError::StoreOwner => StorageSetupOutcome::Rejected(OperationRejection::StoreOwner),
            error => StorageSetupOutcome::Undone(UndoCause::Failed { error: error.to_string() }),
        };
        self.drop_refused_or_stopped(journal, outcome, error).await
    }

    /// End a setup past its point of no return on a device that `stop`
    /// stopped for good: its row ends as stopped, and its credentials go
    /// (§20.8). Returns `error`, which reports the stop, once setup has
    /// ended; the error is `error` with the failure that kept it from ending.
    pub(super) async fn stop_setup(
        &self,
        journal: &SetupJournal,
        stop: DeviceStop,
        error: SyncError,
    ) -> Result<SyncError, SyncError> {
        self.drop_refused_or_stopped(journal, StorageSetupOutcome::Stopped(stop), error).await
    }

    /// Drop a setup that `error` ended past its point of no return. Its row
    /// ends first: without its credentials a row still finishing could never
    /// connect, and opening the store deletes credentials a crash left after
    /// the row (`early_forget_strands` in the sequence proofs).
    async fn drop_refused_or_stopped(
        &self,
        journal: &SetupJournal,
        outcome: StorageSetupOutcome,
        error: SyncError,
    ) -> Result<SyncError, SyncError> {
        let ended = async {
            self.finish_setup(journal, outcome).await?;
            self.reached(SetupStop::Finished).await?;
            self.keychain.delete_setup_credentials()?;
            Ok::<_, SyncError>(())
        };
        match ended.await {
            Ok(()) => Ok(error),
            Err(cleanup) => Err(SyncError::cleanup(error, cleanup)),
        }
    }

    /// End a setup before its point of no return: a first setup's storage
    /// folder goes, then the credentials, then the row ends with `outcome`.
    /// Undoing it needs no credentials, so a crash between two of them is
    /// undone as the store opens.
    async fn drop_setup(
        &self,
        journal: &SetupJournal,
        outcome: StorageSetupOutcome,
    ) -> Result<(), SyncError> {
        if journal.creating() {
            delete_storage_folder(&self.database).await?;
        }
        self.keychain.delete_setup_credentials()?;
        self.finish_setup(journal, outcome).await
    }

    /// Pass setup's point of no return, claiming at `location`, unless the
    /// app has cancelled it: from here on a cancel is answered `Finishing`.
    pub(super) async fn pass_point(
        &self,
        journal: &mut SetupJournal,
        location: StorageConfig,
    ) -> Result<(), StorageSetupError> {
        {
            let mut run = lock_unpoisoned(&self.run);
            if matches!(*run, SetupRun::Checking { cancelled: true }) {
                return Err(StorageSetupError::Cancelled);
            }
            *run = SetupRun::Finishing;
        }
        if let Err(error) = journal.claim(&self.database, location).await {
            *lock_unpoisoned(&self.run) = SetupRun::Checking { cancelled: false };
            return Err(setup_error(error));
        }
        Ok(())
    }

    /// End the setup's row with `outcome`: no setup runs from here on.
    pub(super) async fn finish_setup(
        &self,
        journal: &SetupJournal,
        outcome: StorageSetupOutcome,
    ) -> Result<(), SyncError> {
        journal.end(&self.database, outcome).await?;
        *lock_unpoisoned(&self.run) = SetupRun::Idle;
        Ok(())
    }

    /// The credentials a setup past its point of no return connects with.
    pub(super) fn kept_credentials(&self) -> Result<StorageCredentials, SyncError> {
        let bytes = self
            .keychain
            .setup_credentials()?
            .ok_or(DbError::Invariant { what: "a finishing setup keeps its credentials" })?;
        Ok(StorageCredentials::decode(bytes.as_bytes())?)
    }

    /// Delete the credentials a finished setup kept. Deleting an absent
    /// entry succeeds.
    pub(super) fn delete_setup_credentials(&self) -> Result<(), KeyError> {
        self.keychain.delete_setup_credentials()
    }
}

#[cfg(test)]
#[path = "storage_setup_run_tests.rs"]
mod tests;
