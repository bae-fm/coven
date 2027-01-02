//! Application calls delegate to database, custody, operation and file owners.

#[path = "file.rs"]
mod file;

#[path = "storage_credentials.rs"]
mod credentials;

#[path = "handle_sync.rs"]
mod sync_control;

#[path = "handle_sync_status.rs"]
mod sync_status;

#[path = "member_keys.rs"]
mod member_keys;

#[path = "handle_delete.rs"]
mod deletion;
pub use deletion::IfUnsent;

#[path = "handle_folders.rs"]
mod folders;

#[path = "handle_file_cleanup.rs"]
mod file_cleanup;

#[path = "handle_discarded_devices.rs"]
mod discarded_devices;

#[path = "handle_local_bytes.rs"]
mod local_bytes;

#[path = "handle_transfers.rs"]
mod transfers;

#[path = "handle_uploads.rs"]
mod uploads;

#[path = "handle_pairing.rs"]
mod handle_pairing;
#[path = "handle_serving.rs"]
mod serving;
#[path = "handle_writes.rs"]
mod writes;

#[path = "circles.rs"]
mod circles;
pub use circles::Circles;

use crate::*;
use coven_crypto::custody::{StoreCustody, StoreKeychain};
use coven_database::{LiveReads, StoreDatabase};
use coven_foundation::clock::ClockRef;
use coven_foundation::locks::lock_unpoisoned;
use coven_storage::{ServiceAddress, StorageAmount};
use std::sync::{Arc, Mutex};

/// A shared handle to the open store and its running work (Appendix F.4).
/// Administrative changes catch up with storage before starting and report
/// a refusal by the applied state as `SyncError::Rejected`, including its
/// typed target.
#[derive(Clone)]
pub struct CovenHandle {
    // Drops first, so the store is closing before this clone of the
    // database goes.
    _scope: Arc<HandleScope>,
    database: StoreDatabase,
    files: coven_sync::Files,
    /// The store's operation steps, which an app's write runs.
    steps: Arc<coven_sync::OperationSteps>,
    waits: Arc<coven_sync::RetryWaits>,
    state: Arc<coven_sync::SequenceState>,
    /// The store's restore codes and recorded location.
    codes: coven_sync::RestoreCodes,
    /// Follows the store's watch of the device's network (§6.7).
    network: Arc<coven_sync::NetworkFollow>,
    /// Ends invites as their lifetimes end, connected or not (§13.2).
    expiry: Arc<coven_sync::InviteExpiry>,
    storage: Arc<crate::StorageConnections>,
    custody: Arc<Mutex<Option<StoreCustody>>>,
    directory: StoreDir,
    keychain: Arc<StoreKeychain>,
    device: DeviceId,
    /// The store's clock, which paces what a deletion reports.
    clock: ClockRef,
    /// Run where the next deletion is about to write its record, for a test.
    #[cfg(any(test, feature = "test-utils"))]
    deletion_gate: Arc<Mutex<Option<DeletionGate>>>,
}

/// What a test runs as a deletion is about to write its record.
#[cfg(any(test, feature = "test-utils"))]
type DeletionGate = Box<dyn FnOnce() + Send>;

/// The app's hold on the store: ending it, as the last clone of the handle
/// drops, marks the store closing though workers still hold the database
/// (F.4).
struct HandleScope(StoreDatabase);

impl Drop for HandleScope {
    fn drop(&mut self) {
        self.0.begin_close();
    }
}

impl std::fmt::Debug for CovenHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CovenHandle").finish_non_exhaustive()
    }
}

impl CovenHandle {
    /// A handle over one open store's owners.
    #[doc(hidden)]
    pub fn new(
        database: StoreDatabase,
        custody: StoreCustody,
        files: coven_sync::Files,
        steps: Arc<coven_sync::OperationSteps>,
        waits: Arc<coven_sync::RetryWaits>,
        state: Arc<coven_sync::SequenceState>,
        codes: coven_sync::RestoreCodes,
        network: Arc<coven_sync::NetworkFollow>,
        expiry: coven_sync::InviteExpiry,
        storage: Arc<crate::StorageConnections>,
        directory: StoreDir,
        keychain: Arc<StoreKeychain>,
        device: DeviceId,
        clock: ClockRef,
    ) -> Self {
        Self {
            _scope: Arc::new(HandleScope(database.clone())),
            database,
            files,
            steps,
            waits,
            state,
            codes,
            network,
            expiry: Arc::new(expiry),
            storage,
            custody: Arc::new(Mutex::new(Some(custody))),
            directory,
            keychain,
            device,
            clock,
            #[cfg(any(test, feature = "test-utils"))]
            deletion_gate: Arc::new(Mutex::new(None)),
        }
    }

    /// The store's stable id, including before storage is configured.
    pub fn store_id(&self) -> StoreId {
        self.directory.id()
    }

    /// The store's current name, from this device's committed state (E9).
    pub async fn store_name(&self) -> CovenResult<String> {
        self.database.store_name().await.map_err(CovenError::from)
    }

    /// The same name query, live (E4).
    pub fn subscribe_store_name(&self) -> LiveQuery<String, CovenError> {
        self.database.subscribe_store_name()
    }

    /// Renames the store, in a write of its own (`CovenWrite::rename_store`).
    pub async fn rename_store(&self, name: &str) -> Result<Option<OperationId>, SyncError> {
        let name = name.to_owned();
        self.write(move |write| write.rename_store(&name)).await
    }

    /// This installation's device id, available before setup and retained after close.
    pub fn device_id(&self) -> DeviceId {
        self.device
    }

    /// The committed storage location, without credentials or provider requests.
    /// None before setup; once set up, it stays. A closed handle refuses the call.
    pub async fn storage_config(&self) -> Result<Option<StorageConfig>, SyncError> {
        self.storage.storage_config().await
    }

    /// How many file uploads and file downloads run at once. Each upload checks the
    /// upload limit as it starts; a pin captures the download limit.
    pub fn transfer_limits(&self) -> TransferLimits {
        self.files.transfer_limits()
    }
    /// Set limits for future transfers; transfers already running continue.
    pub fn set_transfer_limits(&self, limits: TransferLimits) {
        self.files.set_transfer_limits(limits);
    }

    /// Check S3 safety and provider operations, then set up S3 using this
    /// member's own access key. The returned location is the recorded one,
    /// carrying detected settings when the endpoint needed them.
    /// `on_progress` is called on this task with each step as it runs (E1).
    pub async fn setup_s3_storage(
        &self,
        storage: StorageConfig,
        access_key_id: String,
        secret_access_key: SecretText,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError> {
        let (progress, watched) = tokio::sync::watch::channel(None);
        let setup = self.setup_s3_reporting(storage, access_key_id, secret_access_key, progress);
        coven_foundation::progress::forward(watched, setup, on_progress).await
    }

    /// The S3 setup [`Self::setup_s3_storage`] runs, reporting its steps
    /// into `progress` as it runs them.
    #[doc(hidden)]
    pub async fn setup_s3_reporting(
        &self,
        storage: StorageConfig,
        access_key_id: String,
        secret_access_key: SecretText,
        progress: crate::SetupProgress,
    ) -> Result<StorageSetup, StorageSetupError> {
        self.storage.setup_s3(storage, access_key_id, secret_access_key, progress).await
    }
    /// Probe the S3 service at this location with this member's key (§20.7),
    /// writing only fresh objects under the store's `.coven-check` prefix and
    /// deleting them, also on failure, then removing what earlier recorded
    /// detection runs at that bucket and prefix left. Commits only its run's
    /// record, kept until its probes and uploads are confirmed gone.
    pub async fn detect_s3_settings(
        &self,
        storage: StorageConfig,
        access_key_id: String,
        secret_access_key: SecretText,
    ) -> Result<S3Detection, StorageSetupError> {
        self.storage.detect_s3(storage, access_key_id, secret_access_key).await
    }
    /// Present provider sign-in and keep tokens in coven's session custody.
    /// Call setup to attach the chosen account to storage and persist credentials.
    /// Dropping the future cancels sign-in without replacing the previous tokens.
    pub async fn authenticate(&self, access: OAuthAccess) -> Result<(), StorageSetupError> {
        self.storage.authenticate(access).await
    }
    /// Check provider operations and set up OAuth storage using coven's held sign-in.
    /// `on_progress` is called on this task with each step as it runs (E1).
    pub async fn setup_oauth_storage(
        &self,
        storage: StorageConfig,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError> {
        let (progress, watched) = tokio::sync::watch::channel(None);
        let setup = self.storage.setup_oauth(storage, progress);
        coven_foundation::progress::forward(watched, setup, on_progress).await
    }
    /// Set up native iCloud storage in the entitled container. Coven obtains the
    /// owner and creates a custom zone; reconnects retain the recorded location.
    /// Unsupported platforms return `StorageFailure::ProviderUnavailable`, and
    /// a Mac program without the iCloud entitlement gets
    /// `StorageFailure::InvalidConfiguration`.
    /// `on_progress` is called on this task with each step as it runs (E1).
    pub async fn setup_cloudkit_storage(
        &self,
        container: &str,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError> {
        let (progress, watched) = tokio::sync::watch::channel(None);
        let setup = self.storage.setup_cloudkit(container, progress);
        coven_foundation::progress::forward(watched, setup, on_progress).await
    }
    /// Have this computer keep the store: its storage is a folder in the
    /// store's own directory. The first setup makes the folder and the key
    /// pair that names the computer; a reconnect uses both, and a folder that
    /// is gone fails with `StorageFailure::ContainerNotFound`. A store that
    /// has storage elsewhere fails with
    /// `StorageSetupError::LocationChangeUnsupported`. Other devices reach the
    /// store while the app serves it (`start_serving`).
    /// `on_progress` is called on this task with each step as it runs (E1).
    pub async fn setup_own_computer_storage(
        &self,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError> {
        let (progress, watched) = tokio::sync::watch::channel(None);
        let setup = self.storage.setup_own_computer(progress);
        coven_foundation::progress::forward(watched, setup, on_progress).await
    }
    /// Keep the store at the storage service at `address`, by a permit that
    /// whoever runs the service signed: the permit makes the store's library
    /// there and sets how much storage it has (§20.11). A store that has
    /// storage fails with `StorageSetupError::LocationChangeUnsupported`.
    /// `on_progress` is called on this task with each step as it runs (E1).
    pub async fn setup_storage_service(
        &self,
        address: ServiceAddress,
        permit: String,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError> {
        let (progress, watched) = tokio::sync::watch::channel(None);
        let setup = self.storage.setup_service(address, permit, progress);
        coven_foundation::progress::forward(watched, setup, on_progress).await
    }
    /// Give the storage service that keeps the store a later permit, which sets
    /// how much storage the store has and until when. This device's uploads
    /// that found no room then try again at once. One that the service doesn't
    /// take fails with `StorageFailure::PermitRefused`.
    pub async fn present_storage_permit(&self, permit: &str) -> Result<(), SyncError> {
        self.storage.present_permit(permit).await?;
        self.files.ask_uploads_again()
    }
    /// How much storage the store has at the storage service that keeps it, and
    /// what is used of it. Storage of another kind fails with
    /// `StorageFailure::InvalidConfiguration`.
    pub async fn storage_amount(&self) -> Result<StorageAmount, SyncError> {
        self.storage.storage_amount().await
    }
    /// Cancel the storage setup running on this store (§11.6). Before its
    /// point of no return setup undoes what it wrote, fails with
    /// `StorageSetupError::Cancelled`, and `coven_operations` lists it
    /// cancelled. Past that point, from its `CreatingStore` or
    /// `RecordingAccess` step on or once a crash cut it there, it finishes,
    /// and the answer says so. Holds no lock: setup holds its call's.
    pub fn cancel_storage_setup(&self) -> crate::SetupCancellation {
        self.storage.cancel_setup()
    }
    /// Have the next setup stop or wait at one of its stops.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_setup_hook(&self, hook: crate::SetupHook) {
        self.storage.test_setup_hook(hook);
    }
    /// Open this member's sealed keys and connect without starting the loop.
    pub async fn unlock_store_key(&self) -> Result<ConnectedStorage, StoreKeyUnlockError> {
        self.storage.unlock().await
    }
    /// The first load of a store a join published once it found its
    /// admission, reporting loading's steps to `progress` (§13.2).
    #[doc(hidden)]
    pub async fn load_joined(
        &self,
        progress: tokio::sync::watch::Sender<Option<Progress<coven_database::LoadStep>>>,
    ) -> Result<(), SyncError> {
        self.storage.load_joined(progress).await
    }
    /// Whether custody holds opened store keys.
    pub fn store_key_state(&self) -> Result<StoreKeyState, KeyError> {
        self.storage.key_state()
    }
    /// The latest completed replacement stored in this installation, or None.
    /// It survives reopening; unsent edits of the old copy were discarded (§19.3).
    pub async fn device_reset(&self) -> CovenResult<Option<DeviceReset>> {
        self.database.device_reset().await.map_err(CovenError::from)
    }

    /// The same pre-built query, including a replacement completed before opening.
    pub fn subscribe_device_reset(&self) -> LiveQuery<Option<DeviceReset>, CovenError> {
        self.database.subscribe_device_reset()
    }

    /// Current local conditions, including while disconnected, each with
    /// the cause `coven_pending.cause` keeps beside it.
    pub async fn pending(&self) -> CovenResult<Vec<PendingRecord>> {
        self.database.pending().await.map_err(CovenError::from)
    }

    /// The members and their devices, as this device's applied slots have them (E9).
    pub async fn members(&self) -> CovenResult<Vec<MemberInfo>> {
        self.database.members().await.map_err(CovenError::from)
    }

    /// The same internal query, live (E4).
    pub fn subscribe_members(&self) -> LiveQuery<Vec<MemberInfo>, CovenError> {
        self.database.subscribe_members()
    }

    /// Changes a member's role, in a write of its own
    /// (`CovenWrite::set_member_role`).
    pub async fn set_member_role(
        &self,
        member: &MemberId,
        role: MemberRole,
    ) -> Result<Option<OperationId>, SyncError> {
        let member = *member;
        self.write(move |write| write.set_member_role(&member, role)).await
    }
    /// Removes a member, in a write of its own (`CovenWrite::remove_member`).
    pub async fn remove_member(&self, member: &MemberId) -> Result<Option<OperationId>, SyncError> {
        let member = *member;
        self.write(move |write| write.remove_member(&member)).await
    }
    /// Removes a device, in a write of its own (`CovenWrite::remove_device`).
    pub async fn remove_device(
        &self,
        device: DeviceId,
    ) -> Result<(Option<OperationId>, Option<ProviderSignOut>), SyncError> {
        self.write(move |write| write.remove_device(device)).await
    }
    /// The person did the provider step for a lost device of the account
    /// that holds the store (§14.2): signed it out, so nothing it sent can
    /// land any more. This device takes back every account that device's
    /// invite shares named which no member or open invite uses, with
    /// requests like any other revocation, which run after this call
    /// returns. Needs the connection (`NoStorage` without it), and is refused
    /// with `CutOffRefused` naming why: `NoAccountShared` on S3
    /// and on a store that a computer keeps, `NotStoreOwner`
    /// on a device that isn't of the member whose account holds the store (see
    /// `holds_store`), and `DeviceNotGone` for a device not gone for good,
    /// which a later pass may change. While a request to one of those accounts runs it fails with
    /// `DbError::ProviderRequestRunning` and changes nothing: call again
    /// once it ends (§20.9).
    pub async fn confirm_device_cut_off(&self, device: DeviceId) -> Result<(), SyncError> {
        self.storage.confirm_device_cut_off(device).await
    }
    /// Whether this device's member reaches storage through the account
    /// that holds the store (§20.9): only their devices share it and take
    /// sharing back, so only they can confirm a device cut off. False on S3,
    /// where no account holds the store. Reads the sequence forward first;
    /// needs the connection (`NoStorage` without it).
    pub async fn holds_store(&self) -> Result<bool, SyncError> {
        self.storage.holds_store().await
    }
    /// Waits for an operation the app's writes journaled to end and returns
    /// its outcome, as `coven_operations` lists it, read as `O`, the outcome
    /// type of its kind (§11.4, E6); the outcome stays listed until a write
    /// acknowledges it. It waits for storage too: a pass runs the operation
    /// once storage is connected. An operation not listed fails with
    /// `OperationUnknown`, and one whose outcome `O` doesn't hold fails to read.
    pub async fn operation_outcome<O: types::FromSql + Clone + PartialEq + Send + 'static>(
        &self,
        operation: OperationId,
    ) -> Result<O, SyncError> {
        let outcome = coven_database::CovenRead::new(
            "SELECT outcome FROM coven_operations WHERE operation=?1",
            move || coven_database::bound(&[&operation.0]),
            |row| row.get::<_, Option<O>>(0),
        )
        .then(|mut outcomes| Ok(outcomes.pop()));
        let mut listed: LiveQuery<_, SyncError> = self.database.subscribe(outcome);
        loop {
            let answer = match coven_database::next_result(listed).await {
                coven_database::LiveResult::Next(next, answer) => {
                    listed = next;
                    answer
                }
                coven_database::LiveResult::Failed(error) => return Err(error),
                coven_database::LiveResult::Ended => break,
            };
            match answer? {
                None => return Err(DbError::OperationUnknown(operation).into()),
                Some(Some(outcome)) => return Ok(outcome),
                Some(None) => {}
            }
        }
        Err(DbError::StoreClosed.into())
    }
    /// The bucket, store prefix and filled member policy for making a key in
    /// the provider's console (§20.10).
    pub async fn guided_access_key(&self) -> Result<GuidedAccessKey, SyncError> {
        self.storage.guided_access_key().await
    }
    /// Reload this device from snapshots, retaining and replaying its waiting writes (§19.2).
    /// An audience that waits to be raised to this app's schema keeps its rows, and with no
    /// other audience to reload the call ends with `NotFound`.
    pub async fn reload_from_snapshot(&self) -> Result<(), OperationError> {
        // An operation's state runs to tens of KiB; boxed, the future the
        // app holds stays small (application_api_tests bounds it). The other
        // operations below are boxed for the same reason.
        Box::pin(self.storage.reload_from_snapshot()).await
    }
    /// Reset the store audience from this device as an admin, then reload locally (§19.4).
    pub async fn reset_store(&self) -> Result<(), SyncError> {
        self.storage.reset(Audience::Store).await
    }
    /// Make an operation's retry or undo due now, from its recorded
    /// progress, in a write of its own (`CovenWrite::retry_pending_operation`).
    pub async fn retry_pending_operation(
        &self,
        operation: OperationId,
    ) -> Result<(), OperationError> {
        self.write(move |write| write.retry_pending_operation(operation)).await
    }
    /// Makes an invite for a new person, in a write of its own
    /// (`CovenWrite::create_invite`).
    pub async fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError> {
        self.write(move |write| write.create_invite(role, access, lifetime, inviter)).await
    }
    /// Makes an invite that adds a device to a member who lost every device,
    /// in a write of its own (`CovenWrite::add_device_for`).
    pub async fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError> {
        self.write(move |write| write.add_device_for(member, access, lifetime, inviter)).await
    }
    /// Follow `coven_invites` with a live query, as an app does (E10).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_invites(&self) -> coven_database::test_utils::Followed<Vec<Invite>, DbError> {
        Invite::follow(&self.database)
    }
    /// Approves a request, in a write of its own
    /// (`CovenWrite::approve_join_request`).
    pub async fn approve_join_request(
        &self,
        request: &JoinRequest,
    ) -> Result<OperationId, SyncError> {
        let request = request.clone();
        self.write(move |write| write.approve_join_request(&request)).await
    }
    /// Declines a request, in a write of its own
    /// (`CovenWrite::decline_join_request`).
    pub async fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        let request = request.clone();
        self.write(move |write| write.decline_join_request(&request)).await
    }
    /// Cancels an invite, in a write of its own (`CovenWrite::cancel_invite`).
    pub async fn cancel_invite(&self, invite: &InviteId) -> Result<(), SyncError> {
        let invite = *invite;
        self.write(move |write| write.cancel_invite(&invite)).await
    }
    /// Circle calls borrowing this store's operation owner.
    pub fn circles(&self) -> Circles<'_> {
        Circles::new(self)
    }

    /// A read of one consistent snapshot, run when awaited. Attach `process`
    /// to work on the result after the connection is released. It fails
    /// with the closure's own error type, a database failure as its
    /// `From<DbError>`.
    pub fn read<F, R, E>(&self, read: F) -> PendingRead<'_, F>
    where
        F: FnOnce(SqlReadContext<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: From<DbError> + task::CarriesBug + Send + 'static,
    {
        self.database.read(read)
    }

    /// A live query of `reads`: a read the app's build compiled, two that
    /// read one snapshot (`Both`), or a read of coven's tables that coven
    /// gives (`CovenRead`). Coven records the tables, columns and keys the
    /// reads read, and runs them again only for writes that touch them. Its
    /// results fail with `E`, which the caller names.
    pub fn subscribe<S, E>(&self, reads: S) -> LiveQuery<S::Rows, E>
    where
        S: LiveReads,
        E: From<DbError> + task::CarriesBug + Send + 'static,
    {
        self.database.subscribe(reads)
    }

    /// A live query whose request, such as a page or a search term, can be
    /// replaced without starting a new subscription: `reads` gives the
    /// reads of each request, or the error that fails its run.
    pub fn subscribe_reconfigurable<Q, S, E>(
        &self,
        initial_request: Q,
        reads: impl Fn(&Q) -> Result<S, E> + Send + Sync + 'static,
    ) -> ReconfigurableLiveQuery<Q, S::Rows, E>
    where
        Q: Clone + PartialEq + Send + Sync + 'static,
        S: LiveReads,
        E: From<DbError> + task::CarriesBug + Send + 'static,
    {
        self.database.subscribe_reconfigurable(initial_request, reads)
    }

    /// In debug builds, how many of the store's live queries a write has
    /// marked to run again whose run has not yet returned its result. An
    /// app's test that waits until every write has reached its screens waits
    /// until it is zero (E4).
    #[cfg(debug_assertions)]
    pub fn undelivered_live_queries(&self) -> usize {
        self.database.undelivered_live_queries()
    }

    /// In debug builds, whether a sync pass is owed or running: a write the
    /// sync loop has not taken, a request for a pass it has not read, or a
    /// pass it may begin now. It is false while sync is stopped or paused and
    /// while a cooldown or a retry's backoff holds the pass, so it ends
    /// whatever the provider answers. An app's test that waits until it is
    /// false waits for a sync pass to end (E4).
    #[cfg(debug_assertions)]
    pub fn sync_pass_owed(&self) -> bool {
        self.state.pass_owed()
    }

    /// The SQLite settings the store's connections have in effect (§4).
    pub async fn sqlite_settings(&self) -> Result<SqliteSettingsInEffect, DbError> {
        self.database.sqlite_settings().await
    }

    /// Checkpoints the store's WAL between writes, returning what SQLite
    /// reports (§4). `Restart` and `Truncate` wait up to the busy timeout for
    /// reads still using the WAL, and report `busy` if they outlast it.
    /// `NotStarted` when another connection was checkpointing or committing.
    pub async fn checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, DbError> {
        self.database.checkpoint(mode).await
    }

    /// Gives back free pages of a store created with incremental auto-vacuum,
    /// between writes (§4). On any other store it does nothing.
    pub async fn incremental_vacuum(&self, pages: IncrementalVacuum) -> Result<(), DbError> {
        self.database.incremental_vacuum(pages).await
    }

    /// Gives back the memory every connection's page cache holds, as SQLite's
    /// `sqlite3_db_release_memory` does, for when the OS warns of low memory
    /// or the app goes to the background (§4). SQLite keeps every
    /// connection's unused pages in one pool for the process, so one release
    /// on an idle reader frees them all. Safe at any time, and never waits
    /// for a write. Later reads load the pages they need again.
    pub async fn release_memory(&self) -> Result<(), DbError> {
        self.database.release_memory().await
    }

    /// Change the rows of the app's host tables with `edit`, all at once
    /// (`CovenBuilder::host_tables`): `put` adds a row or replaces the one
    /// with its key, and `delete` removes a row by its key. A read takes
    /// every one of the call's changes or none, and each live query that read
    /// a row it changes runs again, as for a write. Nothing is written to the
    /// database, and the rows go when the handle closes or the process ends.
    /// A panic in `edit`, a put or delete of a table the app didn't declare
    /// included, changes no row and fails the call with `DbError::Bug`.
    pub async fn change_host_tables<R>(
        &self,
        edit: impl FnOnce(&mut HostTableRows<'_, '_>) -> R + Send + 'static,
    ) -> Result<R, DbError>
    where
        R: Send + 'static,
    {
        self.database.change_host_tables(edit).await
    }

    /// Every lost value and removed row, as `_coven_lost` holds them (§8.2, §8.4).
    pub async fn lost_values(&self) -> CovenResult<Vec<LostValue>> {
        self.database.lost_values().await.map_err(CovenError::from)
    }

    /// Dismisses lost values in a write of its own
    /// (`CovenWrite::dismiss_lost_values`).
    pub async fn dismiss_lost_values(&self, values: &[LostValue]) -> CovenResult<()> {
        let values = values.to_vec();
        self.write(move |write| Ok(write.dismiss_lost_values(&values)?)).await
    }

    /// The same, as a live query.
    pub fn subscribe_lost_values(&self) -> LiveQuery<Vec<LostValue>, CovenError> {
        self.database.subscribe_lost_values()
    }

    /// The file a row references, by the id the row holds: its size,
    /// namespace, audience and place, read in one committed state. An id this
    /// device has no record of returns `DbError::FileAbsent`; a malformed
    /// record returns `DbError::DamagedDatabase`.
    pub async fn file_ref(&self, file: FileId) -> Result<FileRef, DbError> {
        self.database.file_ref(file).await
    }

    /// Reads a whole file, in one place of `lease`. A stored file is checked
    /// against its content hash.
    pub async fn read_file(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<Vec<u8>, FileReadError> {
        let stream = self.open_file_stream(file, lease).await?;
        stream.read_at(0, stream.plaintext_size()).await
    }

    /// Opens a file for reading ranges (§17.7), as its record stands when it
    /// opens; keep the stream for as long as the file is read. The stream
    /// holds one place of `lease` until it drops. A file only on another
    /// device fails with `FileReadError::DeviceOnly`. Its shared store lock
    /// prevents deletion until it and its I/O finish.
    pub async fn open_file_stream(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<FileStream, FileReadError> {
        self.files.open_file_stream(file, lease).await
    }

    /// The path, size and modification time coven recorded for a file's
    /// user original on this device, or `None` when it has none.
    pub async fn user_file(&self, file: FileId) -> Result<Option<UserFile>, DbError> {
        self.database.user_file(file).await
    }

    /// Removes the store keys from key custody. A failed removal leaves the
    /// custody failure visible to the caller; member identity is retained.
    pub async fn forget_store_keys(&self) -> Result<(), KeyError> {
        self.storage.forget_store_keys().await
    }

    /// Keeps an app secret, such as an API token, in the same keychain and
    /// under the same access policy as coven's keys. Names are arbitrary strings.
    /// Coven records the name in a keychain list before writing the value to its
    /// own entry, retaining the platform's per-secret size limit. Deleting the
    /// store removes every listed secret even if its database is damaged.
    /// Failure may leave an extra name; retrying is safe.
    pub fn set_host_secret(&self, name: &str, value: &str) -> Result<(), KeyError> {
        lock_unpoisoned(&self.custody)
            .as_ref()
            .ok_or(KeyError::StoreClosed)?
            .set_host_secret(name, value)
    }
    /// The secret, or `None` if it was never set.
    pub fn host_secret(&self, name: &str) -> Result<Option<String>, KeyError> {
        lock_unpoisoned(&self.custody).as_ref().ok_or(KeyError::StoreClosed)?.host_secret(name)
    }
    /// Deletes the secret before its recorded name; succeeds if absent.
    /// Failure may leave an extra name; retrying is safe.
    pub fn delete_host_secret(&self, name: &str) -> Result<(), KeyError> {
        lock_unpoisoned(&self.custody)
            .as_ref()
            .ok_or(KeyError::StoreClosed)?
            .delete_host_secret(name)
    }

    /// Stops operation and file work, closes connections and releases the writer
    /// lock. Work that waits on the network or on a person ends where it
    /// waits, and its caller gets `StoreClosed`; what it recorded stays, as
    /// after a crash. Open file streams retain their shared deletion guards. Later
    /// database calls on any clone fail with `DbError::StoreClosed`; custody
    /// calls fail with `KeyError::StoreClosed`. Closing reports every failure:
    /// one alone as itself, several chained as `SyncError::Cleanup`.
    pub async fn close(&self) -> Result<(), SyncError> {
        self.database.begin_close();
        let handle = self.clone();
        let bugs = self.database.bugs().clone();
        let closing = async move {
            // No network report reaches the store's waits once it closes.
            handle.network.close().await;
            // Invites stop ending before the database closes.
            handle.expiry.close().await;
            let storage = handle.storage.close().await;
            handle.files.close().await;
            let custody = handle.custody.clone();
            let bugs = handle.database.bugs().clone();
            let custody = crate::task::blocking_completing("close custody", bugs, move || {
                if let Some(custody) = lock_unpoisoned(&custody).take() {
                    custody.close();
                }
                Ok::<_, std::convert::Infallible>(())
            })
            .await
            .map(|closed| closed.unwrap_or_else(|never| match never {}));
            let database = handle.database.close().await;
            // Closing the connection can fail while releasing its provider.
            // Finish closing every owner and erase custody before reporting.
            let storage = match storage {
                Err(SyncError::Database(DbError::StoreClosed)) => Ok(()),
                result => result,
            };
            [storage, custody.map_err(SyncError::from), database.map_err(SyncError::from)]
                .into_iter()
                .filter_map(Result::err)
                .reduce(SyncError::cleanup)
                .map_or(Ok(()), Err)
        };
        crate::task::spawn_completing("close the store", bugs, closing).await?
    }
    /// Check that each fill's SQL gives the rows that its triggers left in
    /// its tables (§9.4), for an app's tests to call after their own writes
    /// (test-utils). It fails with `FillCheckError::Differs` for a fill that
    /// gives others, and keeps nothing of what it runs.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn check_fills(&self) -> Result<(), coven_database::FillCheckError> {
        self.database.check_fills().await
    }
    /// The last slot this installation applied.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn applied_slot(&self) -> u64 {
        self.database.applied_slot().await.unwrap()
    }
    /// Membership, keys and audience state as this installation applied them.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn store_state(&self) -> coven_database::StoreState {
        self.database.store_state().await.unwrap()
    }
    /// Wait until downloads have found the store's download limit full
    /// `count` more times than before this call.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_downloads_waiting(&self, count: usize) -> impl std::future::Future<Output = ()> {
        self.storage.downloads_waiting_from_now(count)
    }
    /// Follow the subject's persisted retry wait as failures arm it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_follow_retry_wait(
        &self,
        subject: coven_database::RetrySubject,
    ) -> coven_database::test_utils::Followed<Option<coven_database::RetryWait>, DbError> {
        coven_database::test_utils::Followed::new(self.database.subscribe_retry_wait(subject))
    }
    /// The store's database, for tests that read what the owners keep.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_database(&self) -> &coven_database::StoreDatabase {
        &self.database
    }
    /// Follow membership and audience state as passes apply it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_store_state(
        &self,
    ) -> coven_database::test_utils::Followed<coven_database::StoreState, DbError> {
        coven_database::test_utils::Followed::new(self.database.subscribe_store_state())
    }
    /// The store's restore codes, for a test that closes them directly.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_codes(&self) -> &coven_sync::RestoreCodes {
        &self.codes
    }
    /// The handle's storage connections, for a test that calls them directly.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_storage(&self) -> Arc<crate::StorageConnections> {
        self.storage.clone()
    }
    /// The storage folder of a store that this computer keeps, for a test
    /// that fails its steps.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_kept_storage(&self) -> coven_foundation::files::KeptStorage {
        self.database.kept_storage().expect("the store is open")
    }
    /// Run `gate` where the next deletion is about to write its record.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_gate_deletion_record(&self, gate: impl FnOnce() + Send + 'static) {
        *lock_unpoisoned(&self.deletion_gate) = Some(Box::new(gate));
    }
    /// Wait until the network follow, the invite expiry and the storage loop
    /// have each parked again.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_parked(&self) {
        self.network.parked_from_now().await;
        self.expiry.parked_from_now().await;
        self.storage.parked().await;
    }
    /// The connection's persisted retry wait, if one is armed.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_connection_retry_wait(&self) -> Option<coven_database::RetryWait> {
        self.database.retry_wait(coven_database::RetrySubject::Sync).await.unwrap()
    }

    /// Panic in the next write the store's writer judges, as a bug in it
    /// would.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_panic_in_next_write(&self, message: &'static str) {
        self.database.test_panic_in_next_write(message).await.unwrap();
    }

    /// Set the most parameters one statement of the store's writer and
    /// readers can bind, in application tests of a statement that binds a
    /// list one parameter at a time: a test lowers it, so a short list passes
    /// it. Install it between calls, before the measured one.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_limit_bound_parameters(&self, parameters: i32) -> Result<(), DbError> {
        self.database.test_limit_bound_parameters(parameters).await
    }

    /// Stop each read of the store that runs past `most` SQLite steps, rounded
    /// up to a multiple of 1,000, in application tests: the read fails as
    /// interrupted. None removes the limit. Set it between calls.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_limit_read_steps(&self, most: Option<usize>) -> Result<(), DbError> {
        self.database.test_limit_read_steps(most).await
    }

    /// Replace the planner's statistics with those of the store's rows now, in
    /// application tests: SQLite then plans each read from the rows alone, not
    /// from when coven last gathered statistics.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_replace_statistics(&self) -> Result<(), DbError> {
        self.database.test_replace_statistics().await
    }

    /// Count the work the store's connections run into `counter`, in
    /// application tests: its reads' SQLite steps, the app's and coven's
    /// narrowing apart. Install it between calls, before the measured one.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_track_work(&self, counter: crate::WorkCounter) -> Result<(), DbError> {
        self.database.test_track_work(counter).await
    }

    /// Record the statements the store's reads run from here on into `log`,
    /// in application tests and measurements: each `query` and `query_row`
    /// of a read or a live query's run, as SQLite's text with the bound
    /// values written in, in order. Writes are not recorded.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_record_statements(&self, log: crate::StatementLog) -> Result<(), DbError> {
        self.database.record_statements(log).await
    }

    /// The plaintext bytes each section of a store snapshot would hold now,
    /// for a test measuring what a snapshot keeps (D7). Every section's place
    /// is in `coven_format::snapshot::section`.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_snapshot_section_bytes(
        &self,
    ) -> Result<
        [u64; coven_format::snapshot::SECTIONS],
        coven_database::SnapshotWriteError<std::convert::Infallible>,
    > {
        let id = coven_format::admin::SnapshotFileId {
            audience: coven_merge::Audience::Store,
            device: self.device_id(),
            number: 1,
        };
        self.database.test_snapshot_section_bytes(id).await
    }

    /// Make writes of the record a copy keeps when it stops on another
    /// installation's use of its device id fail, as a full disk would, or
    /// let them succeed again.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_fail_device_id_in_use(&self, fail: bool) -> Result<(), DbError> {
        self.database.test_fail_device_id_in_use(fail).await
    }

    /// Follow how many reads and pins of files wait for the connection that
    /// is coming, in application tests: a test that checks one waits goes on
    /// once one does.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_reads_awaiting_connection(&self) -> tokio::sync::watch::Receiver<usize> {
        self.files.reads_awaiting_connection()
    }

    /// Read committed plaintext records still awaiting upload in application tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_queued_writes(
        &self,
    ) -> Result<Vec<coven_format::write::WriteRecord>, DbError> {
        self.database.test_queued_writes().await
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl CovenHandle {
    /// Where the waiting upload of `file` sends its bytes, for tests that
    /// fault that path.
    pub async fn test_upload_location(&self, file: FileId) -> coven_database::FileLocation {
        self.database
            .upload_queue()
            .await
            .unwrap()
            .uploads
            .into_iter()
            .find(|upload| upload.files.contains(&file))
            .expect("an upload stores the file")
            .location
    }
}

#[cfg(test)]
#[path = "handle_tests.rs"]
mod tests;
