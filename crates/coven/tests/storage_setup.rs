//! A storage setup cut by the app being killed or by closing the store, then
//! the store opened again (§11.6, Appendix F.4), and a setup on a device that
//! has stopped for good (§20.8).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_base::SetupHook;
use coven_base::SetupStop;
use coven_builder::test_support::{landed, Device, Network};
use coven_foundation::clock::within;
use coven_merge::slot;
use coven_storage::{test_utils::MemoryStorage, ObjectPath, ObjectPrefix, Storage};
use std::num::NonZeroU64;
use std::sync::Arc;

fn builder(app: &Coven, storage: &Arc<MemoryStorage>) -> CovenBuilder {
    app.builder()
        .storage_connector(storage.clone())
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,body TEXT NOT NULL)",
        )])
}

/// Ana's phone, setting up the Household store on S3.
struct Phone {
    app: Coven,
    storage: Arc<MemoryStorage>,
    directory: StoreDir,
    handle: CovenHandle,
    _root: tempfile::TempDir,
}

impl Phone {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        // The store runs on the system clock, so storage stamps what it takes
        // with that clock too: a slot then stays until its grace passes.
        let clock = Arc::new(SystemClock);
        let storage = Arc::new(MemoryStorage::builder().clock(clock).build().unwrap());
        let created = builder(&app, &storage)
            .id_source(Arc::new(UuidIds))
            .create_store(
                "Household",
                "Ana's phone",
                "Ana",
                |_| "Private".into(),
                &[],
                |_, _| Ok(()),
            )
            .await
            .unwrap();
        let directory = app.store_dir(&created.store_id());
        created.close().await.unwrap();
        let handle = builder(&app, &storage).open(directory.id(), |_| ()).await.unwrap();
        Self { app, storage, directory, handle, _root: root }
    }

    /// Close the store and open it again, as after the app was killed: what
    /// this session held in memory is gone.
    async fn reopen(&mut self) {
        self.handle.close().await.unwrap();
        self.handle =
            builder(&self.app, &self.storage).open(self.directory.id(), |_| ()).await.unwrap();
    }

    fn setup(&self) -> impl std::future::Future<Output = Result<StorageSetup, StorageSetupError>> {
        let (handle, config) = (self.handle.clone(), self.storage.config());
        async move {
            handle
                .setup_s3_storage(
                    config,
                    "member-key".into(),
                    SecretText::new("secret".into()),
                    |_| {},
                )
                .await
        }
    }

    async fn setups(&self) -> Vec<(OperationId, Option<StorageSetupOutcome>)> {
        setups(&self.handle).await
    }

    async fn ended(&self) -> StorageSetupOutcome {
        ended(&self.handle).await
    }

    fn candidate_kept(&self) -> bool {
        candidate_kept(&self.app, self.directory.id())
    }

    /// Whether slot 1, which creates the store, is in storage.
    async fn created(&self) -> bool {
        let slot = ObjectPath::slot(self.directory.id(), NonZeroU64::new(1).unwrap());
        self.storage.status(&slot).await.unwrap().is_some()
    }

    /// Stop the next setup at `at`, as the app being killed there would.
    fn crash_at(&self, at: SetupStop) {
        self.handle.test_setup_hook(SetupHook::Crash(at));
    }
}

/// The setups `handle`'s `coven_operations` lists, with their outcomes.
async fn setups(handle: &CovenHandle) -> Vec<(OperationId, Option<StorageSetupOutcome>)> {
    handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query(
                "SELECT operation,outcome FROM coven_operations \
                 WHERE kind='StorageSetup' ORDER BY operation",
                [],
                |row| Ok((OperationId(row.get(0)?), row.get(1)?)),
            )?)
        })
        .await
        .unwrap()
}

/// The one setup `handle` lists, once it has ended.
async fn ended(handle: &CovenHandle) -> StorageSetupOutcome {
    let setups = setups(handle).await;
    assert_eq!(setups.len(), 1, "one setup is listed: {setups:?}");
    let ending = handle.operation_outcome(setups[0].0);
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, ending)
        .await
        .expect("the setup ends")
        .unwrap()
}

/// Whether a setup's own credentials are still kept beside the committed
/// ones.
fn candidate_kept(app: &Coven, store: StoreId) -> bool {
    app.store_keychain(store).setup_credentials().unwrap().is_some()
}

/// Ana's phone is killed while setup checks Household's provider, before
/// anything is claimed: right after the journal, after detection or
/// after the provider check. Reopening undoes the setup and says so: no
/// location, none of setup's credentials, nothing in storage, and
/// `coven_operations` lists it undone. The store's key stays, as creation made
/// it, and setting up again then works.
async fn a_setup_cut_before_its_point_of_no_return_is_undone(at: SetupStop) {
    let mut phone = Phone::new().await;
    phone.crash_at(at);
    phone.setup().await.unwrap_err();
    phone.reopen().await;

    assert_eq!(phone.ended().await, StorageSetupOutcome::Undone(UndoCause::Interrupted), "{at:?}");
    assert!(!phone.candidate_kept(), "{at:?}");
    assert_eq!(phone.handle.storage_config().await.unwrap(), None, "{at:?}");
    assert!(!phone.created().await, "{at:?}");
    assert_eq!(phone.handle.store_key_state().unwrap(), StoreKeyState::Available, "{at:?}");

    phone.setup().await.unwrap();
    assert!(phone.created().await, "{at:?}");
    phone.handle.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_cut_before_its_point_of_no_return_is_undone;
    a_setup_cut_after_its_journal_is_undone_as_the_store_opens(SetupStop::Journaled);
    a_setup_cut_after_detection_is_undone_as_the_store_opens(SetupStop::Detected);
    a_setup_cut_after_the_provider_check_is_undone_as_the_store_opens(SetupStop::Checked);
}

/// Ana's phone is killed once setup has passed its point of no return:
/// before it claims anything, after slot 1 landed, after it committed the
/// connection, or after it ended its journal row. Reopening shows the setup
/// running, unless it had ended; starting sync finishes it, and Household
/// is set up as if nothing had happened.
async fn a_setup_cut_past_its_point_of_no_return_finishes(at: SetupStop) {
    let mut phone = Phone::new().await;
    phone.crash_at(at);
    phone.setup().await.unwrap_err();
    phone.reopen().await;

    let setups = phone.setups().await;
    assert_eq!(setups.len(), 1, "{at:?}");
    if at != SetupStop::Finished {
        assert_eq!(setups[0].1, None, "{at:?}: still running");
    }
    phone.handle.start_sync().await.unwrap();
    assert_eq!(phone.ended().await, StorageSetupOutcome::Landed(slot(1)), "{at:?}");
    assert!(phone.created().await, "{at:?}");
    assert_eq!(phone.handle.storage_config().await.unwrap(), Some(phone.storage.config()));
    // Setup deletes its own credentials after its row ends, before the
    // connection attempt that finished it parks.
    phone.handle.test_parked().await;
    assert!(!phone.candidate_kept(), "{at:?}");
    phone.handle.restore_code().await.unwrap();
    phone.handle.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_cut_past_its_point_of_no_return_finishes;
    a_setup_cut_before_it_claims_anything_finishes_once_sync_starts(SetupStop::Claiming);
    a_setup_cut_after_slot_one_landed_finishes_once_sync_starts(SetupStop::Created);
    a_setup_cut_after_it_committed_the_connection_finishes_once_sync_starts(SetupStop::Committed);
    a_setup_cut_after_it_ended_its_row_finishes_once_sync_starts(SetupStop::Finished);
}

/// Ana's phone lost its credentials and reconnects Household, and the app is
/// killed past the point of no return. Starting sync finishes the reconnect
/// with the credentials setup was given.
#[tokio::test]
async fn a_reconnect_cut_past_its_point_of_no_return_finishes_once_sync_starts() {
    let mut phone = Phone::new().await;
    phone.setup().await.unwrap();
    phone.handle.close().await.unwrap();
    phone.app.lose_storage_credentials(phone.directory.id()).unwrap();
    phone.handle =
        builder(&phone.app, &phone.storage).open(phone.directory.id(), |_| ()).await.unwrap();
    let first = phone.setups().await[0].0;
    phone
        .handle
        .write(move |sql| Ok::<_, CovenError>(sql.acknowledge_operation(first)?))
        .await
        .unwrap();

    phone.crash_at(SetupStop::Claiming);
    phone.setup().await.unwrap_err();
    phone.reopen().await;
    phone.handle.start_sync().await.unwrap();

    assert_eq!(phone.ended().await, StorageSetupOutcome::Satisfied);
    assert!(phone
        .app
        .store_keychain(phone.directory.id())
        .storage_credentials()
        .unwrap()
        .is_some());
    // Setup deletes its own credentials after its row ends, before the
    // connection attempt that finished it parks.
    phone.handle.test_parked().await;
    assert!(!phone.candidate_kept());
    phone.handle.close().await.unwrap();
}

/// Ben's phone holds no store key when Ana removes him and writes a floor past
/// the removal, and it lost its credentials. Reconnecting unlocks before the
/// point of no return: the scan finds that his member was removed, the setup
/// fails with `Removed` and ends as stopped, and the store opens as before.
#[tokio::test]
async fn a_reconnect_by_a_removed_member_past_a_floor_reports_the_removal() {
    let network = Network::new(2).await;
    let ben = &network.devices[1];
    network.remove_past_a_floor(1).await;
    ben.handle.close().await.unwrap();
    ben.app.lose_storage_credentials(ben.store).unwrap();
    let handle = network.reopen(ben).open(ben.store, |_| ()).await.unwrap();
    let setup = handle
        .setup_s3_storage(
            ben.storage.config(),
            "member-1".into(),
            SecretText::new("secret".into()),
            |_| {},
        )
        .await;
    assert!(matches!(setup, Err(StorageSetupError::Removed)), "{setup:?}");
    let keychain = ben.app.store_keychain(ben.store);
    assert!(keychain.storage_credentials().unwrap().is_none());
    assert!(keychain.setup_credentials().unwrap().is_none());
    let stopped = StorageSetupOutcome::Stopped(DeviceStop::Removed(Removal::Member));
    assert_eq!(ended(&handle).await, stopped);
    handle.close().await.unwrap();
    let reopened = network.reopen(ben).open(ben.store, |_| ()).await.unwrap();
    assert_eq!(reopened.store_name().await.unwrap(), "Household");
    reopened.close().await.unwrap();
    network.devices[0].handle.close().await.unwrap();
}

/// Ana's app stops waiting for Household's setup and closes the store while a
/// request of the setup is never answered. The close returns without the
/// answer, ending the setup where it waits. Reopening finds what a killed app
/// would leave: a setup stopped before its point of no return is undone, and
/// starting sync finishes one stopped past it.
async fn a_close_ends_a_setup_whose_request_is_never_answered(past_point: bool) {
    let mut phone = Phone::new().await;
    let store = ObjectPrefix::all(phone.directory.id());
    let (asked, asking) = tokio::sync::oneshot::channel();
    let (_answer, answered) = tokio::sync::oneshot::channel();
    {
        let setup = phone.setup();
        tokio::pin!(setup);
        if past_point {
            let (entered, entering) = tokio::sync::oneshot::channel();
            let (resume, resumed) = tokio::sync::oneshot::channel();
            let at = SetupStop::Claiming;
            phone.handle.test_setup_hook(SetupHook::Pause { at, entered, resume: resumed });
            tokio::select! {
                result = &mut setup => panic!("setup ended before claiming: {result:?}"),
                entered = within(entering) => entered.expect("setup claims").unwrap(),
            }
            // The next object setup creates is one it claims the store with.
            phone.storage.hold_next_creation(store, asked, answered).await;
            resume.send(()).unwrap();
        } else {
            // The listing with which setup checks the provider holds nothing
            // else of the store.
            phone.storage.hold_next_listing(store, asked, answered).await;
        }
        tokio::select! {
            result = &mut setup => panic!("setup ended with its request held: {result:?}"),
            asked = within(asking) => asked.expect("setup sends the request").unwrap(),
        }
    }
    within(phone.reopen()).await.expect("the close returns without the answer");

    if past_point {
        let setups = phone.setups().await;
        assert_eq!(setups.len(), 1);
        assert_eq!(setups[0].1, None, "still running");
        phone.handle.start_sync().await.unwrap();
        assert_eq!(phone.ended().await, StorageSetupOutcome::Landed(slot(1)));
        assert_eq!(phone.handle.storage_config().await.unwrap(), Some(phone.storage.config()));
        // Setup deletes its own credentials after its row ends, before the
        // connection attempt that finished it parks.
        phone.handle.test_parked().await;
        phone.handle.restore_code().await.unwrap();
    } else {
        assert_eq!(phone.ended().await, StorageSetupOutcome::Undone(UndoCause::Interrupted));
        assert_eq!(phone.handle.storage_config().await.unwrap(), None);
    }
    assert_eq!(phone.created().await, past_point);
    assert!(!phone.candidate_kept());
    phone.handle.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_close_ends_a_setup_whose_request_is_never_answered;
    a_close_undoes_a_setup_before_its_point_of_no_return(false);
    a_close_leaves_a_setup_past_its_point_of_no_return_to_finish(true);
}

/// Ben's phone sets Household up again with the S3 key `key`.
fn reconnect(
    ben: &Device,
    key: &str,
) -> impl std::future::Future<Output = Result<StorageSetup, StorageSetupError>> {
    let (handle, config, key) = (ben.handle.clone(), ben.storage.config(), key.to_owned());
    async move { handle.setup_s3_storage(config, key, SecretText::new("secret".into()), |_| {}).await }
}

/// Open Ben's phone, which is closed, its sync not started.
async fn open_ben(network: &mut Network) {
    let ben = &network.devices[1];
    let handle = network.reopen(ben).open(ben.store, |_| ()).await.unwrap();
    network.devices[1].handle = handle;
}

/// Close Ben's phone and open it again.
async fn reopen_ben(network: &mut Network) {
    network.devices[1].handle.close().await.unwrap();
    open_ben(network).await;
}

/// Open Ben's phone again without its storage credentials.
async fn lose_bens_credentials(network: &mut Network) {
    let ben = &network.devices[1];
    ben.handle.close().await.unwrap();
    ben.app.lose_storage_credentials(ben.store).unwrap();
    open_ben(network).await;
}

/// Ana removes Ben, or his phone alone, as `removal` says.
async fn remove_ben(network: &Network, removal: Removal) {
    let ana = &network.devices[0].handle;
    let members = ana.members().await.unwrap();
    let ben = members.into_iter().find(|member| !member.is_self).expect("Ben is a member");
    let journaled = match removal {
        Removal::Member => ana.remove_member(&ben.id).await.unwrap(),
        Removal::Device => ana.remove_device(ben.devices[0].id).await.unwrap().0,
        Removal::NeverAdmitted => unreachable!("Ben joined"),
    };
    landed(ana, journaled).await;
}

/// Every setup Ben's phone lists ended as stopped by `stop`, and it keeps no
/// setup's credentials.
async fn assert_stopped(ben: &Device, stop: DeviceStop) {
    let setups = setups(&ben.handle).await;
    assert!(!setups.is_empty());
    for (_, outcome) in &setups {
        assert_eq!(*outcome, Some(StorageSetupOutcome::Stopped(stop)), "{setups:?}");
    }
    assert!(!candidate_kept(&ben.app, ben.store));
}

/// The setup fails with `Removed`, as does the next, and each ends as stopped
/// by `removal`.
async fn assert_removed(
    ben: &Device,
    setup: Result<StorageSetup, StorageSetupError>,
    removal: Removal,
) {
    assert!(matches!(setup, Err(StorageSetupError::Removed)), "{setup:?}");
    assert_stopped(ben, DeviceStop::Removed(removal)).await;
    let again = reconnect(ben, "member-1").await;
    assert!(matches!(again, Err(StorageSetupError::Removed)), "{again:?}");
    assert_stopped(ben, DeviceStop::Removed(removal)).await;
}

/// Ana removes Ben, or his phone alone, while it is off and without its
/// credentials. Ben enters his key again: the setup reads the removal before
/// its point of no return, ends as stopped and says so.
async fn a_reconnect_that_reads_the_removal_reports_it(removal: Removal) {
    let mut network = Network::new(2).await;
    lose_bens_credentials(&mut network).await;
    remove_ben(&network, removal).await;
    let ben = &network.devices[1];
    let setup = reconnect(ben, "member-1").await;
    assert_removed(ben, setup, removal).await;
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_reconnect_that_reads_the_removal_reports_it;
    a_reconnect_by_a_removed_member_reads_the_removal(Removal::Member);
    a_reconnect_by_a_removed_device_reads_the_removal(Removal::Device);
}

/// Ana replaces Ben's keys while his phone is off and without its
/// credentials. The setup reads the replacement and ends as stopped.
#[tokio::test]
async fn a_reconnect_that_reads_a_replacement_ends_as_stopped() {
    let mut network = Network::new(2).await;
    lose_bens_credentials(&mut network).await;
    let ana = &network.devices[0].handle;
    let members = ana.members().await.unwrap();
    let ben = members.into_iter().find(|member| !member.is_self).expect("Ben is a member");
    let prepared = coven_crypto::MemberKeys::generate().unwrap();
    let journaled = ana.replace_member_keys_for(&ben.id, prepared.public_keys()).await.unwrap();
    landed(ana, journaled).await;

    let ben = &network.devices[1];
    for _ in 0..2 {
        let setup = reconnect(ben, "member-1").await;
        assert!(matches!(setup, Err(StorageSetupError::Internal(_))), "{setup:?}");
        assert_stopped(ben, DeviceStop::MemberKeysReplaced).await;
    }
    network.close().await;
}

/// Ben's phone is killed once a reconnect has passed its point of no return,
/// and Ana then removes him. Starting sync reads the removal: the setup ends
/// in that session. A connection that setup had committed stays.
async fn a_setup_cut_past_its_point_ends_when_its_device_was_removed(at: SetupStop) {
    let mut network = Network::new(2).await;
    lose_bens_credentials(&mut network).await;
    let ben = &network.devices[1];
    ben.handle.test_setup_hook(SetupHook::Crash(at));
    reconnect(ben, "member-1").await.unwrap_err();
    remove_ben(&network, Removal::Member).await;
    reopen_ben(&mut network).await;

    let ben = &network.devices[1];
    ben.handle.start_sync().await.unwrap();
    let stopped = StorageSetupOutcome::Stopped(DeviceStop::Removed(Removal::Member));
    assert_eq!(ended(&ben.handle).await, stopped, "{at:?}");
    ben.handle.test_parked().await;
    let state = ben.handle.test_sync_status().latest().await.state;
    assert!(matches!(state, SyncState::Removed { removal: Removal::Member, .. }), "{state:?}");
    let committed = ben.app.store_keychain(ben.store).storage_credentials().unwrap();
    assert_eq!(committed.is_some(), at == SetupStop::Committed, "{at:?}");
    assert!(!candidate_kept(&ben.app, ben.store), "{at:?}");
    let again = reconnect(ben, "member-1").await;
    assert_removed(ben, again, Removal::Member).await;
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_cut_past_its_point_ends_when_its_device_was_removed;
    a_setup_cut_before_its_claim_ends_when_its_device_was_removed(SetupStop::Claiming);
    a_setup_cut_after_its_commit_ends_when_its_device_was_removed(SetupStop::Committed);
}

/// Ben's phone is killed once a reconnect has passed its point of no return.
/// Ana removes him and writes a floor past the removal while his phone holds
/// no store key. Unlocking finishes the setup, whose scan finds the removal.
#[tokio::test]
async fn a_setup_cut_past_its_point_ends_when_the_scan_finds_the_removal() {
    let mut network = Network::new(2).await;
    let ben = &network.devices[1];
    ben.handle.test_setup_hook(SetupHook::Crash(SetupStop::Claiming));
    reconnect(ben, "member-1").await.unwrap_err();
    reopen_ben(&mut network).await;
    network.remove_past_a_floor(1).await;

    let ben = &network.devices[1];
    let unlocked = ben.handle.unlock_store_key().await;
    assert!(matches!(unlocked, Err(StoreKeyUnlockError::Removed)), "{unlocked:?}");
    assert_stopped(ben, DeviceStop::Removed(Removal::Member)).await;
    assert!(ben.app.store_keychain(ben.store).storage_credentials().unwrap().is_some());
    let again = reconnect(ben, "member-1").await;
    assert_removed(ben, again, Removal::Member).await;
    network.close().await;
}

/// Ben's phone reconnects with another key, and Ana's removal of him lands
/// after setup has passed its point of no return: before the claim of `Set
/// access` reads forward, or, with `claim_held`, after it, taking the slot the
/// claim was about to fill. Either way the setup ends as stopped.
async fn a_removal_after_the_point_ends_the_reconnect_as_stopped(
    removal: Removal,
    claim_held: bool,
) {
    let mut network = Network::new(2).await;
    lose_bens_credentials(&mut network).await;
    let ben = &network.devices[1];
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let at = SetupStop::Claiming;
    ben.handle.test_setup_hook(SetupHook::Pause { at, entered, resume: resumed });
    let setup = reconnect(ben, "another-key");
    tokio::pin!(setup);
    tokio::select! {
        result = &mut setup => panic!("setup ended before claiming: {result:?}"),
        entered = within(entering) => entered.expect("setup claims").unwrap(),
    }
    if claim_held {
        let (asked, asking) = tokio::sync::oneshot::channel();
        let (answer, answered) = tokio::sync::oneshot::channel();
        // The next object the setup creates is the slot it claims.
        ben.storage.hold_next_creation(ObjectPrefix::all(ben.store), asked, answered).await;
        resume.send(()).unwrap();
        tokio::select! {
            result = &mut setup => panic!("setup ended with its claim held: {result:?}"),
            asked = within(asking) => asked.expect("setup claims a slot").unwrap(),
        }
        remove_ben(&network, removal).await;
        answer.send(()).unwrap();
    } else {
        remove_ben(&network, removal).await;
        resume.send(()).unwrap();
    }
    let setup = within(setup).await.expect("the setup ends");
    assert_removed(ben, setup, removal).await;
    network.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_removal_after_the_point_ends_the_reconnect_as_stopped;
    a_reconnect_that_reads_its_members_removal_past_its_point_reports_it(Removal::Member, false);
    a_reconnect_whose_claim_loses_its_slot_to_its_members_removal_ends_as_stopped(Removal::Member, true);
    a_reconnect_whose_claim_loses_its_slot_to_its_devices_removal_ends_as_stopped(Removal::Device, true);
}

/// Ben's phone lost its credentials, and the app is killed once a reconnect
/// has passed its point of no return, with no store key in custody, so sync
/// can't start. Unlocking connects with the setup's credentials, which
/// finishes the setup.
#[tokio::test]
async fn a_setup_cut_past_its_point_is_finished_by_an_unlock() {
    let mut network = Network::new(2).await;
    lose_bens_credentials(&mut network).await;
    let ben = &network.devices[1];
    ben.handle.test_setup_hook(SetupHook::Crash(SetupStop::Claiming));
    reconnect(ben, "member-1").await.unwrap_err();
    ben.handle.forget_store_keys().await.unwrap();
    reopen_ben(&mut network).await;

    let ben = &network.devices[1];
    let unlocked = ben.handle.unlock_store_key().await.unwrap();
    assert_eq!(unlocked.storage, ben.storage.config());
    assert_eq!(unlocked.key_state, StoreKeyState::Available);
    assert_eq!(ended(&ben.handle).await, StorageSetupOutcome::Satisfied);
    assert!(ben.app.store_keychain(ben.store).storage_credentials().unwrap().is_some());
    assert!(!candidate_kept(&ben.app, ben.store));
    network.close().await;
}

/// Ana removes Ben past a floor, and his phone is killed as the setup that
/// reads it ends: its row has ended, and it still keeps its credentials.
/// Opening the store deletes them, and the store deletes.
#[tokio::test]
async fn a_stopped_setup_cut_as_it_ends_leaves_the_store_deletable() {
    let mut network = Network::new(2).await;
    let ben = &network.devices[1];
    ben.handle.test_setup_hook(SetupHook::Crash(SetupStop::Claiming));
    reconnect(ben, "member-1").await.unwrap_err();
    reopen_ben(&mut network).await;
    network.remove_past_a_floor(1).await;
    let ben = &network.devices[1];
    ben.handle.test_setup_hook(SetupHook::Crash(SetupStop::Finished));
    ben.handle.unlock_store_key().await.unwrap_err();
    reopen_ben(&mut network).await;

    let ben = &network.devices[1];
    assert_stopped(ben, DeviceStop::Removed(Removal::Member)).await;
    ben.handle.delete_store(IfUnsent::Refuse, |_| ()).await.unwrap();
    assert!(ben.app.stores().await.unwrap().is_empty());
    network.devices.remove(1);
    network.close().await;
}
