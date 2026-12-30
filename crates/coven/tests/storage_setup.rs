//! A storage setup cut by the app being killed or by closing the store, then
//! the store opened again (§11.6, Appendix F.4).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_base::SetupHook;
use coven_base::SetupStop;
use coven_builder::test_support::Network;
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

    /// The setups `coven_operations` lists, with their outcomes.
    async fn setups(&self) -> Vec<(OperationId, Option<StorageSetupOutcome>)> {
        self.handle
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

    /// The one setup listed, once it has ended.
    async fn ended(&self) -> StorageSetupOutcome {
        let setups = self.setups().await;
        assert_eq!(setups.len(), 1, "one setup is listed: {setups:?}");
        let ending = self.handle.operation_outcome(setups[0].0);
        tokio::time::timeout(coven_foundation::clock::HANG_GUARD, ending)
            .await
            .expect("the setup ends")
            .unwrap()
    }

    /// Whether the setup's own credentials are still kept beside the
    /// committed ones.
    fn candidate_kept(&self) -> bool {
        self.app.store_keychain(self.directory.id()).setup_credentials().unwrap().is_some()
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
/// fails with `Removed` and is undone, and the store opens as before.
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
