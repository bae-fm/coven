//! A setup run's state, its journal and the credentials it keeps, on a
//! database and a keychain alone (§11.6).

use super::*;
use crate::test_support::{StoreFixture, TestStore};
use coven_crypto::custody::Keychain;
use coven_database::{DeviceStop, Removal, StorageSetupOutcome};

/// A store's setup runs, with what they keep.
struct Fixture {
    store: TestStore,
    keychain: Arc<StoreKeychain>,
    runs: Arc<SetupRuns>,
}

impl Fixture {
    /// With no setup run.
    async fn new() -> Self {
        let store = TestStore::new().await;
        let keychain =
            Arc::new(StoreKeychain::new(Keychain::in_memory("setup-runs").unwrap(), store.id));
        let runs = Arc::new(SetupRuns::new(store.database.clone(), keychain.clone(), false));
        Self { store, keychain, runs }
    }

    /// Start a setup that creates the store, journaled.
    async fn journaled(&self) -> SetupJournal {
        let call = self.runs.start_setup().unwrap();
        self.runs.begin_setup(call, true, &StorageCredentials::CloudKit).await.unwrap()
    }

    fn keeps_credentials(&self) -> bool {
        self.keychain.setup_credentials().unwrap().is_some()
    }

    async fn running(&self) -> bool {
        SetupJournal::running(&self.store.database).await.unwrap().is_some()
    }

    /// The outcome of the one setup the journal lists.
    async fn ended(&self) -> StorageSetupOutcome {
        assert!(!self.running().await, "the setup's row has ended");
        self.store
            .database
            .read(|sql| {
                Ok::<_, DbError>(sql.query_row(
                    "SELECT outcome FROM coven_operations",
                    [],
                    |row| row.get::<_, StorageSetupOutcome>(0),
                )?)
            })
            .await
            .unwrap()
    }

    /// Whether another setup may start.
    fn idle(&self) -> bool {
        self.runs.start_setup().is_ok()
    }
}

fn location() -> StorageConfig {
    StorageConfig::CloudKit {
        container: "iCloud.test".into(),
        owner: "owner".into(),
        zone: "zone".into(),
    }
}

#[tokio::test]
async fn a_cancel_before_the_run_journals_itself_is_kept_and_the_run_is_undone_at_journaling() {
    let f = Fixture::new().await;
    let call = f.runs.start_setup().unwrap();
    assert_eq!(f.runs.cancel_setup(), SetupCancellation::Undoing);
    let begun = f.runs.begin_setup(call, true, &StorageCredentials::CloudKit).await;
    assert!(matches!(begun, Err(StorageSetupError::Cancelled)), "{:?}", begun.map(drop));
    assert_eq!(f.ended().await, StorageSetupOutcome::Cancelled);
    assert!(!f.keeps_credentials());
    assert!(f.idle());
}

#[tokio::test]
async fn a_second_start_is_refused_while_a_run_runs_or_finishes() {
    let f = Fixture::new().await;
    let refused =
        |runs: &Arc<SetupRuns>| matches!(runs.start_setup(), Err(StorageSetupError::SetupRunning));
    let call = f.runs.start_setup().unwrap();
    assert!(refused(&f.runs), "a call runs");
    drop(call);
    let mut journal = f.journaled().await;
    assert!(refused(&f.runs), "a setup checks the provider");
    f.runs.pass_point(&mut journal, location()).await.unwrap();
    assert!(refused(&f.runs), "a setup finishes");
    let opened = Arc::new(SetupRuns::new(f.store.database.clone(), f.keychain.clone(), true));
    assert!(opened.setup_finishing());
    assert!(refused(&opened), "a setup a crash cut finishes");
}

#[tokio::test]
async fn a_cancel_past_the_point_of_no_return_answers_finishing_and_with_no_run_no_setup() {
    let f = Fixture::new().await;
    assert_eq!(f.runs.cancel_setup(), SetupCancellation::NoSetup);
    let mut journal = f.journaled().await;
    f.runs.pass_point(&mut journal, location()).await.unwrap();
    assert_eq!(f.runs.cancel_setup(), SetupCancellation::Finishing);
    f.runs.check_cancel().unwrap();
}

#[tokio::test]
async fn an_undo_deletes_the_kept_credentials_and_ends_the_entry_cancelled_or_undone() {
    let f = Fixture::new().await;
    let journal = f.journaled().await;
    assert!(f.keeps_credentials());
    let error = f.runs.undo_setup(&journal, StorageSetupError::Cancelled).await;
    assert!(matches!(error, StorageSetupError::Cancelled), "{error:?}");
    assert!(!f.keeps_credentials());
    assert_eq!(f.ended().await, StorageSetupOutcome::Cancelled);
    assert!(f.idle());

    let f = Fixture::new().await;
    let journal = f.journaled().await;
    let failed = StorageSetupError::LocationChangeUnsupported;
    let message = failed.to_string();
    let error = f.runs.undo_setup(&journal, failed).await;
    assert!(matches!(error, StorageSetupError::LocationChangeUnsupported), "{error:?}");
    assert!(!f.keeps_credentials());
    assert_eq!(f.ended().await, StorageSetupOutcome::Undone(UndoCause::Failed { error: message }));
    assert!(f.idle());
}

#[tokio::test]
async fn a_refusal_ends_the_entry_rejected() {
    let f = Fixture::new().await;
    let mut journal = f.journaled().await;
    f.runs.pass_point(&mut journal, location()).await.unwrap();
    let error = f.runs.refuse_setup(&journal, SyncError::StoreOwner).await;
    assert!(matches!(error, Ok(SyncError::StoreOwner)), "{error:?}");
    assert!(!f.keeps_credentials());
    assert_eq!(f.ended().await, StorageSetupOutcome::Rejected(OperationRejection::StoreOwner));
    assert!(f.idle());
}

#[tokio::test]
async fn settle_opened_undoes_a_run_cut_before_its_point_and_keeps_one_cut_past_it() {
    let f = Fixture::new().await;
    f.journaled().await;
    assert!(!settle_opened(&f.store.database, &f.keychain).await.unwrap());
    assert!(!f.keeps_credentials());
    assert_eq!(f.ended().await, StorageSetupOutcome::Undone(UndoCause::Interrupted));

    let f = Fixture::new().await;
    let mut journal = f.journaled().await;
    f.runs.pass_point(&mut journal, location()).await.unwrap();
    assert!(settle_opened(&f.store.database, &f.keychain).await.unwrap());
    assert!(f.keeps_credentials());
    assert!(f.running().await);
}

/// Ana's phone applied the removal of this device and crashed before a
/// reconnect's setup had ended. Opening the store ends the setup as stopped,
/// on either side of its point of no return.
async fn settle_opened_ends_a_reconnect_on_a_stopped_device_as_stopped(past_point: bool) {
    let f = StoreFixture::synced_on_s3().await;
    let retired = f.connections.retire().await;
    assert!(matches!(retired, Err(SyncError::Removed(Removal::Device))), "{retired:?}");
    let keychain = Arc::new(f.store_keychain());
    let mut journal = SetupJournal::start(&f.database, false).await.unwrap();
    keychain.set_setup_credentials(&StorageCredentials::CloudKit.encode().unwrap()).unwrap();
    if past_point {
        journal.claim(&f.database, location()).await.unwrap();
    }

    assert!(!settle_opened(&f.database, &keychain).await.unwrap());
    assert!(keychain.setup_credentials().unwrap().is_none());
    let id = journal.id();
    let outcome = f
        .database
        .read(move |sql| {
            Ok::<_, DbError>(sql.query_row(
                "SELECT outcome FROM coven_operations WHERE operation=?1",
                [id.0],
                |row| row.get::<_, Option<StorageSetupOutcome>>(0),
            )?)
        })
        .await
        .unwrap();
    let stopped = StorageSetupOutcome::Stopped(DeviceStop::Removed(Removal::Device));
    assert_eq!(outcome, Some(stopped));
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    settle_opened_ends_a_reconnect_on_a_stopped_device_as_stopped;
    settle_opened_ends_a_stopped_reconnect_cut_before_its_point(false);
    settle_opened_ends_a_stopped_reconnect_cut_past_its_point(true);
}
