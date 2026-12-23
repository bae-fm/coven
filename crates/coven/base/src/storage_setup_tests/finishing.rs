//! Storage setup past its point of no return: it finishes in the call or on
//! the connection after it, or its claim is refused and undoes it (§11.6,
//! §20.8).

use super::*;
use coven_sync::{PassFailure, SyncFailure};

/// Ana's phone syncs, and the keychain fails once as a reconnect commits its
/// credentials, past its point of no return: the next connection finishes the
/// reconnect, and the phone syncs on it.
#[tokio::test]
async fn a_reconnect_whose_custody_commit_fails_finishes_on_the_next_connection() {
    let f = StoreFixture::synced_on_s3().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    f.storage().hold_next_read(ObjectPath::floor(f.id()), entered, resumed).await;
    {
        let setup = f.setup();
        tokio::pin!(setup);
        tokio::select! {
            result = &mut setup => panic!("setup did not reach its claim: {result:?}"),
            _ = entering => {}
        }
        // Unlock persists its held ring; the following credential read fails.
        f.keychain().fail_operations_after(&[1]);
        resume.send(()).unwrap();
        assert!(matches!(setup.await, Err(StorageSetupError::SecureStorage(_))));
    }
    f.parked().await;
    assert!(!f.candidate_kept(), "the reconnect finished");
    f.assert_uploads().await;
    f.close().await;
}

/// Ana's first R2 setup claims its bucket, then loses the network as it reads
/// the floor: it is past its point of no return, so it keeps its location
/// claim and commits nothing yet. Once storage answers, the person's retry has the loop
/// setup started finish it, and a later setup reconnects.
#[tokio::test]
async fn a_setup_failing_past_its_location_claim_finishes_through_the_loop() {
    let storage = Arc::new(MemoryStorage::builder().location(r2()).build().unwrap());
    let f = StoreFixture::on(storage.clone()).await;
    storage
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    assert!(f.setup().await.is_err());
    // The loop's own first attempt has failed on the floor too, and backs off.
    f.parked().await;
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), None);
    storage.check_location_claim(f.id()).await.unwrap();
    storage.set_faults(Faults::none()).await;
    let answer = f.waits.retry_requested().await.unwrap().await;
    assert!(matches!(answer, RetryOutcome::Synced { .. }), "{answer:?}");
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert_eq!(coven_storage::recorded_config(&f.directory).unwrap(), Some(r2()));
    f.setup().await.unwrap();
    f.close().await;
}

/// Ana's first setup, past its point of no return, is refused permission to
/// read the floor, and so is the connection that would finish it: a failure
/// only a person clears holds it, and her retry hears that failure. She fixes
/// the permission at the provider and starts sync, which finishes the setup.
#[tokio::test]
async fn starting_sync_finishes_a_setup_a_refused_permission_held() {
    let f = StoreFixture::new().await;
    f.storage()
        .set_faults(Faults {
            read_failures: [(ObjectPath::floor(f.id()), StorageFailure::PermissionDenied)].into(),
            ..Faults::none()
        })
        .await;
    assert!(f.setup().await.is_err());
    f.parked().await;
    assert_eq!(f.database.read(RetryEffect::read).await.unwrap(), RetryEffect::Failed);
    f.storage().set_faults(Faults::none()).await;

    f.connections.start().await.unwrap();

    f.parked().await;
    let config = f.connections.storage_config().await.unwrap();
    assert_eq!(config, Some(f.storage().config()));
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    f.close().await;
}

/// Ana's phone syncs, and she enters another key. Storage refuses the entry
/// recording it, past the reconnect's point of no return. She fixes the
/// permission at the provider and starts sync, which finishes the reconnect:
/// the store syncs with the new key.
#[tokio::test]
async fn starting_sync_finishes_a_refused_reconnect_of_a_syncing_store() {
    let f = StoreFixture::synced_on_s3().await;
    f.parked().await;
    let next = f.stored_slots().await.into_iter().max().unwrap() + 1;
    f.storage()
        .set_faults(Faults {
            create_failures: [(f.slot_path(next), (StorageFailure::PermissionDenied, 403))].into(),
            ..Faults::none()
        })
        .await;
    let (failed, _) = reconnect_with(&f, "new-key").await;
    assert!(failed.is_err(), "{failed:?}");
    f.parked().await;
    f.storage().set_faults(Faults::none()).await;

    f.connections.start().await.unwrap();

    f.parked().await;
    assert!(!f.candidate_kept(), "the reconnect finished");
    assert_eq!(custody_key(&f), "new-key");
    assert_eq!(f.shown().await, Some(LastPass::Synced));
    f.close().await;
}

/// Ana taps Cancel once setup has passed its point of no return. The cancel
/// says setup is finishing, and it does.
#[tokio::test]
async fn cancelling_past_the_point_of_no_return_lets_setup_finish() {
    let f = StoreFixture::new().await;
    assert_eq!(f.connections.cancel_setup(), SetupCancellation::NoSetup);
    let (reached, resume) = pause_at(&f, SetupStop::Claiming);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();

    assert_eq!(f.connections.cancel_setup(), SetupCancellation::Finishing);
    resume.send(()).unwrap();

    setup.await.unwrap().unwrap();
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    f.close().await;
}

/// Ana's app stops waiting for setup once it has passed its point of no
/// return. Setup keeps going to its end.
#[tokio::test]
async fn a_dropped_setup_keeps_going() {
    let f = StoreFixture::new().await;
    let (reached, resume) = pause_at(&f, SetupStop::Claiming);
    let setup = tokio::spawn(setup_task(&f));
    reached.await.unwrap();
    setup.abort();
    assert!(setup.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();

    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    let config = f.connections.storage_config().await.unwrap();
    assert_eq!(config, Some(f.storage().config()));
    f.close().await;
}

/// Ana's first setup stores slot 1 but loses the reply. Setup keeps that
/// claim's path and bytes and settles it: Household is created once, with
/// Ana its one member, and no other store is said to hold slot 1 (E5).
#[tokio::test]
async fn a_setup_whose_slot_1_reply_is_lost_settles_that_claim() {
    let f = StoreFixture::new().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (go, held) = tokio::sync::oneshot::channel();
    let losing = async {
        // The first creation in the store's folder past the point of no
        // return is slot 1: its reply is lost once it is stored.
        f.storage().hold_next_creation(ObjectPrefix::all(f.id()), entered, held).await;
    };
    let result = {
        let setup = setup_acting_at(&f, SetupStop::Claiming, losing);
        tokio::pin!(setup);
        tokio::select! {
            result = &mut setup => panic!("slot 1 was never created: {result:?}"),
            entered = entering => entered.unwrap(),
        }
        f.storage().set_faults(Faults { lose_completion_reply: true, ..Faults::none() }).await;
        go.send(()).unwrap();
        setup.await
    };
    assert!(
        !matches!(&result, Err(StorageSetupError::Storage(error))
            if error.failure() == StorageFailure::StoreExists),
        "{result:?}"
    );
    if result.is_err() {
        f.connections.start().await.unwrap();
    }
    assert_eq!(f.ended_setup().await, StorageSetupOutcome::Landed(coven_merge::slot(1)));
    assert!(f.created().await);
    let members = f.database.members().await.unwrap();
    assert_eq!(members.len(), 1, "{members:?}");
    assert!(members[0].is_self);
    f.close().await;
}

/// Ana's first setup, past its point of no return, finds the bucket claimed
/// for another store as it claims it: the claim is refused with
/// `OwnLocationRequired`, and setup undoes what it made, keeping no location or
/// credentials, claiming no slot and listing itself undone; the store creation
/// made stays on the phone, unsynced (E5, §11.6, §20.3).
#[tokio::test]
async fn a_setup_whose_claim_is_refused_undoes_what_it_made() {
    let f = StoreFixture::new().await;
    let taking = async {
        f.storage().plant_location_marker(Some(b"another store's id".to_vec())).await;
    };
    let result = setup_acting_at(&f, SetupStop::Claiming, taking).await;
    assert!(own_location_required(result.as_ref().unwrap_err()), "{result:?}");
    assert_eq!(f.connections.key_state().unwrap(), StoreKeyState::Available);
    assert!(f.connections.storage_config().await.unwrap().is_none());
    assert!(f.store_keychain().storage_credentials().unwrap().is_none());
    assert!(!f.candidate_kept());
    assert!(matches!(f.ended_setup().await, StorageSetupOutcome::Undone(UndoCause::Failed { .. })));
    assert!(f.stored_slots().await.is_empty());
    f.close().await;
}

/// Ana's first R2 setup loses the network past its point of no return, and
/// another store has the bucket by the time the next connection resumes it:
/// the claim is refused and setup undone, the phone has no storage set up, and
/// once the bucket is free she sets it up again.
#[tokio::test]
async fn a_setup_refused_as_it_resumes_can_be_set_up_again() {
    let storage = Arc::new(MemoryStorage::builder().location(r2()).build().unwrap());
    let f = StoreFixture::on(storage.clone()).await;
    let read_failures = [(ObjectPath::floor(f.id()), StorageFailure::Network)].into();
    storage.set_faults(Faults { read_failures, ..Faults::none() }).await;
    assert!(f.setup().await.is_err());
    f.parked().await;
    storage.plant_location_marker(Some(b"another store's id".to_vec())).await;
    storage.set_faults(Faults::none()).await;

    let answer = f.waits.retry_requested().await.unwrap().await;

    let RetryOutcome::Failed(PassFailure::Failed { error: SyncFailure::Other(error) }) = &answer
    else {
        panic!("the retry heard no failure: {answer:?}");
    };
    assert!(matches!(error.downcast_ref(), Some(SyncError::NoStorage)), "{error:?}");
    assert!(matches!(f.ended_setup().await, StorageSetupOutcome::Undone(UndoCause::Failed { .. })));
    assert!(!f.candidate_kept());
    assert!(f.connections.storage_config().await.unwrap().is_none());
    storage.plant_location_marker(None).await;
    f.setup().await.unwrap();
    f.close().await;
}

/// A claim that lost slot 1 to another installation of the store, or found
/// the location another store's, is refused and setup undoes itself; a
/// failure that may pass (the network, a damaged object) is retried instead
/// (E5, §11.6).
#[test]
fn a_claim_another_installation_won_is_refused_and_a_passing_failure_is_retried() {
    for failure in [StorageFailure::StoreExists, StorageFailure::OwnLocationRequired] {
        assert!(refused(&SyncError::Storage(failure.into())), "{failure:?}");
    }
    for failure in [StorageFailure::Network, StorageFailure::Authentication] {
        assert!(!refused(&SyncError::Storage(failure.into())), "{failure:?}");
    }
}
