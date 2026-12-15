//! Another device's slot 1 makes setup report that the store exists (§10.3).

#![cfg(feature = "test-utils")]
use coven_sync::test_support::group::Group;
use coven_sync::SyncError;

#[tokio::test]
async fn another_devices_slot_1_makes_setup_report_that_the_store_exists() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), started, held)
        .await;
    let first = group.create_result(&ana);
    let second = async {
        observed.await.unwrap();
        group.create(&ben).await;
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(first, second);
    assert!(
        matches!(&result, Err(SyncError::Storage(error)) if error.failure() == coven_storage::StorageFailure::StoreExists),
        "{result:?}"
    );
    // Ana's laptop keeps the store it created, unsynced.
    assert_eq!(
        ana.database().store_state().await.unwrap().members.keys().copied().collect::<Vec<_>>(),
        [ana.identity.member()]
    );
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
