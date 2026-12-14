use coven_foundation::id_source::{DeviceId, FileId, ObjectId};

/// An attempt that ends after its file's entry went fails the store's
/// handle with the bug instead of panicking: it ends as it drops, perhaps
/// during an unwind. Dropped outside any of the store's calls, as on the
/// upload worker's task, the bug goes to the bug sink, and later calls
/// repeat it as `StoreFailed` (api.md E15).
#[test]
fn an_attempt_whose_entry_is_gone_fails_the_handle() {
    let bugs = coven_foundation::task::HeardBugs::shared();
    let handle = crate::store_failure::StoreHandle::recording_all(bugs.clone());
    let transfers = crate::transfers_in_flight::TransfersInFlight::new(
        handle.clone(),
        sqlive::HostTables::new(&coven_schema::MEMORY_TABLES).unwrap(),
    );
    let uploads = transfers.uploads();
    let object = ObjectId(uuid::Uuid::from_u128(1));
    let file = FileId(uuid::Uuid::from_u128(2));
    let progress =
        crate::transfers_in_flight::TransferProgress { bytes_transferred: 0, bytes_total: 1 };
    let attempt = uploads.start(DeviceId(1), object, vec![file], progress);
    uploads.state().objects.remove(&object);
    drop(attempt);
    let heard = bugs.take();
    assert!(
        matches!(handle.error::<crate::DbError>(), Some(sqlive::Error::HandleFailed(bug)) if heard == [bug.clone()] && bug.operation == "end a transfer in flight"),
        "{:?}, heard {heard:?}",
        handle.error::<crate::DbError>()
    );
}
