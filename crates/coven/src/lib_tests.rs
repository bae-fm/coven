use crate::*;
use coven_storage::test_utils::MemoryStorage;

/// The circle name joins in the tests give.
pub(crate) const CIRCLE: &str = "Circle";

#[test]
fn file_name_error_fields_are_available_through_the_facade() {
    let name: FileName = FileName::new("attachment.data").unwrap();
    let error = DbError::FileNameReused { name: name.as_str().to_owned() };
    let DbError::FileNameReused { name } = error else { unreachable!() };
    assert_eq!(name, "attachment.data");
    let invalid: FileNameError = FileName::new("../outside").unwrap_err();
    assert_eq!(invalid, FileNameError::Character);
}

#[tokio::test]
async fn storage_metadata_and_snapshot_subjects_are_available_through_the_facade() {
    let storage = MemoryStorage::builder().build().unwrap();
    let store = coven_storage::test_utils::STORE_ID;
    let device = DeviceId(7);
    let path = ObjectPath::snapshot(store, Audience::Store, device, 3.try_into().unwrap());
    storage.create(&path, b"snapshot").await.unwrap();
    let object: StoredObject = storage.status(&path).await.unwrap().unwrap();
    assert_eq!(object.path, path);
    assert_eq!(object.size, 8);
    let checksum: Option<ChecksumValue> = object.checksum.map(|checksum| match checksum {
        ObjectChecksum::FullObject(value) | ObjectChecksum::Composite(value) => value,
    });
    assert_eq!(checksum, None);

    let snapshot: SnapshotFileId = path.snapshot_file_id().unwrap();
    assert_eq!(snapshot.device, device);
    assert_eq!(snapshot.number, 3);
    assert_eq!(snapshot.audience, Audience::Store);
    let record =
        PendingRecord::new(PendingSubject::SnapshotFile(snapshot), PendingReason::Missing { path });
    assert_eq!(record.retry(), Retry::Automatic);
}
