/// The follow of the device-reset notice starts with none and delivers the
/// notice once a reset records it.
#[tokio::test]
async fn the_device_reset_follow_delivers_the_recorded_notice() {
    use crate::test_support::{next, TestStore};
    use coven_database_base::DbError;
    use coven_foundation::files::DeviceReset;
    use coven_foundation::id_source::DeviceId;
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let mut notice = db.subscribe_device_reset::<DbError>();
    assert_eq!(next(&mut notice).await, None);
    let reset = DeviceReset { old_device: DeviceId(1), new_device: DeviceId(2) };
    db.record_device_reset::<crate::test_support::pending::Record>(
        reset,
        false,
        Vec::new(),
        Vec::new(),
    )
    .await
    .unwrap();
    assert_eq!(next(&mut notice).await, Some(reset));
    assert_eq!(db.device_reset().await.unwrap(), Some(reset));
    db.close().await.unwrap();
}
