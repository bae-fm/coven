//! The location's record, on a database, a store directory and a keychain
//! alone (E5).

use super::*;
use crate::test_support::TestStore;
use coven_crypto::custody::{Keychain, PersonEntries, StoreKeychain};
use coven_storage::{S3Credentials, StorageCredentials};

/// A store's location record, with the custody it reads.
struct Fixture {
    store: TestStore,
    keychain: Arc<Keychain>,
    device: Arc<StoreKeychain>,
    credentials: Arc<DeviceCredentials>,
}

impl Fixture {
    /// With no location and no credentials.
    async fn new() -> Self {
        let store = TestStore::new().await;
        let keychain = Keychain::in_memory("location-record").unwrap();
        let device = Arc::new(StoreKeychain::new(keychain.clone(), store.id));
        let credentials = Arc::new(DeviceCredentials::new(
            device.clone(),
            Arc::new(PersonEntries::new(keychain.clone(), store.id)),
            store.directory.clone(),
            None,
        ));
        Self { store, keychain, device, credentials }
    }

    fn record(&self, configured: bool) -> LocationRecord {
        LocationRecord::new(self.store.database.clone(), self.credentials.clone(), configured)
    }

    /// The `storage` and `provider` columns of `coven_sync_status`.
    async fn recorded(&self) -> (String, Option<String>) {
        self.store
            .database
            .read(|sql| {
                Ok::<_, DbError>(sql.query_row(
                    "SELECT storage,provider FROM coven_sync_status",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?)
            })
            .await
            .unwrap()
    }
}

fn location() -> StorageConfig {
    StorageConfig::S3 {
        bucket: "household".into(),
        region: "us-east-1".into(),
        endpoint: None,
        profile: None,
    }
}

#[tokio::test]
async fn recording_a_connected_location_makes_start_connect() {
    let f = Fixture::new().await;
    let record = f.record(false);
    let before = f.recorded().await;
    assert!(!record.configured());
    record.record(RecordedLocation::Connected(location()), None).await.unwrap();
    assert!(record.configured());
    assert_ne!(f.recorded().await, before);
}

#[tokio::test]
async fn record_custody_after_lost_credentials_records_the_location_signed_out() {
    let f = Fixture::new().await;
    coven_storage::record_config(&f.store.directory, &location()).unwrap();
    let record = f.record(true);
    record.record(RecordedLocation::Connected(location()), None).await.unwrap();
    let connected = f.recorded().await;
    record.record_custody().await.unwrap();
    assert!(!record.configured(), "start does not connect");
    let lost = f.recorded().await;
    assert_ne!(lost, connected);
    record.record(RecordedLocation::SignedOut(location()), None).await.unwrap();
    assert_eq!(f.recorded().await, lost);
}

#[tokio::test]
async fn a_failed_custody_read_writes_no_connection_record_and_returns_its_error() {
    let f = Fixture::new().await;
    coven_storage::record_config(&f.store.directory, &location()).unwrap();
    let keys = StorageCredentials::S3(S3Credentials {
        access_key_id: "member-key".into(),
        secret_access_key: SecretText::new("secret".into()),
    });
    f.device.set_storage_credentials(&keys.encode().unwrap()).unwrap();
    let record = f.record(false);
    let before = f.recorded().await;
    f.keychain.fail_next_operation();
    let read = record.record_custody().await;
    assert!(matches!(read, Err(SyncError::SecureStorage(_))), "{read:?}");
    assert!(!record.configured());
    assert_eq!(f.recorded().await, before);
    // The same custody, read, is connected.
    record.record_custody().await.unwrap();
    assert!(record.configured());
}
