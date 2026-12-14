use super::*;
use crate::test_utils::{DEVICE, STORE_ID};
use coven_foundation::clock::FixedClock;
use coven_foundation::id_source::StoreId;

fn bucket(name: &str) -> StorageConfig {
    StorageConfig::S3 {
        bucket: name.into(),
        region: "us-east-1".into(),
        endpoint: None,
        profile: None,
    }
}

fn auth() -> crate::ProviderAuth {
    crate::ProviderAuth::S3(crate::S3Credentials {
        access_key_id: "key".into(),
        secret_access_key: coven_crypto::SecretText::new("secret".into()),
    })
}

fn locations() -> MemoryLocations {
    MemoryLocations::new(Arc::new(FixedClock::new(std::time::UNIX_EPOCH)))
}

async fn connect(locations: &MemoryLocations, config: &StorageConfig) -> Arc<StorageConnection> {
    locations
        .connect(
            config.clone(),
            auth(),
            DEVICE,
            Arc::new(UnrestrictedPublications),
            Arc::new(crate::NoCooldown),
            Arc::new(crate::TransferBudget::new(crate::TransferLimits::default())),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn two_connections_to_one_location_reach_the_same_objects() {
    let locations = locations();
    let config = bucket("shared");
    let first = connect(&locations, &config).await;
    let second = connect(&locations, &config).await;
    first.create(&ObjectPath::floor(STORE_ID), b"floor").await.unwrap();
    assert_eq!(second.list(&ObjectPrefix::all(STORE_ID)).await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_location_s_storage_is_the_one_its_connections_reach() {
    let locations = locations();
    let config = bucket("shared");
    let storage = locations.storage(&config).unwrap();
    connect(&locations, &config)
        .await
        .create(&ObjectPath::floor(STORE_ID), b"floor")
        .await
        .unwrap();
    assert_eq!(storage.read(&ObjectPath::floor(STORE_ID)).await.unwrap(), b"floor");
}

#[tokio::test]
async fn locations_stay_separate() {
    let locations = locations();
    let (first, second) = (bucket("first"), bucket("second"));
    connect(&locations, &first).await.create(&ObjectPath::floor(STORE_ID), b"floor").await.unwrap();
    let other = StoreId(uuid::Uuid::from_bytes([0x20; 16]));
    let waits = crate::SetupWaits::default();
    locations.check_new_store(second, auth(), other, &waits).await.unwrap();
    let refused = locations.check_new_store(first, auth(), other, &waits).await.unwrap_err();
    assert_eq!(refused.failure(), StorageFailure::OwnLocationRequired);
}

#[tokio::test]
async fn a_bucket_named_with_and_without_a_profile_is_one_location() {
    let locations = locations();
    let mut plain = bucket("shared");
    if let StorageConfig::S3 { endpoint, .. } = &mut plain {
        *endpoint = Some("https://s3.example.test".parse().unwrap());
    }
    let mut profiled = plain.clone();
    if let StorageConfig::S3 { profile, .. } = &mut profiled {
        *profile = Some(crate::S3Profile::Custom(DETECTED_S3_SETTINGS));
    }
    connect(&locations, &plain).await.create(&ObjectPath::floor(STORE_ID), b"floor").await.unwrap();
    assert_eq!(
        connect(&locations, &profiled)
            .await
            .list(&ObjectPrefix::all(STORE_ID))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_copy_holds_each_location_s_objects_its_clock_times_writes_and_writes_stay_apart() {
    let source = locations();
    let (first, second) = (bucket("first"), bucket("second"));
    connect(&source, &first).await.create(&ObjectPath::floor(STORE_ID), b"floor").await.unwrap();
    connect(&source, &second).await.create(&ObjectPath::floor(STORE_ID), b"other").await.unwrap();

    let later = std::time::UNIX_EPOCH + std::time::Duration::from_secs(60);
    let copy = MemoryLocations::new(Arc::new(FixedClock::new(later)));
    copy.add_copy(&source.copy().await).unwrap();

    let copied = connect(&copy, &first).await;
    assert_eq!(copied.read(&ObjectPath::floor(STORE_ID)).await.unwrap(), b"floor");
    assert_eq!(
        connect(&copy, &second).await.read(&ObjectPath::floor(STORE_ID)).await.unwrap(),
        b"other"
    );
    let gone = ObjectPath::device_gone(STORE_ID, DEVICE);
    copied.create(&gone, b"gone").await.unwrap();
    assert_eq!(
        copied.status(&gone).await.unwrap().unwrap().stored_at,
        coven_format::value::StorageTime::from_system_time(later).unwrap()
    );
    let listed = |storage: Arc<StorageConnection>| async move {
        storage.list(&ObjectPrefix::all(STORE_ID)).await.unwrap().len()
    };
    assert_eq!(listed(connect(&source, &first).await).await, 1);
    assert_eq!(listed(copied).await, 2);
}

#[tokio::test]
async fn copies_into_locations_that_serve_one_of_them_add_none() {
    let source = locations();
    connect(&source, &bucket("first")).await;
    connect(&source, &bucket("second")).await;
    let copy = locations();
    connect(&copy, &bucket("second")).await;

    let refused = copy.add_copy(&source.copy().await).unwrap_err();

    assert_eq!(refused.failure(), StorageFailure::InvalidConfiguration);
    assert_eq!(copy.locations.lock().unwrap().len(), 1);
}
