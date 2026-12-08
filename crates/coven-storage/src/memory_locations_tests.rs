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
