use super::*;
use coven_crypto::SecretText;

#[test]
fn credentials_encode_without_capacity_growth() {
    let credentials = StorageCredentials::OAuth(OAuthTokens {
        client_id: "dropbox".into(),
        access: crate::OAuthAccess::Dropbox(crate::DropboxAccess::FullDropbox),
        access_token: SecretText::new("access\"\\\n\0雪".repeat(200)),
        refresh_token: Some(SecretText::new("refresh\"\\\n\0雪".repeat(300))),
    });
    let encoded = credentials.encode().unwrap();
    assert_eq!(encoded.capacity(), encoded.as_bytes().len());
    let StorageCredentials::OAuth(decoded) =
        StorageCredentials::decode(encoded.as_bytes()).unwrap()
    else {
        panic!("wrong credential kind");
    };
    assert_eq!(decoded.access_token.as_str(), "access\"\\\n\0雪".repeat(200));
}

/// Custody shows that this device keeps the store when it has the pair of the
/// store's location, and not with another computer's pair or none (§20.2).
#[test]
fn the_pair_in_custody_makes_this_the_keeping_computer() {
    let keys = coven_crypto::ComputerKeys::generate().unwrap();
    let key = keys.public();
    let saved = StorageCredentials::OwnComputer(OwnComputerAccess::Keeping(keys)).encode().unwrap();
    let held = || Some(StorageCredentials::decode(saved.as_bytes()).unwrap());
    let other = coven_crypto::ComputerKeys::generate().unwrap().public();
    assert!(matches!(
        OwnComputerAccess::held(held(), &key),
        OwnComputerAccess::Keeping(keys) if keys.public() == key
    ));
    assert!(matches!(OwnComputerAccess::held(held(), &other), OwnComputerAccess::Elsewhere));
    assert!(matches!(OwnComputerAccess::held(None, &key), OwnComputerAccess::Elsewhere));
    let connection = |key| crate::ConnectionCredentials {
        location: crate::StorageConfig::OwnComputer { key },
        credentials: held().unwrap(),
    };
    connection(key).validate().unwrap();
    assert_eq!(
        connection(other).validate().unwrap_err().failure(),
        crate::StorageFailure::InvalidConfiguration
    );
}
