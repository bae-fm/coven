use super::*;

#[test]
fn the_public_key_reads_back_from_its_one_spelling() {
    let key = ComputerKeys::generate().unwrap().public();
    let text = String::from(key);
    assert_eq!(text.len(), 64);
    assert_eq!(ComputerKey::try_from(text.clone()).unwrap(), key);
    assert_eq!(ComputerKey::from_bytes(*key.as_bytes()).unwrap(), key);
    let upper = text.to_uppercase();
    for refused in [upper.as_str(), &text[..62], "", "not a key"] {
        assert!(matches!(
            ComputerKey::try_from(refused.to_owned()),
            Err(CryptoError::InvalidSigningKey)
        ));
    }
    // The identity point is a weak key.
    let mut weak = [0; 32];
    weak[0] = 1;
    assert!(matches!(ComputerKey::from_bytes(weak), Err(CryptoError::InvalidSigningKey)));
}

#[test]
fn a_pair_survives_custody_and_is_never_printed() {
    let keys = ComputerKeys::generate().unwrap();
    assert_ne!(keys.public(), ComputerKeys::generate().unwrap().public());
    let kept = ComputerKeys(keys.0.clone());
    assert_eq!(kept.public(), keys.public());
    assert_eq!(format!("{keys:?}"), "ComputerKeys([REDACTED])");
}

#[test]
fn a_failed_random_source_makes_no_pair() {
    crate::refuse_randomness(1);
    assert!(matches!(ComputerKeys::generate(), Err(CryptoError::Unavailable(_))));
}
