use super::*;
use uuid::Uuid;

fn keys(seed: u8) -> PermitKeys {
    PermitKeys(Zeroizing::new([seed; 32]))
}

#[test]
fn a_permit_reads_back_from_its_text_and_verifies_with_its_signers_key_alone() {
    let permit = permit();
    let text = permit.to_string();
    assert_eq!(StoragePermit::parse(&text).unwrap(), permit);
    permit.verify(&keys(7).public()).unwrap();
    assert!(matches!(permit.verify(&keys(8).public()), Err(CryptoError::Signature)));
    let key = keys(7).public();
    assert_eq!(PermitKey::parse(&key.to_string()).unwrap(), key);
}

fn permit() -> StoragePermit {
    StoragePermit::sign(&keys(7), StoreId(Uuid::from_u128(5)), 3, 5_000, 1_800_000_000)
}

fn a_changed_permit_does_not_verify(change: impl FnOnce(&mut StoragePermit)) {
    let mut permit = permit();
    change(&mut permit);
    assert!(matches!(permit.verify(&keys(7).public()), Err(CryptoError::Signature)));
}

coven_foundation::test_cases! {
    test;
    a_changed_permit_does_not_verify;
    a_permit_with_another_store_does_not_verify(|permit| {
        permit.store = StoreId(Uuid::from_u128(6));
    });
    a_permit_with_another_number_does_not_verify(|permit| permit.number = 4);
    a_permit_with_another_amount_does_not_verify(|permit| permit.amount = 5_001);
    a_permit_with_another_end_does_not_verify(|permit| permit.ends_at = 1_800_000_001);
}

fn text_that_is_no_permit_is_malformed(text: &str) {
    assert!(matches!(StoragePermit::parse(text), Err(CryptoError::Malformed)));
}

coven_foundation::test_cases! {
    test;
    text_that_is_no_permit_is_malformed;
    an_empty_text_is_no_permit("");
    text_with_other_letters_is_no_permit("zz");
    a_permit_without_its_start_is_malformed(&permit().to_string()[2..]);
    a_permit_with_more_after_it_is_malformed(&format!("{}00", permit()));
}

#[test]
fn a_pair_reads_back_from_its_secret_text() {
    let text = keys(7).secret_text();
    assert_eq!(PermitKeys::parse(&text).unwrap().public(), keys(7).public());
    let short = crate::SecretText::new(text.as_str()[2..].to_owned());
    assert!(matches!(PermitKeys::parse(&short), Err(CryptoError::Malformed)));
}
