use super::*;
use coven_crypto::custody::Keychain;
use coven_foundation::id_source::MemberId;
use uuid::Uuid;

fn store() -> StoreId {
    StoreId(Uuid::from_u128(1))
}

fn code(store: StoreId) -> RestoreCode {
    RestoreCode {
        store,
        member: MemberId(Uuid::from_u128(7)),
        member_keys: coven_crypto::MemberKeys::generate().unwrap(),
        storage: coven_storage::RestoreStorage::location_only(StorageConfig::S3 {
            bucket: "household".into(),
            region: "us-east-1".into(),
            endpoint: None,
            profile: None,
        })
        .encode()
        .unwrap(),
    }
}

fn name(name: &str, slot: u64) -> SavedName {
    SavedName { name: name.into(), named_at: coven_merge::slot(slot) }
}

fn person() -> PersonEntries {
    PersonEntries::new(Keychain::in_memory("saved-code").unwrap(), store())
}

fn put(person: &PersonEntries, label: &str, slot: u64, code: &RestoreCode) {
    person
        .set_restore_code(&encode(person, label, coven_merge::slot(slot), code).unwrap())
        .unwrap();
}

fn held(person: &PersonEntries) -> (String, u64, Vec<u8>) {
    let bytes = person.restore_code().unwrap().unwrap();
    let (saved, _) = read_saved_code(person.store(), bytes.as_bytes()).unwrap();
    (saved.name, saved.named_at.get(), saved.code.to_bytes().unwrap().to_vec())
}

#[test]
fn saving_a_code_keeps_a_newer_saved_name() {
    let person = person();
    let ours = code(store());
    let bytes = ours.to_bytes().unwrap().to_vec();
    save(&person, &ours, &name("Household", 1)).unwrap();
    assert_eq!(held(&person), ("Household".into(), 1, bytes.clone()));
    // Another device of the person saw Family at slot 41.
    put(&person, "Family", 41, &code(store()));
    save(&person, &ours, &name("Household", 1)).unwrap();
    assert_eq!(held(&person), ("Family".into(), 41, bytes.clone()));
    save(&person, &ours, &name("Home", 50)).unwrap();
    assert_eq!(held(&person), ("Home".into(), 50, bytes));
}

#[test]
fn saving_a_code_replaces_an_unreadable_entry_or_one_for_another_store() {
    let person = person();
    let ours = code(store());
    person.set_restore_code(&SecretBytes::new(b"damaged".to_vec())).unwrap();
    save(&person, &ours, &name("Household", 1)).unwrap();
    assert_eq!(held(&person).0, "Household");
    put(&person, "Elsewhere", 90, &code(StoreId(Uuid::from_u128(2))));
    save(&person, &ours, &name("Household", 1)).unwrap();
    assert_eq!(held(&person), ("Household".into(), 1, ours.to_bytes().unwrap().to_vec()));
}

/// Follow `name` where the entry must be readable or absent: this device's
/// code is never consulted.
fn follow(person: &PersonEntries, name: &SavedName) -> Result<(), KeyError> {
    follow_name(person, name, || -> Result<_, KeyError> {
        panic!("a readable or absent entry needs no current code")
    })
}

#[test]
fn following_a_name_rewrites_only_an_older_one_and_keeps_the_saved_code() {
    let person = person();
    // Absent stays absent: a forgotten entry is never recreated.
    follow(&person, &name("Family", 41)).unwrap();
    assert!(person.restore_code().unwrap().is_none());
    // The code another device saved, which this device never replaces.
    let saved = code(store());
    let bytes = saved.to_bytes().unwrap().to_vec();
    put(&person, "Household", 1, &saved);
    follow(&person, &name("Family", 41)).unwrap();
    assert_eq!(held(&person), ("Family".into(), 41, bytes.clone()));
    // A device that is behind leaves the newer name.
    follow(&person, &name("Household", 1)).unwrap();
    follow(&person, &name("Other", 41)).unwrap();
    assert_eq!(held(&person), ("Family".into(), 41, bytes));
}

#[test]
fn following_a_name_replaces_an_unreadable_entry_with_this_devices_code() {
    let keychain = Keychain::in_memory("saved-code").unwrap();
    let person = PersonEntries::new(keychain.clone(), store());
    let ours = code(store());
    let ours_bytes = ours.to_bytes().unwrap().to_vec();
    let current = || Ok::<_, KeyError>(Some(code_copy(&ours)));
    let other_store = SecretBytes::new(
        KeychainRestoreCode::encode(
            "Elsewhere",
            coven_merge::slot(90),
            &code(StoreId(Uuid::from_u128(2))),
        )
        .unwrap()
        .to_vec(),
    );
    for unreadable in [
        SecretBytes::new(b"damaged".to_vec()),
        // A bare restore code, as saved before entries carried the name.
        SecretBytes::new(code(store()).to_bytes().unwrap().to_vec()),
        other_store,
    ] {
        person.set_restore_code(&unreadable).unwrap();
        follow_name(&person, &name("Family", 41), current).unwrap();
        assert_eq!(held(&person), ("Family".into(), 41, ours_bytes.clone()));
    }
    // Copies in two keychain groups become one.
    put(&person, "Household", 1, &code(store()));
    person.set_restore_code_in_another_group(&SecretBytes::new(b"old group".to_vec()));
    follow_name(&person, &name("Family", 41), current).unwrap();
    assert_eq!(held(&person), ("Family".into(), 41, ours_bytes));
    assert!(matches!(
        &keychain.person_restore_codes().unwrap()[..],
        [(_, PersonRestoreCode::Saved(_))]
    ));
}

#[test]
fn an_unreadable_entry_stays_when_this_device_has_no_current_code_or_reading_fails() {
    let person = person();
    let damaged = SecretBytes::new(b"damaged".to_vec());
    person.set_restore_code(&damaged).unwrap();
    follow_name(&person, &name("Family", 41), || Ok::<_, KeyError>(None)).unwrap();
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), b"damaged");
    // Producing the code failed: the call fails and changes nothing.
    assert!(matches!(
        follow_name(&person, &name("Family", 41), || Err(KeyError::StoreClosed)),
        Err(KeyError::StoreClosed)
    ));
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), b"damaged");
}

/// Another value of the same code, since codes erase their keys on drop.
fn code_copy(code: &RestoreCode) -> RestoreCode {
    RestoreCode::from_bytes(&code.to_bytes().unwrap()).unwrap()
}

#[test]
fn following_a_name_after_leaving_writes_nothing() {
    let person = person();
    put(&person, "Household", 1, &code(store()));
    person.delete_entries().unwrap();
    follow(&person, &name("Family", 41)).unwrap();
    assert!(person.restore_code().unwrap().is_none());
}

#[test]
fn a_saved_code_carrying_an_s3_key_is_unreadable() {
    let mut keyed = code(store());
    keyed.storage = coven_storage::RestoreStorage::with_s3_key(
        coven_storage::RestoreStorage::decode(keyed.storage.as_bytes()).unwrap().location,
        Some(coven_storage::S3Credentials {
            access_key_id: "id".into(),
            secret_access_key: coven_crypto::SecretText::new("secret".into()),
        }),
    )
    .encode()
    .unwrap();
    let bytes = encode(&person(), "Household", coven_merge::slot(1), &keyed).unwrap();
    assert_eq!(read_saved_code(store(), bytes.as_bytes()).err(), Some(UnreadableSavedCode::Format));
    let bytes = encode(&person(), "Household", coven_merge::slot(1), &code(store())).unwrap();
    read_saved_code(store(), bytes.as_bytes()).unwrap();
}

fn block_store_person() -> PersonEntries {
    PersonEntries::new(Keychain::in_memory_block_store("saved-code").unwrap(), store())
}

/// Block Store holds 1,024 bytes for an entry, its name included. A name too
/// long to fit is saved shortened at a character boundary, to exactly fill it.
#[test]
fn a_name_too_long_for_block_store_is_saved_shortened_to_fit() {
    let person = block_store_person();
    let limit = person.restore_code_limit().unwrap();
    let long = "é".repeat(512);
    let ours = code(store());
    save(&person, &ours, &name(&long, 1)).unwrap();
    let saved = person.restore_code().unwrap().unwrap();
    assert!(saved.as_bytes().len() <= limit);
    assert!(saved.as_bytes().len() + 1 >= limit);
    let (name, slot, bytes) = held(&person);
    assert!(long.starts_with(&name));
    assert!(name.len() < long.len());
    assert_eq!(slot, 1);
    assert_eq!(bytes, ours.to_bytes().unwrap().to_vec());
}

#[test]
fn a_name_that_fits_is_saved_whole_in_block_store() {
    let person = block_store_person();
    save(&person, &code(store()), &name("Household", 1)).unwrap();
    assert_eq!(held(&person).0, "Household");
}

#[test]
fn icloud_keychain_keeps_a_long_name_whole() {
    let person = person();
    let long = "é".repeat(512);
    save(&person, &code(store()), &name(&long, 1)).unwrap();
    assert_eq!(held(&person).0, long);
}

/// A rename follows into Block Store shortened the same way.
#[test]
fn a_followed_rename_is_shortened_to_fit_block_store() {
    let person = block_store_person();
    let ours = code(store());
    save(&person, &ours, &name("Household", 1)).unwrap();
    let long = "a".repeat(1000);
    follow_name::<SyncError>(&person, &name(&long, 41), || unreachable!()).unwrap();
    let (name, slot, bytes) = held(&person);
    assert!(long.starts_with(&name) && name.len() < long.len());
    assert_eq!(slot, 41);
    assert_eq!(bytes, ours.to_bytes().unwrap().to_vec());
}

/// A code whose location alone doesn't fit can't be saved at all.
#[test]
fn a_code_too_long_for_block_store_even_unnamed_fails() {
    let person = block_store_person();
    let mut ours = code(store());
    ours.storage = coven_storage::RestoreStorage::location_only(StorageConfig::S3 {
        bucket: "household".into(),
        region: "us-east-1".into(),
        endpoint: Some(
            format!("https://s3.example.net/{}", vec!["p".repeat(200); 5].join("/"))
                .parse()
                .unwrap(),
        ),
        profile: None,
    })
    .encode()
    .unwrap();
    assert!(matches!(
        save(&person, &ours, &name("Household", 1)),
        Err(SyncError::SecureStorage(KeyError::SavedEntryTooLarge))
    ));
    assert!(person.restore_code().unwrap().is_none());
}

/// The key of the computer that keeps the store.
fn computer() -> ComputerKey {
    coven_crypto::ComputerKeys::generate().unwrap().public()
}

/// The location of the store that the computer with `key` keeps, with `list`.
fn kept(key: ComputerKey, list: &AddressList) -> StorageConfig {
    StorageConfig::OwnComputer { key, addresses: Some(list.clone()) }
}

/// A restore code of the store at `location`, with member keys of its own.
fn code_at(location: StorageConfig) -> RestoreCode {
    RestoreCode {
        storage: RestoreStorage::location_only(location).encode().unwrap(),
        ..code(store())
    }
}

fn list(number: u64) -> AddressList {
    AddressList::for_test(number, Some("mac.example.com:4710"), &[&format!("10.0.0.{number}:4710")])
}

/// The person's entry with the list `has`, then a device that hears `told`:
/// the entry ends with `ends`.
fn follows_addresses(has: u64, told: u64, ends: u64) {
    let (person, key) = (person(), computer());
    let saved = code_at(kept(key, &list(has)));
    put(&person, "Household", 41, &saved);
    follow_addresses(&person, key, &list(told)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    let (entry, location) = read_saved_code(store(), bytes.as_bytes()).unwrap();
    assert_eq!(location, kept(key, &list(ends)));
    assert_eq!((entry.name.as_str(), entry.named_at.get()), ("Household", 41));
    // The member keys are the entry's, which another device can have saved
    // after it replaced this one's.
    let rewritten = code_at(kept(key, &list(ends)));
    let rewritten = RestoreCode { member_keys: saved.member_keys, ..rewritten };
    assert_eq!(*entry.code.to_bytes().unwrap(), *rewritten.to_bytes().unwrap());
}

coven_foundation::test_cases! {
    test;
    follows_addresses;
    a_later_list_replaces_the_entrys_and_keeps_its_member_keys(3, 4, 4);
    an_earlier_list_leaves_the_entrys(4, 3, 4);
    the_entrys_own_list_changes_nothing(4, 4, 4);
}

/// The computer had no address yet as the device saved the code.
#[test]
fn a_first_list_goes_into_an_entry_that_has_none() {
    let (person, key) = (person(), computer());
    put(&person, "Household", 1, &code_at(StorageConfig::kept_by(key)));
    follow_addresses(&person, key, &list(1)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert_eq!(read_saved_code(store(), bytes.as_bytes()).unwrap().1, kept(key, &list(1)));
}

#[test]
fn following_addresses_leaves_an_absent_entry_absent() {
    let person = person();
    follow_addresses(&person, computer(), &list(4)).unwrap();
    assert!(person.restore_code().unwrap().is_none());
}

/// `saved`, the entry's bytes, stay as the device hears a later list.
fn keeps_its_bytes(saved: SecretBytes) {
    let person = person();
    person.set_restore_code(&saved).unwrap();
    follow_addresses(&person, computer(), &list(4)).unwrap();
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), saved.as_bytes());
}

fn entry_of(code: &RestoreCode) -> SecretBytes {
    encode(&person(), "Household", coven_merge::slot(1), code).unwrap()
}

coven_foundation::test_cases! {
    test;
    keeps_its_bytes;
    an_unreadable_entry_keeps_its_bytes(SecretBytes::new(b"damaged".to_vec()));
    an_entry_for_another_computer_keeps_its_bytes(entry_of(&code_at(kept(computer(), &list(1)))));
    an_entry_for_a_provider_keeps_its_bytes(entry_of(&code(store())));
}

/// The keychain refuses the write. The entry stays as it was, and the next
/// call rewrites it.
#[test]
fn a_rewrite_that_fails_leaves_the_entry_for_the_next_one() {
    let keychain = Keychain::in_memory("saved-code").unwrap();
    let person = PersonEntries::new(keychain.clone(), store());
    let key = computer();
    put(&person, "Household", 1, &code_at(kept(key, &list(3))));
    let before = person.restore_code().unwrap().unwrap();
    keychain.fail_next_operation();
    follow_addresses(&person, key, &list(4)).unwrap_err();
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), before.as_bytes());
    follow_addresses(&person, key, &list(4)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert_eq!(read_saved_code(store(), bytes.as_bytes()).unwrap().1, kept(key, &list(4)));
}

/// A list whose local addresses, host names of 120 bytes, don't all fit in an
/// entry of Block Store.
fn long_list(number: u64) -> AddressList {
    let hosts: Vec<String> =
        (0..8).map(|at| format!("{}{at}.{}.com:4710", "a".repeat(59), "b".repeat(56))).collect();
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    AddressList::for_test(number, Some("mac.example.com:4710"), &hosts)
}

/// A list that fits in an entry of Block Store, and that a shown code leaves
/// a part of out.
fn roomy_list() -> AddressList {
    let long = long_list(1);
    let hosts: Vec<String> = long.local()[..3].iter().map(ToString::to_string).collect();
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    AddressList::for_test(1, Some("mac.example.com:4710"), &hosts)
}

/// The list leaves out local addresses before the store's name is cut, and the
/// entry says that its list is incomplete. Hearing the full one again writes
/// nothing, since the entry has no room for it.
#[test]
fn an_entry_of_block_store_has_the_part_of_a_list_that_fits() {
    let (person, key) = (block_store_person(), computer());
    save(&person, &code_at(kept(key, &list(1))), &name("Household", 1)).unwrap();
    follow_addresses(&person, key, &long_list(2)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert!(bytes.as_bytes().len() <= person.restore_code_limit().unwrap());
    let (entry, location) = read_saved_code(store(), bytes.as_bytes()).unwrap();
    assert_eq!(entry.name, "Household");
    assert_eq!(location, kept(key, &long_list(2)).for_code());
    let StorageConfig::OwnComputer { addresses: Some(short), .. } = location else {
        panic!("a computer keeps the store");
    };
    assert_eq!((short.number(), short.is_full()), (2, false));
    follow_addresses(&person, key, &long_list(2)).unwrap();
    assert_eq!(person.restore_code().unwrap().unwrap().as_bytes(), bytes.as_bytes());
}

/// The store's new name is too long for the entry beside the full list. The
/// name only labels the entry, so it is the part that gives way.
#[test]
fn a_longer_name_leaves_the_entrys_list_full() {
    let (person, key) = (block_store_person(), computer());
    let (at, longer) = (kept(key, &roomy_list()), "Household ".repeat(40));
    save(&person, &code_at(at.clone()), &name("Household", 1)).unwrap();
    follow_name(&person, &name(&longer, 2), || Ok::<_, KeyError>(None)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert!(bytes.as_bytes().len() <= person.restore_code_limit().unwrap());
    let (entry, location) = read_saved_code(store(), bytes.as_bytes()).unwrap();
    assert_eq!(location, at);
    assert!(longer.starts_with(&entry.name) && entry.name.len() > "Household".len());
}

/// However full an entry is, it has room for a store name of one character.
#[test]
fn the_longest_shown_list_leaves_room_for_a_name() {
    let (person, key) = (block_store_person(), computer());
    let hosts: Vec<String> = (10..26).map(|at| format!("192.168.1.{at}:4710")).collect();
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    let external = format!("{}{}:4710", format!("{}.", "a".repeat(61)).repeat(4), "net");
    let longest = AddressList::for_test(1, Some(&external), &hosts).named("M".repeat(255));
    save(&person, &code_at(kept(key, &longest)), &name("家", 1)).unwrap();
    follow_name(&person, &name("𝄞", 2), || Ok::<_, KeyError>(None)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert_eq!(read_saved_code(store(), bytes.as_bytes()).unwrap().0.name, "𝄞");
}

/// An entry made from a code that a person typed has a part of a list. Where
/// the entry has room, the full list of the same number takes its place.
#[test]
fn a_full_list_takes_the_place_of_its_own_part_in_an_entry() {
    let (person, key) = (person(), computer());
    let full = kept(key, &long_list(2));
    save(&person, &code_at(full.for_code()), &name("Household", 1)).unwrap();
    follow_addresses(&person, key, &long_list(2)).unwrap();
    let bytes = person.restore_code().unwrap().unwrap();
    assert_eq!(read_saved_code(store(), bytes.as_bytes()).unwrap().1, full);
}
