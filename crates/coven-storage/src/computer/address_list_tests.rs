use super::*;
use coven_format::code_fields::pack;

fn address(text: &str) -> ComputerAddress {
    text.parse().unwrap()
}

/// A full list with these local addresses and an external one.
fn full(number: u64, local: &[&str]) -> AddressList {
    AddressList::for_test(number, Some("mac.net:4710"), local)
}

/// `list` with a part left out, as a code has it.
fn incomplete(list: &AddressList) -> AddressList {
    AddressList { full: false, ..list.clone() }
}

fn read(bytes: &[u8]) -> Result<AddressList, StorageError> {
    let mut input = FieldReader::new(bytes)?;
    let list = AddressList::unpack(&mut input)?;
    input.finish()?;
    Ok(list)
}

/// Two connections can deliver lists out of order, and a code can have a part
/// of one.
#[test]
fn a_list_replaces_an_earlier_one_and_a_part_of_its_own() {
    let (earlier, later) = (full(7, &["10.0.0.7:1"]), full(8, &["10.0.0.8:1"]));
    assert!(later.replaces(&earlier));
    assert!(!earlier.replaces(&later));
    assert!(!later.replaces(&later));
    assert!(later.replaces(&incomplete(&later)));
    assert!(!incomplete(&later).replaces(&later));
    assert!(!incomplete(&later).replaces(&incomplete(&later)));
    assert!(incomplete(&later).replaces(&earlier));
}

#[test]
fn a_code_has_a_short_list_whole() {
    let list = full(3, &["192.168.1.20:4710", "[fd00::20]:4710"]);
    assert_eq!(list.for_code(), list);
    assert!(!incomplete(&list).for_code().is_full());
}

/// Turning the relay on or off is a change of the list, so that devices hear
/// of it.
#[test]
fn a_list_with_the_relay_on_says_something_else() {
    let list = full(3, &["192.168.1.20:4710"]);
    assert!(!list.says_what(&list.clone().relayed()));
    assert!(list.clone().relayed().for_code().has_relay());
    assert!(!list.for_code().has_relay());
}

/// The external address leads to the computer from anywhere, so it stays. The
/// last local ones go first.
#[test]
fn a_code_leaves_out_the_last_local_addresses() {
    let long = |at: usize| format!("{}.{}.com:4710", "a".repeat(60), at.to_string().repeat(60));
    let hosts: Vec<String> = (1..=4).map(long).collect();
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    let list = full(3, &hosts);
    let shown = list.for_code();
    assert_eq!(shown.external(), list.external());
    assert_eq!(shown.local(), &list.local()[..2]);
    assert_eq!((shown.number(), shown.is_full()), (3, false));
    assert_eq!(shown.name(), "Ana's Mac");
    let bytes: usize = shown.addresses().map(|(_, address)| address.packed_len()).sum();
    assert!(bytes <= CODE_ADDRESSES);
}

/// The person sees which computer a code names.
#[test]
fn a_code_keeps_a_long_name() {
    let list =
        AddressList::of_computer(3, "M".repeat(255), None, vec![address("10.0.0.2:1")], false);
    let list = list.unwrap();
    assert_eq!(list.for_code(), list);
}

/// A list keeps its parts through a code.
fn keeps(list: AddressList) {
    let bytes = pack(|out| list.pack(out)).unwrap();
    assert_eq!(read(bytes.as_bytes()).unwrap(), list);
}

coven_foundation::test_cases! {
    test;
    keeps;
    a_code_keeps_a_full_list(full(u64::MAX, &["192.168.1.20:4710", "[fd00::20]:4710"]));
    a_code_keeps_a_list_with_no_local_address(full(1, &[]));
    a_code_keeps_a_part_of_a_list(AddressList {
        external: None, ..incomplete(&full(1, &["mac:1"]))
    });
    a_code_keeps_the_relays_mark(full(1, &["10.0.0.2:1"]).relayed());
}

/// `json` is no list of a computer.
fn is_refused(json: &str) {
    assert!(serde_json::from_str::<AddressList>(json).is_err(), "{json} was read as a list");
}

coven_foundation::test_cases! {
    test;
    is_refused;
    a_list_without_an_address_is_refused(
        r#"{"number":1,"full":true,"name":"Mac","external":null,"local":[],"relay":true}"#);
    a_full_list_without_a_name_is_refused(
        r#"{"number":1,"full":true,"name":null,"external":null,"local":["10.0.0.2:1"],"relay":false}"#);
    a_list_with_an_empty_name_is_refused(
        r#"{"number":1,"full":true,"name":" ","external":null,"local":["10.0.0.2:1"],"relay":false}"#);
    a_list_with_one_devices_address_is_refused(
        r#"{"number":1,"full":true,"name":"Mac","external":null,"local":["[fe80::1%4]:1"],"relay":false}"#);
    a_list_with_an_unknown_field_is_refused(
        r#"{"number":1,"full":true,"name":"Mac","external":null,"local":["10.0.0.2:1"],"relay":false,"more":1}"#);
}

#[test]
fn a_list_with_too_many_local_addresses_is_refused() {
    let list = |count| {
        AddressList::of_computer(1, "Mac".into(), None, vec![address("10.0.0.2:1"); count], false)
    };
    assert!(list(MOST_LOCAL).is_ok());
    assert!(matches!(list(MOST_LOCAL + 1), Err(InvalidList::TooMany)));
}

/// A code whose list `damage` changed is no code.
fn damaged_is_refused(damage: fn(&mut Vec<u8>)) {
    let packed = pack(|out| full(1, &["10.0.0.2:1"]).pack(out)).unwrap();
    let mut bytes = packed.as_bytes().to_vec();
    damage(&mut bytes);
    assert_eq!(read(&bytes).unwrap_err().failure(), StorageFailure::Encoding);
}

coven_foundation::test_cases! {
    test;
    damaged_is_refused;
    a_list_that_is_cut_short_is_refused(|bytes| bytes.truncate(bytes.len() - 1));
    a_list_neither_full_nor_incomplete_is_refused(|bytes| bytes[8] = 2);
    a_list_whose_relay_is_neither_on_nor_off_is_refused(|bytes| *bytes.last_mut().unwrap() = 2);
}
