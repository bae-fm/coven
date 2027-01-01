use super::*;
use coven_format::code_fields::pack;

fn address(text: &str) -> ComputerAddress {
    text.parse().unwrap()
}

#[test]
fn an_address_is_a_host_and_a_port() {
    for text in ["192.168.1.20:4710", "[fd00::20]:4710", "mac.example.com:4710", "anas-mac:1"] {
        assert_eq!(address(text).to_string(), text);
    }
    assert_eq!(address("Mac.Example.com:4710"), address("mac.example.com:4710"));
    assert_eq!(address("[fd00::20]:4710").host(), "fd00::20");
    for text in [
        "",
        "192.168.1.20",
        "192.168.1.20:0",
        "mac.example.com",
        ":4710",
        "mac:65536",
        "ana's mac:4710",
        "mac..com:4710",
        "https://mac.example.com:4710",
    ] {
        assert!(text.parse::<ComputerAddress>().is_err(), "{text:?} was read as an address");
    }
}

/// A code has room for its first addresses, and the computer tells a device
/// the rest once it connects.
#[test]
fn a_code_carries_the_addresses_that_fit() {
    let read = |addresses: &[ComputerAddress]| {
        let bytes = pack(|out| ComputerAddress::pack_all(addresses, out)).unwrap();
        let mut input = FieldReader::new(bytes.as_bytes()).unwrap();
        let read = ComputerAddress::unpack_all(&mut input).unwrap();
        input.finish().unwrap();
        (read, bytes.as_bytes().len())
    };
    let few = [address("192.168.1.20:4710"), address("[fd00::20]:4710"), address("mac.net:4710")];
    assert_eq!(read(&few), (few.to_vec(), 1 + 7 + 19 + 14));
    let long = address(&format!("{}.com:4710", vec!["a".repeat(60); 3].join(".")));
    let many = [long.clone(), few[0].clone(), long.clone(), few[1].clone()];
    let (kept, length) = read(&many);
    assert_eq!(kept, many[..2]);
    assert!(length <= 1 + CODE_ADDRESSES);
}

#[test]
fn a_code_with_a_malformed_address_is_refused() {
    for bytes in [&[1, IPV4, 10, 0, 0, 1, 0, 0][..], &[1, 9, 10, 0, 0, 1, 1, 1], &[1, IPV4, 10]] {
        let mut input = FieldReader::new(bytes).unwrap();
        let error = ComputerAddress::unpack_all(&mut input).unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Encoding);
    }
}
