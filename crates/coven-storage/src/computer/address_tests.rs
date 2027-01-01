use super::*;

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

#[test]
fn a_code_with_a_malformed_address_is_refused() {
    for bytes in [&[IPV4, 10, 0, 0, 1, 0, 0][..], &[9, 10, 0, 0, 1, 1, 1], &[IPV4, 10]] {
        let mut input = FieldReader::new(bytes).unwrap();
        let error = ComputerAddress::unpack(&mut input).unwrap_err();
        assert_eq!(error.failure(), StorageFailure::Encoding);
    }
}

fn serving(text: &str) -> ServingAddress {
    text.parse().unwrap()
}

/// `given` needs no port: the computer's own, 4710 here, is then its port.
fn reaches(given: &str, reached: &str) {
    assert_eq!(serving(given).at(4710), address(reached));
    assert_eq!(serving(&serving(given).to_string()), serving(given));
}

coven_foundation::test_cases! {
    test;
    reaches;
    an_ipv4_address_without_a_port("192.168.1.20", "192.168.1.20:4710");
    an_ipv6_address_without_a_port("fd00::20", "[fd00::20]:4710");
    an_ipv6_address_in_brackets_without_a_port("[fd00::20]", "[fd00::20]:4710");
    a_host_name_without_a_port("mac.example.com", "mac.example.com:4710");
    a_host_name_with_a_port("mac.example.com:81", "mac.example.com:81");
    an_ipv6_address_with_a_port("[fd00::20]:81", "[fd00::20]:81");
}

fn is_no_address_to_serve_at(text: &str) {
    assert!(text.parse::<ServingAddress>().is_err(), "{text:?} was read as an address");
}

coven_foundation::test_cases! {
    test;
    is_no_address_to_serve_at;
    an_empty_text_is_refused("");
    the_port_zero_is_refused("192.168.1.20:0");
    a_name_with_a_space_is_refused("ana's mac");
    an_address_with_an_interface_is_refused("fe80::20%4");
    an_address_with_an_interface_and_a_port_is_refused("[fe80::20%4]:4710");
}

/// An address that each link has for itself is found with the interface that
/// leads to it, which other devices don't have.
#[test]
fn a_link_local_address_keeps_its_interface() {
    let found = address("[fe80::20%4]:4710");
    assert_eq!(found.to_string(), "[fe80::20%4]:4710");
    assert_eq!(found.socket().unwrap().to_string(), "[fe80::20%4]:4710");
    assert!(!found.is_shareable() && address("[fe80::20]:4710").is_shareable());
}
