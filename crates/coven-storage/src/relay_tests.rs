use super::*;

#[test]
fn a_relays_name_is_a_domain_name_in_lowercase() {
    let name: RelayName = "Relay.Example.COM".parse().unwrap();
    assert_eq!(name.as_str(), "relay.example.com");
    assert!("relay.xn--p1ai".parse::<RelayName>().is_ok());
}

/// What is no domain name is refused before anything is asked of it: an address
/// with a scheme, a port or a path, an IP address, and one label.
fn is_no_relays_name(text: &str) {
    assert_eq!(text.parse::<RelayName>(), Err(InvalidRelayName));
}

coven_foundation::test_cases! {
    test;
    is_no_relays_name;
    a_url_is_no_relays_name("https://relay.example.com");
    a_name_with_a_port_is_no_relays_name("relay.example.com:443");
    a_name_with_a_path_is_no_relays_name("relay.example.com/device");
    an_ipv4_address_is_no_relays_name("10.0.0.2");
    an_ipv6_address_is_no_relays_name("[fd12::1]");
    one_label_is_no_relays_name("localhost");
    an_empty_label_is_no_relays_name("relay..example.com");
    nothing_is_no_relays_name("");
}
