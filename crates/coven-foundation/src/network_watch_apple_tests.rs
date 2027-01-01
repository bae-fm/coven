use super::identity;
use core::net::Ipv4Addr;

fn named(gateway: &str, address: [u8; 4]) -> String {
    identity(vec!["en0".into()], vec![gateway.into()], vec![Ipv4Addr::from(address)])
}

/// Ana's phone goes from her Wi-Fi to her office's, on one interface.
#[test]
fn another_gateway_on_the_same_interface_is_another_network() {
    assert_ne!(named("192.168.1.1", [192, 168, 1, 30]), named("10.0.0.1", [192, 168, 1, 30]));
}

#[test]
fn another_address_of_the_device_is_another_network() {
    assert_ne!(named("192.168.1.1", [192, 168, 1, 30]), named("192.168.1.1", [192, 168, 1, 31]));
}

#[test]
fn another_interface_is_another_network() {
    let gateway = || vec!["192.168.1.1".to_owned()];
    let address = || vec![Ipv4Addr::new(192, 168, 1, 30)];
    assert_ne!(
        identity(vec!["en0".into()], gateway(), address()),
        identity(vec!["en1".into()], gateway(), address()),
    );
}

/// The system lists the same interfaces, gateways and addresses in any order.
#[test]
fn another_order_is_the_same_network() {
    let first = Ipv4Addr::new(192, 168, 1, 30);
    let second = Ipv4Addr::new(10, 0, 0, 7);
    assert_eq!(
        identity(
            vec!["en0".into(), "utun3".into()],
            vec!["192.168.1.1".into(), "fe80::1".into()],
            vec![first, second],
        ),
        identity(
            vec!["utun3".into(), "en0".into()],
            vec!["fe80::1".into(), "192.168.1.1".into()],
            vec![second, first],
        ),
    );
}
