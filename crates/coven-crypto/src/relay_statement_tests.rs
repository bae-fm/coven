use super::*;

/// The label, a zero byte, the name after its length, and the fields.
#[test]
fn a_statement_names_the_relay() {
    let bytes = signed("bae relay computer", "relay.example.net", &[&[1, 2], &[3]]);
    assert_eq!(bytes, b"bae relay computer\0\x11relay.example.net\x01\x02\x03");
}

/// A proof holds for its relay and its challenge alone.
#[test]
fn a_proof_holds_for_one_relay_and_one_challenge() {
    let keys = ComputerKeys::generate().unwrap();
    let proof = keys.relay_proof("relay.example.net", &[7; 32]);
    let over = |relay, challenge: [u8; 32]| signed(COMPUTER, relay, &[&challenge]);
    keys.public().verify(&over("relay.example.net", [7; 32]), &proof).unwrap();
    assert!(keys.public().verify(&over("relay.example.org", [7; 32]), &proof).is_err());
    assert!(keys.public().verify(&over("relay.example.net", [8; 32]), &proof).is_err());
}

/// An agreement holds for its phone alone, and is no proof of the key.
#[test]
fn an_agreement_holds_for_one_phone() {
    let keys = ComputerKeys::generate().unwrap();
    let agreement = keys.relay_agreement("relay.example.net", &[7; 32], &[1; 32]);
    let over = |label, phone: [u8; 32]| signed(label, "relay.example.net", &[&[7; 32], &phone]);
    keys.public().verify(&over(AGREEMENT, [1; 32]), &agreement).unwrap();
    assert!(keys.public().verify(&over(AGREEMENT, [2; 32]), &agreement).is_err());
    assert!(keys.public().verify(&over(COMPUTER, [1; 32]), &agreement).is_err());
}

/// What a phone's hardware signs, as the relay reads it.
#[test]
fn a_phone_signs_an_enrollment_and_a_request() {
    let enrollment = relay_enrollment("relay.example.net", &[7; 32]);
    assert_eq!(
        enrollment,
        [&b"bae relay enrollment\0\x11relay.example.net"[..], &[7; 32]].concat()
    );
    let request = relay_request("relay.example.net", &[7; 32], &[49, 1]);
    let fields = [&[7; 32][..], &[49, 1]].concat();
    assert_eq!(request, [&b"bae relay request\0\x11relay.example.net"[..], &fields].concat());
}
