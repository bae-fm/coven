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
