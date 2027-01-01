//! What each side signs for the relay (§20.2, format.md D16), over a challenge
//! of the relay's: the computer that keeps a store its key and its agreement to
//! a phone, and a phone its enrollment and its requests.

use crate::{ComputerKeys, Signature};

/// The label of the bytes that prove a computer's key.
const COMPUTER: &str = "bae relay computer";

/// The label of the bytes by which a computer agrees to a phone.
const AGREEMENT: &str = "bae relay agreement";

/// The label of the bytes that a phone's hardware attests its key over.
const ENROLLMENT: &str = "bae relay enrollment";

/// The label of the bytes of an enrolled phone's request.
const REQUEST: &str = "bae relay request";

/// The bytes that a side signs for the relay called `relay`: the label, a zero
/// byte, the name after its length, and the fields. The label keeps the
/// signature from being valid for a member's device, and the name keeps
/// another server from passing a challenge on.
fn signed(label: &str, relay: &str, fields: &[&[u8]]) -> Vec<u8> {
    let mut bytes = Vec::from(label.as_bytes());
    bytes.push(0);
    bytes.push(u8::try_from(relay.len()).expect("a domain name has at most 253 bytes"));
    bytes.extend_from_slice(relay.as_bytes());
    for field in fields {
        bytes.extend_from_slice(field);
    }
    bytes
}

impl ComputerKeys {
    /// Prove this key to the relay called `relay`, which sent `challenge`.
    pub fn relay_proof(&self, relay: &str, challenge: &[u8; 32]) -> Signature {
        self.sign(&signed(COMPUTER, relay, &[challenge]))
    }

    /// Agree that `phone`, an enrolled key's id, vouches for this computer at the
    /// relay called `relay`, which sent `challenge`.
    pub fn relay_agreement(
        &self,
        relay: &str,
        challenge: &[u8; 32],
        phone: &[u8; 32],
    ) -> Signature {
        self.sign(&signed(AGREEMENT, relay, &[challenge, phone]))
    }
}

/// The bytes over which a phone's hardware attests a key, to enroll it at the
/// relay called `relay`, which sent `challenge`.
pub fn relay_enrollment(relay: &str, challenge: &[u8; 32]) -> Vec<u8> {
    signed(ENROLLMENT, relay, &[challenge])
}

/// The bytes that an enrolled phone signs to ask the relay called `relay`, which
/// sent `challenge`, for what `request` says.
pub fn relay_request(relay: &str, challenge: &[u8; 32], request: &[u8]) -> Vec<u8> {
    signed(REQUEST, relay, &[challenge, request])
}

#[cfg(test)]
#[path = "relay_statement_tests.rs"]
mod tests;
