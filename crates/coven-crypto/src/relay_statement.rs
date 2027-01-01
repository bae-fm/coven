//! What a computer that keeps a store signs for the relay (§20.2, format.md
//! D16): its key, over a challenge of the relay's.

use crate::{ComputerKeys, Signature};

/// The label of the bytes that prove a computer's key.
const COMPUTER: &str = "bae relay computer";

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
}

#[cfg(test)]
#[path = "relay_statement_tests.rs"]
mod tests;
