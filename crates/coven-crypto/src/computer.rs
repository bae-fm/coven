//! The key pair of a computer that keeps a store's storage (§20.1).

use crate::{randomness, CryptoError, SigningKey};
use std::fmt;
use zeroize::Zeroizing;

/// The public half of the pair: the location of a store that a computer
/// keeps. Written as 64 lowercase hexadecimal digits, and in no other way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ComputerKey(SigningKey);

impl ComputerKey {
    /// Read a public key, refusing invalid and weak Ed25519 points.
    pub fn from_bytes(bytes: [u8; 32]) -> Result<Self, CryptoError> {
        SigningKey::from_bytes(bytes).map(Self)
    }

    /// The Ed25519 public key's 32 bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }
}

impl fmt::Display for ComputerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::encode(self.as_bytes()))
    }
}

impl From<ComputerKey> for String {
    fn from(key: ComputerKey) -> Self {
        key.to_string()
    }
}

impl TryFrom<String> for ComputerKey {
    type Error = CryptoError;

    #[expect(
        clippy::map_err_ignore,
        reason = "text that isn't 32 hexadecimal bytes is no key; InvalidSigningKey is all it says"
    )]
    fn try_from(text: String) -> Result<Self, CryptoError> {
        let mut bytes = [0; 32];
        hex::decode_to_slice(&text, &mut bytes).map_err(|_| CryptoError::InvalidSigningKey)?;
        let key = Self::from_bytes(bytes)?;
        if key.to_string() != text {
            return Err(CryptoError::InvalidSigningKey);
        }
        Ok(key)
    }
}

/// The Ed25519 pair of a computer that keeps a store, made once by the
/// store's setup there. The private half stays in that computer's custody,
/// erased on drop and never printed.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct ComputerKeys(Zeroizing<[u8; 32]>);

impl ComputerKeys {
    /// Make a fresh pair.
    pub fn generate() -> Result<Self, CryptoError> {
        randomness::secret_bytes().map(Self)
    }

    /// The public half.
    pub fn public(&self) -> ComputerKey {
        let public = ed25519_dalek::SigningKey::from_bytes(&self.0).verifying_key();
        ComputerKey::from_bytes(public.to_bytes()).expect("a private key's public half is valid")
    }
}

impl fmt::Debug for ComputerKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ComputerKeys([REDACTED])")
    }
}

#[cfg(test)]
#[path = "computer_tests.rs"]
mod tests;
