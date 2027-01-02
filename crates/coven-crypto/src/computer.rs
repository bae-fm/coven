//! The key pair of a computer that keeps a store's storage (§20.2).

use crate::{randomness, CryptoError, Signature, SigningKey};
use ed25519_dalek::Signer;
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

    /// Verify a signature of the computer's private key.
    pub(crate) fn verify(&self, message: &[u8], signature: &Signature) -> Result<(), CryptoError> {
        self.0.verify(message, signature)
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
        ComputerKey::from_bytes(public_half(&self.0)).expect("a private key's public half is valid")
    }

    /// Sign bytes with the private half.
    pub(crate) fn sign(&self, bytes: &[u8]) -> Signature {
        sign(&self.0, bytes)
    }

    /// The private half as a PKCS #8 document, for the TLS handshake.
    pub fn to_pkcs8(&self) -> Zeroizing<Vec<u8>> {
        pkcs8(&self.0)
    }
}

/// The signature of `bytes` by an Ed25519 private key.
pub(crate) fn sign(private: &[u8; 32], bytes: &[u8]) -> Signature {
    let signed = ed25519_dalek::SigningKey::from_bytes(private).sign(bytes);
    Signature::from_bytes(signed.to_bytes())
}

/// The public half of an Ed25519 private key.
pub(crate) fn public_half(private: &[u8; 32]) -> [u8; 32] {
    ed25519_dalek::SigningKey::from_bytes(private).verifying_key().to_bytes()
}

/// An Ed25519 private key as RFC 8410's PKCS #8 document, whose bytes before
/// the key are the same for each key.
pub(crate) fn pkcs8(private: &[u8; 32]) -> Zeroizing<Vec<u8>> {
    const HEAD: [u8; 16] = [0x30, 0x2e, 2, 1, 0, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 4, 0x22, 4, 0x20];
    let mut document = Zeroizing::new(Vec::with_capacity(HEAD.len() + private.len()));
    document.extend_from_slice(&HEAD);
    document.extend_from_slice(private);
    document
}

impl fmt::Debug for ComputerKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ComputerKeys([REDACTED])")
    }
}

#[cfg(test)]
#[path = "computer_tests.rs"]
mod tests;
