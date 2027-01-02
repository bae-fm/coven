//! The permit by which a storage service makes a library, or changes the amount
//! of storage it has (§20.11; format.md D16).

use crate::{
    cipher, computer, randomness, CryptoError, SecretText, Signature, SigningKey, SIGNATURE_LEN,
};
use coven_foundation::id_source::StoreId;
use std::fmt;
use zeroize::Zeroizing;

/// The public half of the pair that signs a storage service's permits, which
/// the service checks them with. Written as 64 hexadecimal digits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PermitKey(SigningKey);

impl PermitKey {
    /// Read the key from its hexadecimal digits, refusing invalid and weak
    /// Ed25519 points.
    pub fn parse(text: &str) -> Result<Self, CryptoError> {
        SigningKey::from_bytes(crate::from_hex(text)?).map(Self)
    }
}

impl fmt::Display for PermitKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::encode(self.0.as_bytes()))
    }
}

/// The Ed25519 pair of whoever runs a storage service, which signs its
/// permits. The service has the public half alone.
#[derive(Clone)]
pub struct PermitKeys(Zeroizing<[u8; 32]>);

impl PermitKeys {
    /// Make a fresh pair.
    pub fn generate() -> Result<Self, CryptoError> {
        randomness::secret_bytes().map(Self)
    }

    /// Read the pair from the hexadecimal digits that [`Self::secret_text`]
    /// gave.
    pub fn parse(text: &SecretText) -> Result<Self, CryptoError> {
        crate::from_hex(text.as_str()).map(Zeroizing::new).map(Self)
    }

    /// The private half as 64 hexadecimal digits, for its owner to keep.
    pub fn secret_text(&self) -> SecretText {
        SecretText::new(hex::encode(*self.0))
    }

    /// The public half.
    pub fn public(&self) -> PermitKey {
        PermitKey(
            SigningKey::from_bytes(computer::public_half(&self.0))
                .expect("a private key's public half is valid"),
        )
    }
}

impl fmt::Debug for PermitKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PermitKeys([REDACTED])")
    }
}

/// How much storage a library has, and until when (§20.11).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoragePermit {
    /// The library.
    pub store: StoreId,
    /// The permit's place among the library's permits: the service takes one
    /// with a higher number than the last it took. The last one can come again,
    /// and changes nothing.
    pub number: u64,
    /// The bytes the library may store.
    pub amount: u64,
    /// The Unix second at which the amount ends. The library is closed to new
    /// files from then on.
    pub ends_at: u64,
    signature: Signature,
}

/// The bytes before the signature: the store and the three numbers.
const STATED: usize = 16 + 3 * 8;

impl StoragePermit {
    /// Sign a permit.
    pub fn sign(keys: &PermitKeys, store: StoreId, number: u64, amount: u64, ends_at: u64) -> Self {
        let message = permit_message(&stated(store, number, amount, ends_at));
        Self { store, number, amount, ends_at, signature: computer::sign(&keys.0, &message) }
    }

    /// Check that the pair with the public half `key` signed this permit.
    pub fn verify(&self, key: &PermitKey) -> Result<(), CryptoError> {
        let stated = stated(self.store, self.number, self.amount, self.ends_at);
        key.0.verify(&permit_message(&stated), &self.signature)
    }

    /// Read a permit from its text, which [`Self::verify`] then checks.
    pub fn parse(text: &str) -> Result<Self, CryptoError> {
        let bytes: [u8; STATED + SIGNATURE_LEN] = crate::from_hex(text)?;
        let (stated, signature) = bytes.split_at(STATED);
        let (store, numbers) = stated.split_at(16);
        let number =
            |at: usize| u64::from_be_bytes(numbers[at * 8..][..8].try_into().expect("eight bytes"));
        Ok(Self {
            store: StoreId(uuid::Uuid::from_slice(store).expect("sixteen bytes")),
            number: number(0),
            amount: number(1),
            ends_at: number(2),
            signature: Signature::from_bytes(signature.try_into().expect("a signature's length")),
        })
    }
}

/// The permit's text: the hexadecimal digits of its fields and its signature.
impl fmt::Display for StoragePermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stated = stated(self.store, self.number, self.amount, self.ends_at);
        f.write_str(&hex::encode(stated))?;
        f.write_str(&hex::encode(self.signature.as_bytes()))
    }
}

fn stated(store: StoreId, number: u64, amount: u64, ends_at: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(STATED);
    bytes.extend_from_slice(store.0.as_bytes());
    for value in [number, amount, ends_at] {
        bytes.extend_from_slice(&value.to_be_bytes());
    }
    bytes
}

fn permit_message(stated: &[u8]) -> Vec<u8> {
    cipher::context(&[b"coven/storage-permit/v1", stated])
}

#[cfg(test)]
#[path = "storage_permit_tests.rs"]
mod tests;
