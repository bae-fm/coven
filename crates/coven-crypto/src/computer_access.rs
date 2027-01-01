//! What a device shows the computer that keeps its store, and what that
//! computer shows the store's history (§12.4, §13.2, §14.2; format.md D15).

use crate::{
    cipher, computer, randomness, ComputerKey, ComputerKeys, CryptoError, MemberKeys, Signature,
    SigningKey, SIGNATURE_LEN,
};
use coven_foundation::id_source::{DeviceId, InviteId, MemberId, StoreId};
use std::fmt;
use zeroize::Zeroizing;

/// The public half of a device's access pair, which its TLS connection to the
/// computer that keeps the store proves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AccessKey(SigningKey);

impl AccessKey {
    /// Read a public key, refusing invalid and weak Ed25519 points.
    pub fn from_bytes(bytes: [u8; 32]) -> Result<Self, CryptoError> {
        SigningKey::from_bytes(bytes).map(Self)
    }

    /// The Ed25519 public key's 32 bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }
}

/// The Ed25519 pair a device makes to connect to the computer that keeps its
/// store. The private half stays in the device's custody, erased on drop and
/// never printed.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct AccessKeys(Zeroizing<[u8; 32]>);

impl AccessKeys {
    /// Make a fresh pair.
    pub fn generate() -> Result<Self, CryptoError> {
        randomness::secret_bytes().map(Self)
    }

    /// The public half.
    pub fn public(&self) -> AccessKey {
        AccessKey::from_bytes(computer::public_half(&self.0))
            .expect("a private key's public half is valid")
    }

    /// The private half as a PKCS #8 document, for the TLS handshake.
    pub fn to_pkcs8(&self) -> Zeroizing<Vec<u8>> {
        computer::pkcs8(&self.0)
    }
}

impl fmt::Debug for AccessKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AccessKeys([REDACTED])")
    }
}

/// A device's statement of who connects: the member's signature on the store,
/// the computer that keeps it, the device's id and its access key.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccessStatement {
    /// The member whose device connects.
    pub member: MemberId,
    /// The device that connects.
    pub device: DeviceId,
    /// The member's public signing key.
    #[serde(with = "hex_key")]
    pub signing: SigningKey,
    #[serde(with = "hex_signature")]
    signature: Signature,
}

impl AccessStatement {
    /// Sign the statement with the member's pair.
    pub fn sign(
        member: MemberId,
        keys: &MemberKeys,
        store: StoreId,
        computer: &ComputerKey,
        device: DeviceId,
        access: &AccessKey,
    ) -> Self {
        let signature = keys.sign(&access_message(store, computer, member, device, access));
        Self { member, device, signing: keys.public_keys().signing, signature }
    }

    /// Check the signature for a connection that proved `access`.
    pub fn verify(
        &self,
        store: StoreId,
        computer: &ComputerKey,
        access: &AccessKey,
    ) -> Result<(), CryptoError> {
        let message = access_message(store, computer, self.member, self.device, access);
        self.signing.verify(&message, &self.signature)
    }
}

/// The statement of an invite's or a pairing's code: the signature of the
/// member who made it, which gives its holder the code's own paths and no
/// other (§13.2).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodeStatement {
    /// The invite or the pairing.
    pub invite: InviteId,
    /// The device that made the code.
    pub device: DeviceId,
    /// The member who made it.
    pub member: MemberId,
    /// The Unix second after which no first request is created.
    pub expires_at: u64,
    #[serde(with = "hex_signature")]
    signature: Signature,
}

impl CodeStatement {
    /// Sign the statement with the maker's pair.
    pub fn sign(
        keys: &MemberKeys,
        store: StoreId,
        computer: &ComputerKey,
        member: MemberId,
        device: DeviceId,
        invite: InviteId,
        expires_at: u64,
    ) -> Self {
        let message = code_message(store, computer, member, device, invite, expires_at);
        Self { invite, device, member, expires_at, signature: keys.sign(&message) }
    }

    /// The statement a code carries: its other fields are the code's own.
    pub fn from_code(
        member: MemberId,
        device: DeviceId,
        invite: InviteId,
        expires_at: u64,
        signature: Signature,
    ) -> Self {
        Self { invite, device, member, expires_at, signature }
    }

    /// The signature, which a code carries.
    pub fn signature(&self) -> &Signature {
        &self.signature
    }

    /// Check the signature against one pair that history bound to the maker.
    pub fn verify(
        &self,
        maker: &SigningKey,
        store: StoreId,
        computer: &ComputerKey,
    ) -> Result<(), CryptoError> {
        let message =
            code_message(store, computer, self.member, self.device, self.invite, self.expires_at);
        maker.verify(&message, &self.signature)
    }
}

/// The signature of the computer's private key that a device registering there
/// adds to its entry, so history records which device keeps the store (§10.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperProof(Signature);

impl KeeperProof {
    /// Prove that `device` registers on the computer that has `keys`.
    pub fn sign(keys: &ComputerKeys, store: StoreId, device: DeviceId) -> Self {
        Self(keys.sign(&keeper_message(store, device)))
    }

    /// Check the proof against the computer that history records.
    pub fn verify(
        &self,
        computer: &ComputerKey,
        store: StoreId,
        device: DeviceId,
    ) -> Result<(), CryptoError> {
        computer.verify(&keeper_message(store, device), &self.0)
    }

    /// Read a proof; [`Self::verify`] checks it.
    pub fn from_bytes(bytes: [u8; SIGNATURE_LEN]) -> Self {
        Self(Signature::from_bytes(bytes))
    }

    /// The signature's 64 bytes.
    pub fn as_bytes(&self) -> &[u8; SIGNATURE_LEN] {
        self.0.as_bytes()
    }
}

fn access_message(
    store: StoreId,
    computer: &ComputerKey,
    member: MemberId,
    device: DeviceId,
    access: &AccessKey,
) -> Vec<u8> {
    cipher::context(&[
        b"coven/computer-access/v1",
        store.0.as_bytes(),
        computer.as_bytes(),
        member.0.as_bytes(),
        &device.0.to_be_bytes(),
        access.as_bytes(),
    ])
}

fn code_message(
    store: StoreId,
    computer: &ComputerKey,
    member: MemberId,
    device: DeviceId,
    invite: InviteId,
    expires_at: u64,
) -> Vec<u8> {
    cipher::context(&[
        b"coven/computer-code/v1",
        store.0.as_bytes(),
        computer.as_bytes(),
        member.0.as_bytes(),
        &device.0.to_be_bytes(),
        invite.0.as_bytes(),
        &expires_at.to_be_bytes(),
    ])
}

fn keeper_message(store: StoreId, device: DeviceId) -> Vec<u8> {
    cipher::context(&[b"coven/computer-keeper/v1", store.0.as_bytes(), &device.0.to_be_bytes()])
}

/// Fixed-length bytes as hexadecimal digits.
fn from_hex<'de, const N: usize, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<[u8; N], D::Error> {
    let text = <String as serde::Deserialize>::deserialize(deserializer)?;
    let mut bytes = [0; N];
    hex::decode_to_slice(text, &mut bytes).map_err(serde::de::Error::custom)?;
    Ok(bytes)
}

mod hex_key {
    use super::SigningKey;
    pub(super) fn serialize<S: serde::Serializer>(
        key: &SigningKey,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex::encode(key.as_bytes()))
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<SigningKey, D::Error> {
        SigningKey::from_bytes(super::from_hex(deserializer)?).map_err(serde::de::Error::custom)
    }
}

mod hex_signature {
    use super::Signature;
    pub(super) fn serialize<S: serde::Serializer>(
        signature: &Signature,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex::encode(signature.as_bytes()))
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Signature, D::Error> {
        super::from_hex(deserializer).map(Signature::from_bytes)
    }
}

#[cfg(test)]
#[path = "computer_access_tests.rs"]
mod tests;
