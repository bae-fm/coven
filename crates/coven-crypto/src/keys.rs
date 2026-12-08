//! Every opened key remains available by its store or circle key id (§12.2).

use std::collections::BTreeMap;
use std::fmt;

use coven_foundation::id_source::KeyId;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{derivation, randomness, wire};
use crate::{CircleId, CryptoError, DerivedKeys, EncryptionKey, MaterialError, SecretBytes};

/// A store's identified 32-byte key (§12), erased on drop.
/// Cloning supplies an independent unlocked snapshot to in-memory custody.
#[derive(Clone)]
pub struct StoreKey {
    id: KeyId,
    bytes: Zeroizing<[u8; 32]>,
}

impl StoreKey {
    /// The encoded key a box or custody holds: its id, then its 32 bytes.
    pub const ENCODED_LEN: usize = 16 + 32;

    /// Make random key material for an identity supplied by the id source.
    pub fn generate(id: KeyId) -> Result<Self, CryptoError> {
        Ok(Self { id, bytes: randomness::secret_bytes()? })
    }

    /// Import a store key opened from custody or a member's sealed copy (§12.1).
    pub fn from_bytes(id: KeyId, bytes: [u8; 32]) -> Self {
        let bytes = Zeroizing::new(bytes);
        Self { id, bytes }
    }

    /// The id named by the entry introducing this key, which the id source supplied (§12.1).
    pub fn id(&self) -> KeyId {
        self.id
    }

    /// SHA-256 of the exact key bytes, committed inside its introducing entry (§12.1).
    pub fn hash(&self) -> [u8; 32] {
        Sha256::digest(self.bytes.as_ref()).into()
    }

    /// Check the hash committed by an authorized introduction before accepting this key.
    pub fn check_hash(&self, expected: &[u8; 32]) -> Result<(), MaterialError> {
        if !bool::from(self.hash().ct_eq(expected)) {
            return Err(MaterialError::StoreKeyConflict(self.id));
        }
        Ok(())
    }

    /// Derive separate encryption and authorship keys.
    pub fn derive(&self) -> DerivedKeys {
        DerivedKeys::new(&self.bytes)
    }

    pub(crate) fn encode_into(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(self.id().0.as_bytes());
        bytes.extend_from_slice(self.bytes.as_ref());
    }

    pub(crate) fn decode(bytes: &mut &[u8]) -> Result<Self, MaterialError> {
        Ok(Self::from_encoded(&Zeroizing::new(wire::array::<{ Self::ENCODED_LEN }>(bytes)?)))
    }

    /// Read the encoding [`Self::encode_into`] writes.
    pub(crate) fn from_encoded(encoded: &[u8; Self::ENCODED_LEN]) -> Self {
        let id = KeyId(Uuid::from_bytes(std::array::from_fn(|i| encoded[i])));
        Self::from_bytes(id, std::array::from_fn(|i| encoded[16 + i]))
    }
}

impl fmt::Debug for StoreKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreKey").field("id", &self.id).finish_non_exhaustive()
    }
}

/// One circle's identified 32-byte key, introduced by creation or rotation (§12.1).
/// Cloning supplies an independent unlocked snapshot to in-memory custody.
#[derive(Clone, Debug)]
pub struct CircleKey {
    circle: CircleId,
    key: StoreKey,
}

impl CircleKey {
    /// The encoded key a box or custody holds: its circle, then its store-key
    /// encoding.
    pub const ENCODED_LEN: usize = 16 + StoreKey::ENCODED_LEN;

    /// Make a circle key using the operating system's randomness.
    pub fn generate(circle: CircleId, id: KeyId) -> Result<Self, CryptoError> {
        Ok(Self { circle, key: StoreKey::generate(id)? })
    }

    /// Import a circle key opened from custody or a member's sealed copy.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn from_bytes(circle: CircleId, id: KeyId, bytes: [u8; 32]) -> Self {
        Self { circle, key: StoreKey::from_bytes(id, bytes) }
    }

    /// The circle whose rows this key protects; file keys travel inside those rows.
    pub fn circle(&self) -> CircleId {
        self.circle
    }

    /// The id named by the entry introducing this key, which the id source supplied.
    pub fn id(&self) -> KeyId {
        self.key.id()
    }

    /// SHA-256 of the exact key bytes, committed inside its introducing entry (§12.1).
    pub fn hash(&self) -> [u8; 32] {
        self.key.hash()
    }

    /// Check the hash committed by an authorized introduction before accepting this key.
    pub fn check_hash(&self, expected: &[u8; 32]) -> Result<(), MaterialError> {
        if !bool::from(self.key.hash().ct_eq(expected)) {
            return Err(MaterialError::CircleKeyConflict { circle: self.circle, key: self.id() });
        }
        Ok(())
    }

    /// Derive separate encryption and authorship keys.
    pub fn derive(&self) -> DerivedKeys {
        self.key.derive()
    }

    pub(crate) fn encode_into(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(self.circle.0.as_bytes());
        self.key.encode_into(bytes);
    }

    pub(crate) fn decode(bytes: &mut &[u8]) -> Result<Self, MaterialError> {
        Ok(Self::from_encoded(&Zeroizing::new(wire::array::<{ Self::ENCODED_LEN }>(bytes)?)))
    }

    /// Read the encoding [`Self::encode_into`] writes.
    pub(crate) fn from_encoded(encoded: &[u8; Self::ENCODED_LEN]) -> Self {
        Self {
            circle: CircleId(Uuid::from_bytes(std::array::from_fn(|i| encoded[i]))),
            key: StoreKey::from_encoded(&Zeroizing::new(std::array::from_fn(|i| encoded[16 + i]))),
        }
    }
}

/// The first bytes of a keyring's custody encoding: its magic and version.
const KEYRING_MAGIC: &[u8] = b"CVKR\x01";

/// Every store and circle key this device has opened, including older keys (§12.2).
/// Cloning lets in-memory custody keep its copy while returning an unlocked one.
#[derive(Clone, Debug)]
pub struct StoreKeyring {
    stores: BTreeMap<KeyId, StoreKey>,
    circles: BTreeMap<(CircleId, KeyId), CircleKey>,
}

impl StoreKeyring {
    /// Start with one opened store key. A keyring always holds a store key.
    pub fn new(key: StoreKey) -> Self {
        Self { stores: BTreeMap::from([(key.id(), key)]), circles: BTreeMap::new() }
    }

    /// Keep an opened store key; a different key at the same id is an error.
    pub fn insert_store_key(&mut self, key: StoreKey) -> Result<(), MaterialError> {
        if let Some(existing) = self.stores.get(&key.id()) {
            if !bool::from(existing.bytes.as_ref().ct_eq(key.bytes.as_ref())) {
                return Err(MaterialError::StoreKeyConflict(key.id()));
            }
        } else {
            self.stores.insert(key.id(), key);
        }
        Ok(())
    }

    /// Keep an opened circle key, retaining its earlier keys too (§15.5).
    pub fn insert_circle_key(&mut self, key: CircleKey) -> Result<(), MaterialError> {
        let id = (key.circle(), key.id());
        if let Some(existing) = self.circles.get(&id) {
            if !bool::from(existing.key.bytes.as_ref().ct_eq(key.key.bytes.as_ref())) {
                return Err(MaterialError::CircleKeyConflict { circle: id.0, key: id.1 });
            }
        } else {
            self.circles.insert(id, key);
        }
        Ok(())
    }

    /// An opened store key by identity, so older writes still open (§12.2).
    pub fn store_key(&self, key: KeyId) -> Result<&StoreKey, MaterialError> {
        self.stores.get(&key).ok_or(MaterialError::UnknownStoreKey(key))
    }

    /// All held store-key identities, including keys preceding a member's join.
    pub fn store_key_ids(&self) -> impl Iterator<Item = KeyId> + '_ {
        self.stores.keys().copied()
    }

    /// All held keys for a circle, including concurrent and historical rotations.
    pub fn circle_key_ids(&self, circle: CircleId) -> impl Iterator<Item = KeyId> + '_ {
        self.circles.keys().filter_map(move |(owner, key)| (*owner == circle).then_some(*key))
    }

    /// An opened circle key by its circle and identity (§15.5).
    pub fn circle_key(&self, circle: CircleId, key: KeyId) -> Result<&CircleKey, MaterialError> {
        self.circles.get(&(circle, key)).ok_or(MaterialError::UnknownCircleKey { circle, key })
    }

    /// Encode every opened key for custody. The returned bytes remain secret.
    pub fn to_secret_bytes(&self) -> SecretBytes {
        // Allocate once: growing a secret Vec would abandon an unerased copy.
        let mut bytes = Zeroizing::new(Vec::with_capacity(
            KEYRING_MAGIC.len()
                + 8
                + self.stores.len() * StoreKey::ENCODED_LEN
                + 8
                + self.circles.len() * CircleKey::ENCODED_LEN,
        ));
        bytes.extend_from_slice(KEYRING_MAGIC);
        bytes.extend_from_slice(&(self.stores.len() as u64).to_le_bytes());
        for key in self.stores.values() {
            key.encode_into(&mut bytes);
        }
        bytes.extend_from_slice(&(self.circles.len() as u64).to_le_bytes());
        for key in self.circles.values() {
            key.encode_into(&mut bytes);
        }
        SecretBytes(bytes)
    }

    /// Decode custody bytes, rejecting malformed, duplicate or empty keyrings.
    pub fn from_secret_bytes(mut bytes: &[u8]) -> Result<Self, MaterialError> {
        wire::prefix(&mut bytes, KEYRING_MAGIC)?;
        let count = wire::number(&mut bytes)?;
        if count == 0 || count > (bytes.len() / StoreKey::ENCODED_LEN) as u64 {
            return Err(MaterialError::Encoding);
        }
        let mut stores = BTreeMap::new();
        for _ in 0..count {
            let key = StoreKey::decode(&mut bytes)?;
            if stores.insert(key.id(), key).is_some() {
                return Err(MaterialError::Encoding);
            }
        }
        let count = wire::number(&mut bytes)?;
        if count > (bytes.len() / CircleKey::ENCODED_LEN) as u64 {
            return Err(MaterialError::Encoding);
        }
        let mut circles = BTreeMap::new();
        for _ in 0..count {
            let key = CircleKey::decode(&mut bytes)?;
            if circles.insert((key.circle(), key.id()), key).is_some() {
                return Err(MaterialError::Encoding);
            }
        }
        wire::end(bytes)?;
        Ok(Self { stores, circles })
    }
}

/// The one-time invite secret lets a person ask to join, not open the store (§13.2).
pub struct InviteSecret(Zeroizing<[u8; 32]>);

impl InviteSecret {
    /// Make an invite secret using the operating system's randomness.
    pub fn generate() -> Result<Self, CryptoError> {
        Ok(Self(randomness::secret_bytes()?))
    }

    /// Import the secret carried by a scanned invite (§13.2).
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    /// Encode the secret for the invite code, keeping its allocation zeroizing.
    pub fn to_secret_bytes(&self) -> SecretBytes {
        SecretBytes::new(self.0.to_vec())
    }

    /// Derive the join request's encryption key with its own HKDF label (Appendix D).
    pub fn join_request_key(&self) -> EncryptionKey {
        EncryptionKey(derivation::derive_label(&self.0, derivation::JOIN_REQUEST))
    }
}

impl fmt::Debug for InviteSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InviteSecret([REDACTED])")
    }
}

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
