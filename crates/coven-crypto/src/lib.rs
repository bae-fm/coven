//! Store keys, circle keys, member keys, cryptography and key custody (Appendix D).
//!
//! Object and file chunks authenticate their storage path, cleartext prefix and
//! coordinates. Every file has an independent key and uses its index as nonce.
//! Secret material is erased on drop and redacted in diagnostic output.

mod cipher;
mod computer;
mod computer_access;
mod confirmation_number;
mod derivation;
mod error;
mod file_key;
mod hashing;
mod keys;
mod member;
mod object_digest;
mod randomness;
#[cfg(any(test, feature = "test-utils"))]
pub use randomness::refuse_randomness;
mod s3_signing;
mod secret;
mod storage_permit;
#[cfg(not(target_arch = "wasm32"))]
mod transfer_checksum;
mod wire;

#[cfg(not(target_arch = "wasm32"))]
pub mod custody;

pub use cipher::{FILE_CHUNK_TAG_LEN, SEALED_OBJECT_CHUNK_OVERHEAD};
pub use computer::{ComputerKey, ComputerKeys};
pub use computer_access::{
    AccessKey, AccessKeys, AccessStatement, CodeStatement, Keeper, KeeperProof,
};
pub use confirmation_number::ConfirmationNumber;
pub use coven_foundation::id_source::CircleId;
pub use derivation::{DerivedKeys, EncryptionKey};
pub use error::{CryptoError, MaterialError};
pub use file_key::FileKey;
pub use hashing::{
    authorship_empty, authorship_node, build_digest, AuthorshipHasher, ContentHash, ContentHasher,
};
pub use keys::{CircleKey, InviteSecret, StoreKey, StoreKeyring};
pub use member::{
    seal_circle_key, seal_handover, seal_own_circle_key, seal_store_key, MemberIdentity,
    MemberKeys, MemberPublicKeys, SealingKey, Signature, SigningKey, KEY_BOX_HEAD_LEN,
    KEY_BOX_TAG_LEN, SIGNATURE_LEN,
};
pub use object_digest::{ObjectDigest, ObjectHasher};
pub use s3_signing::{
    s3_path_encoded, s3_query_encoded, sign_s3_link, sign_s3_request, S3Link, S3Signature,
    S3SignedRequest, S3SigningKey, UnsignableTime,
};
pub use secret::{SecretBytes, SecretText};
pub use storage_permit::{PermitKey, PermitKeys, StoragePermit};
#[cfg(not(target_arch = "wasm32"))]
pub use transfer_checksum::{ChecksumAlgorithm, ChecksumHasher};

/// The bytes that `text` spells in exactly as many hexadecimal digits.
#[expect(
    clippy::map_err_ignore,
    reason = "text that isn't these bytes' digits is malformed, which is all there is to say"
)]
fn from_hex<const N: usize>(text: &str) -> Result<[u8; N], CryptoError> {
    let mut bytes = [0; N];
    hex::decode_to_slice(text, &mut bytes).map_err(|_| CryptoError::Malformed)?;
    Ok(bytes)
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
