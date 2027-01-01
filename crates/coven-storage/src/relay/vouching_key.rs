//! The key with which a phone vouches at a relay (§20.2), which the app keeps in
//! the phone's hardware.

use super::messages::{PhoneId, PhonePlatform};

/// The phone's key for a relay, which the app keeps. One key serves each store on
/// the phone, and coven's own records are for one store each. So the app also
/// keeps how far the key came at the relay.
#[async_trait::async_trait]
pub trait VouchingKey: Send + Sync {
    /// Lend the key, once no other store has it: the relay refuses a request of an
    /// iPhone whose count isn't higher than the last one's. Dropping what this
    /// returns gives the key back.
    async fn lend(&self) -> Box<dyn LentKey>;

    /// Resolves once the app has put [`VouchingKeyState::NotEnrolled`] in the place
    /// of a lasting refusal, as after an update of the app. Coven tries a refused
    /// key again at no other time.
    async fn may_try_again(&self);
}

/// The phone's key while one store has it.
#[async_trait::async_trait]
pub trait LentKey: Send {
    /// How far the key came at the relay, as [`Self::keep`] kept it last.
    fn state(&self) -> VouchingKeyState;

    /// Keep `state` for each store on the phone, also over a restart, before this
    /// returns.
    async fn keep(&mut self, state: VouchingKeyState) -> Result<(), VouchingKeyError>;

    /// Attest a key that the relay hasn't enrolled, over `bytes`: App Attest's
    /// `clientDataHash` and Android's attestation challenge are their SHA-256. The
    /// app makes the key before or in this call.
    async fn attest(&mut self, bytes: &[u8]) -> Result<Attestation, VouchingKeyError>;

    /// Sign `bytes` with the enrolled key. An iPhone gives the assertion object,
    /// over their SHA-256, and an Android phone ECDSA with SHA-256 in DER.
    async fn sign(&mut self, bytes: &[u8]) -> Result<Vec<u8>, VouchingKeyError>;
}

/// A key and the proof of the phone's hardware that it made it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    /// The key's id: the SHA-256 of its 65-byte uncompressed point.
    pub phone: PhoneId,
    /// Who made the phone's system.
    pub platform: PhonePlatform,
    /// App Attest's attestation object, or the Android key's chain of
    /// certificates, from its own to Google's root, each in DER after its length
    /// as two bytes, the high one first.
    pub bytes: Vec<u8>,
}

/// How far the phone's key came at the relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VouchingKeyState {
    /// The relay has none of the phone's keys. The next try attests one.
    NotEnrolled,
    /// Coven sent the key's attestation and has no answer yet. The next try asks
    /// the relay whether it has the key.
    Sent(PhoneId),
    /// The relay has the key.
    Enrolled(PhoneId),
    /// The relay refuses the phone for good.
    Refused(VouchingRefusal),
}

/// Why a phone can't vouch until something about the phone or the app changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VouchingRefusal {
    /// The phone can't attest a key, or the relay takes no attestation of this
    /// app on this phone: a development build, a phone that is unlocked, or a
    /// platform that the relay has off.
    CannotAttest,
    /// The maker of the phone's system revoked the certificate of its keys.
    Revoked,
}

/// Why the app's key gave no answer.
#[derive(Debug, thiserror::Error)]
pub enum VouchingKeyError {
    /// The phone or its maker's service doesn't answer now.
    #[error("the phone's key gives no answer now")]
    NoAnswer(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The phone has lost the key. Coven enrolls another one.
    #[error("the phone has lost its key")]
    KeyGone,
    /// This phone can't attest a key.
    #[error("the phone can't attest a key")]
    CannotAttest,
}
