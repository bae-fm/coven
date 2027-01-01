//! What a store keeps and shows of its phone's vouch for the computer that keeps
//! it (§20.2).

use super::messages::PhoneId;
use super::vouching_key::VouchingKey;
use crate::StorageError;
use std::sync::Arc;
use std::time::SystemTime;

/// How the phone stands with the relay as the one that vouches for the store's
/// computer (§20.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayVouch {
    /// The computer has the relay off. An earlier vouch stands until its end.
    Off,
    /// The phone asks for a vouch or a renewal.
    Asking,
    /// The phone vouches for the computer.
    Valid,
    /// The relay, the computer or the phone's key gave no answer, or the store
    /// couldn't read what it keeps of the vouch. The phone tries again after a
    /// minute, and doubles that wait up to an hour.
    Unanswered,
    /// The phone asked the relay too often in one hour.
    TooManyRequests,
    /// The phone vouches for as many computers as the relay takes of one phone,
    /// or has vouched for too many in 30 days.
    TooManyComputers,
    /// The computer doesn't know the phone's key yet: the phone has to connect to
    /// it once, such as on its own network.
    NeedsConnection,
    /// This app on this phone can't vouch.
    CannotAttest,
    /// The maker of the phone's system revoked the phone's keys.
    Revoked,
    /// A fault of coven's keeps the phone from vouching. The bug sink has it.
    Fault,
}

coven_foundation::column_names!(RelayVouch, "phone's standing as the one that vouches", {
    Off => "off",
    Asking => "asking",
    Valid => "valid",
    Unanswered => "unanswered",
    TooManyRequests => "too_many_requests",
    TooManyComputers => "too_many_computers",
    NeedsConnection => "needs_connection",
    CannotAttest => "cannot_attest",
    Revoked => "revoked",
    Fault => "fault",
});

/// The phone's vouch for the store's computer, as the store shows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VouchStatus {
    /// How the phone stands.
    pub vouch: RelayVouch,
    /// When the phone's vouch ends, while it has one. A renewal that failed
    /// leaves it as it was.
    pub until: Option<SystemTime>,
    /// When the phone tries again, where a time decides that.
    pub next: Option<SystemTime>,
}

/// What the store keeps of its phone's vouch, over restarts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SavedVouch {
    /// The id of the phone's key at the relay, once the relay has one.
    pub phone: Option<PhoneId>,
    /// When the vouch ends.
    pub until: Option<SystemTime>,
    /// Until when the relay refuses the phone, and for which of its limits.
    pub held: Option<(VouchLimit, SystemTime)>,
}

/// A limit of the relay on one phone that ends at a time of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VouchLimit {
    /// The requests in one hour.
    Requests,
    /// The computers in 30 days.
    Computers,
}

coven_foundation::column_names!(VouchLimit, "relay's limit on a phone", {
    Requests => "requests",
    Computers => "computers",
});

/// Keeps and shows an open store's vouch.
#[async_trait::async_trait]
pub trait VouchRecord: Send + Sync {
    /// What the store keeps.
    async fn saved(&self) -> Result<SavedVouch, StorageError>;
    /// Keep `saved` in the place of what was there.
    async fn save(&self, saved: SavedVouch) -> Result<(), StorageError>;
    /// How often the person asked the open store to retry now.
    fn retries(&self) -> u64;
    /// How often the phone reached a usable network.
    fn networks(&self) -> u64;
    /// Show `status` until the next one.
    fn show(&self, status: VouchStatus);
}

/// What an open store on a phone vouches with.
#[derive(Clone)]
pub struct Vouching {
    /// The phone's key, which the app keeps.
    pub key: Arc<dyn VouchingKey>,
    /// The store's record of the vouch.
    pub record: Arc<dyn VouchRecord>,
}
