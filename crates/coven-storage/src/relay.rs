//! A relay between a device and the computer that keeps its store (§20.2,
//! format.md D16), for when no address of the computer answers.
//!
//! Each side opens a WebSocket to the relay over HTTPS, whose certificate the
//! platform's verifier checks. Inside, a device's stream carries the same TLS
//! that a direct connection carries, from end to end: the relay moves bytes
//! that it can't read.

mod agreements;
mod computer;
mod dialer;
mod lane;
mod messages;
mod phone;
mod socket;
#[cfg(any(test, feature = "test-utils"))]
mod test_phones;
#[cfg(any(test, feature = "test-utils"))]
mod test_relay;
mod vouch;
mod vouching_key;

pub(crate) use agreements::Agreements;
pub use computer::{RelayServing, RelayStatus, ServedRelay};
pub(crate) use computer::{RelaySocket, Switch};
pub(crate) use dialer::{NotThrough, RelayDialer};
pub use dialer::{RelayHeld, RelayLimit};
pub(crate) use lane::RelayedStream;
pub(crate) use messages::PhoneAsks;
pub use messages::{InvalidPhoneId, PhoneId, PhonePlatform};
pub(crate) use phone::{Gave, GivesPhone, Phone, Tried};
#[cfg(any(test, feature = "test-utils"))]
pub use test_phones::{TestKey, TestKeyAnswers};
#[cfg(any(test, feature = "test-utils"))]
pub use test_relay::{RelayAnswers, TestRelay};
pub use vouch::{RelayVouch, SavedVouch, VouchLimit, VouchRecord, VouchStatus, Vouching};
pub use vouching_key::{
    Attestation, LentKey, VouchingKey, VouchingKeyError, VouchingKeyState, VouchingRefusal,
};

use crate::computer::ByteStream;
use coven_crypto::ComputerKey;
use std::fmt;
use std::sync::Arc;

/// The domain name of a relay, in lowercase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelayName(String);

/// Text that is no relay's domain name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a relay's name is a domain name, with no scheme, port or path")]
pub struct InvalidRelayName;

impl RelayName {
    /// The name as the relay signs and checks it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RelayName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::str::FromStr for RelayName {
    type Err = InvalidRelayName;

    fn from_str(text: &str) -> Result<Self, InvalidRelayName> {
        let name = text.to_ascii_lowercase();
        let label = |label: &str| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        };
        let domain = name.len() <= 253
            && name.contains('.')
            && name.split('.').all(label)
            // The last part of an IPv4 address is a number.
            && name.rsplit('.').next().is_some_and(|last| last.parse::<u32>().is_err());
        domain.then_some(Self(name)).ok_or(InvalidRelayName)
    }
}

/// Why a WebSocket to the relay didn't open.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct RelayUnreachable(Box<dyn std::error::Error + Send + Sync>);

impl RelayUnreachable {
    /// The relay can't be reached because of `cause`.
    pub fn new(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(cause.into())
    }
}

/// Opens WebSockets to relays. Tests put a relay in this process behind it.
#[async_trait::async_trait]
pub trait RelayConnector: Send + Sync {
    /// Open a WebSocket to `path` of the relay called `relay`, and give its
    /// bytes once its handshake is done. Dropping the call ends the attempt.
    async fn open(
        &self,
        relay: &RelayName,
        path: &str,
    ) -> Result<Box<dyn ByteStream>, RelayUnreachable>;
}

/// A relay that the app names. Coven names none of its own, and reaches none
/// that the app didn't give it.
#[derive(Clone)]
pub struct Relay {
    name: RelayName,
    connector: Arc<dyn RelayConnector>,
}

impl fmt::Debug for Relay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Relay").field(&self.name.as_str()).finish()
    }
}

impl Relay {
    /// The relay called `name`, reached over HTTPS, with its certificate
    /// checked as each other server's is.
    pub fn named(name: RelayName) -> Self {
        Self { name, connector: Arc::new(crate::providers::HttpsRelays::new()) }
    }

    /// The relay called `name`, reached through `connector`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn through(name: RelayName, connector: Arc<dyn RelayConnector>) -> Self {
        Self { name, connector }
    }

    /// The relay's domain name.
    pub fn name(&self) -> &RelayName {
        &self.name
    }

    async fn open(&self, path: &str) -> Result<Box<dyn ByteStream>, RelayUnreachable> {
        self.connector.open(&self.name, path).await
    }
}

/// The path at which the computer with `key`, or a device that looks for it,
/// opens its WebSocket.
fn path_of(side: &str, key: &ComputerKey) -> String {
    format!("/{side}/{key}")
}

/// The wait after the unanswered try number `failures`, counted from 0: a
/// second, doubled with each, up to a minute.
fn grown(failures: u32) -> std::time::Duration {
    std::time::Duration::from_secs(1 << failures.min(6)).min(LONGEST_WAIT)
}

/// The longest wait before the relay is tried again after an end that says
/// nothing about it, and the wait after too many connections.
const LONGEST_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The wait after the relay said that this side broke the protocol, which is a
/// bug of coven's, and after it refused this side for a reason that lasts.
pub(crate) const LONG_WAIT: std::time::Duration = std::time::Duration::from_secs(3600);

pub(crate) const DAY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

#[cfg(test)]
#[path = "relay_tests.rs"]
mod tests;
