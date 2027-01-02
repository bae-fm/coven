//! Where a storage service answers (§20.11).

use serde::{Deserialize, Serialize};
use std::fmt;

/// The address of a storage service: `https://` with a host and, where it isn't
/// the usual one, a port. `http://` counts on this device's own loopback
/// address, where a service runs for tests.
///
/// One service has one spelling: each signature that a device sends names it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServiceAddress(String);

/// A text that is no address of a storage service.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is no address of a storage service")]
pub struct InvalidServiceAddress(String);

impl ServiceAddress {
    /// Read an address in its one spelling.
    pub fn new(text: &str) -> Result<Self, InvalidServiceAddress> {
        let one_spelling = url::Url::parse(text).is_ok_and(|url| {
            let secure = match url.scheme() {
                "https" => true,
                "http" => url.host_str() == Some("127.0.0.1"),
                _ => false,
            };
            // A URL's origin is its scheme, host and port alone, in one spelling.
            secure && url.origin().ascii_serialization() == text
        });
        if one_spelling {
            Ok(Self(text.to_owned()))
        } else {
            Err(InvalidServiceAddress(text.to_owned()))
        }
    }

    /// The address as its text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ServiceAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for ServiceAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ServiceAddress({})", self.0)
    }
}

impl TryFrom<String> for ServiceAddress {
    type Error = InvalidServiceAddress;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(&text)
    }
}

impl From<ServiceAddress> for String {
    fn from(address: ServiceAddress) -> Self {
        address.0
    }
}

#[cfg(test)]
#[path = "service_address_tests.rs"]
mod tests;
