//! Where a computer that keeps a store can be reached (§20.2): an address
//! routes a connection, and the computer's key alone says whom it reached.

use crate::{StorageError, StorageFailure};
use coven_format::code_fields::{FieldReader, FieldWriter};
use coven_format::Error as FieldError;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;

/// The longest name DNS has.
const LONGEST_NAME: usize = 253;

/// The most bytes a code gives the addresses of the computer that keeps the
/// store (format.md D13).
const CODE_ADDRESSES: usize = 320;

const IPV4: u8 = 0;
const IPV6: u8 = 1;
const NAME: u8 = 2;

/// A host and a port at which a computer that keeps a store can be reached.
/// Written `192.168.1.20:4710`, `[fd00::20]:4710` or `mac.example.com:4710`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ComputerAddress {
    host: Host,
    port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Host {
    Ip(IpAddr),
    Name(String),
}

/// Text that is no address of a computer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not a host and a port, such as 192.168.1.20:4710 or mac.example.com:4710")]
pub struct InvalidAddress(String);

impl ComputerAddress {
    /// The host, as `tokio::net::TcpStream::connect` takes it.
    pub fn host(&self) -> String {
        match &self.host {
            Host::Ip(ip) => ip.to_string(),
            Host::Name(name) => name.clone(),
        }
    }

    /// The port.
    pub fn port(&self) -> u16 {
        self.port
    }

    fn packed_len(&self) -> usize {
        1 + 2
            + match &self.host {
                Host::Ip(IpAddr::V4(_)) => 4,
                Host::Ip(IpAddr::V6(_)) => 16,
                Host::Name(name) => 4 + name.len(),
            }
    }

    fn pack(&self, out: &mut FieldWriter) -> Result<(), FieldError> {
        match &self.host {
            Host::Ip(IpAddr::V4(ip)) => {
                out.u8(IPV4)?;
                out.bytes(&ip.octets())?;
            }
            Host::Ip(IpAddr::V6(ip)) => {
                out.u8(IPV6)?;
                out.bytes(&ip.octets())?;
            }
            Host::Name(name) => {
                out.u8(NAME)?;
                out.text(name)?;
            }
        }
        out.u16(self.port)
    }

    fn unpack(input: &mut FieldReader<'_>) -> Result<Self, StorageError> {
        let host = match input.u8()? {
            IPV4 => Host::Ip(Ipv4Addr::from(input.bytes::<4>()?).into()),
            IPV6 => Host::Ip(Ipv6Addr::from(input.bytes::<16>()?).into()),
            NAME => Host::Name(input.text("computer's address")?),
            tag => return Err(FieldError::UnknownTag { field: "computer's address", tag }.into()),
        };
        let port = input.u16()?;
        if port == 0 {
            return Err(StorageFailure::Encoding.with_source("a computer's address has no port"));
        }
        // A name is in the one spelling coven writes, and no IP address.
        let address = Self { host, port };
        let written = address.to_string();
        if written.parse().as_ref() != Ok(&address) {
            return Err(StorageFailure::Encoding.with_source(InvalidAddress(written)));
        }
        Ok(address)
    }

    /// Pack as many of `addresses`, in their order, as a code has room for.
    /// A code that names a few of them still reaches the computer, which
    /// then tells the device the rest.
    pub(crate) fn pack_all(addresses: &[Self], out: &mut FieldWriter) -> Result<(), FieldError> {
        let mut left = CODE_ADDRESSES;
        let packed: Vec<&Self> = addresses
            .iter()
            .take(usize::from(u8::MAX))
            .take_while(|address| {
                let fits = address.packed_len() <= left;
                left = left.saturating_sub(address.packed_len());
                fits
            })
            .collect();
        out.u8(packed.len() as u8)?;
        packed.into_iter().try_for_each(|address| address.pack(out))
    }

    /// Read the addresses packed by [`Self::pack_all`].
    pub(crate) fn unpack_all(input: &mut FieldReader<'_>) -> Result<Vec<Self>, StorageError> {
        (0..input.u8()?).map(|_| Self::unpack(input)).collect()
    }
}

/// `name` in the one spelling coven writes, if DNS could have it: labels of
/// letters, digits and hyphens between dots, in lowercase.
fn checked_name(name: &str) -> Option<String> {
    let label = |label: &str| {
        !label.is_empty()
            && label.len() <= 63
            && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    };
    (name.len() <= LONGEST_NAME && name.split('.').all(label)).then(|| name.to_ascii_lowercase())
}

impl From<SocketAddr> for ComputerAddress {
    fn from(address: SocketAddr) -> Self {
        Self { host: Host::Ip(address.ip()), port: address.port() }
    }
}

impl FromStr for ComputerAddress {
    type Err = InvalidAddress;

    fn from_str(text: &str) -> Result<Self, InvalidAddress> {
        let refused = || InvalidAddress(text.to_owned());
        let address = match text.parse::<SocketAddr>() {
            Ok(address) => Self::from(address),
            // Not an IP address: a name and a port.
            Err(_) => {
                let (name, port) = text.rsplit_once(':').ok_or_else(refused)?;
                Self {
                    host: Host::Name(checked_name(name).ok_or_else(refused)?),
                    port: port.parse().ok().ok_or_else(refused)?,
                }
            }
        };
        if address.port == 0 {
            return Err(refused());
        }
        Ok(address)
    }
}

impl TryFrom<String> for ComputerAddress {
    type Error = InvalidAddress;

    fn try_from(text: String) -> Result<Self, InvalidAddress> {
        text.parse()
    }
}

impl fmt::Display for ComputerAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.host {
            Host::Ip(ip) => SocketAddr::new(*ip, self.port).fmt(f),
            Host::Name(name) => write!(f, "{name}:{}", self.port),
        }
    }
}

impl From<ComputerAddress> for String {
    fn from(address: ComputerAddress) -> Self {
        address.to_string()
    }
}

#[cfg(test)]
#[path = "address_tests.rs"]
mod tests;
