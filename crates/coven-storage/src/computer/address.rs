//! Where a computer that keeps a store can be reached (§20.2): an address
//! routes a connection, and the computer's key alone says whom it reached.

use crate::{StorageError, StorageFailure};
use coven_format::code_fields::{FieldReader, FieldWriter};
use coven_format::Error as FieldError;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::str::FromStr;

/// The longest name DNS has.
const LONGEST_NAME: usize = 253;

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
    /// The interface of this device that leads to an IPv6 address which each
    /// link has for itself, `fe80::20%4`, and 0 for any other. It means
    /// something on this device alone, so no address list has one.
    interface: u32,
}

/// An address of this computer as the app gives it: a host, and its port where
/// that isn't the one the computer listens on. Written `192.168.1.20`,
/// `fd00::20`, `mac.example.com:4711` or `[fd00::20]:4711`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ServingAddress {
    host: Host,
    port: Option<u16>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Host {
    Ip(IpAddr),
    Name(String),
}

impl Host {
    /// Read a host name, or an IP address as it is written beside no port.
    fn read(text: &str) -> Option<Self> {
        match text.parse::<IpAddr>() {
            Ok(ip) => Some(Self::Ip(ip)),
            Err(_) => checked_name(text).map(Self::Name),
        }
    }
}

/// Text that is no address of a computer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is no address of a computer, such as 192.168.1.20:4710 or mac.example.com:4710")]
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

    /// The address to connect to, where no name has to be looked up.
    pub(super) fn socket(&self) -> Option<SocketAddr> {
        match self.host {
            Host::Ip(IpAddr::V6(ip)) => {
                Some(SocketAddrV6::new(ip, self.port, 0, self.interface).into())
            }
            Host::Ip(ip) => Some(SocketAddr::new(ip, self.port)),
            Host::Name(_) => None,
        }
    }

    /// Whether other devices can use the address too.
    pub(super) fn is_shareable(&self) -> bool {
        self.interface == 0
    }

    pub(super) fn packed_len(&self) -> usize {
        1 + 2
            + match &self.host {
                Host::Ip(IpAddr::V4(_)) => 4,
                Host::Ip(IpAddr::V6(_)) => 16,
                Host::Name(name) => 4 + name.len(),
            }
    }

    pub(super) fn pack(&self, out: &mut FieldWriter) -> Result<(), FieldError> {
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

    pub(super) fn unpack(input: &mut FieldReader<'_>) -> Result<Self, StorageError> {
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
        let address = Self { host, port, interface: 0 };
        let written = address.to_string();
        if written.parse().as_ref() != Ok(&address) {
            return Err(StorageFailure::Encoding.with_source(InvalidAddress(written)));
        }
        Ok(address)
    }
}

impl ServingAddress {
    /// The address, with the port `listening` where the app gave none.
    pub(super) fn at(self, listening: u16) -> ComputerAddress {
        ComputerAddress { host: self.host, port: self.port.unwrap_or(listening), interface: 0 }
    }
}

impl From<IpAddr> for ServingAddress {
    fn from(ip: IpAddr) -> Self {
        Self { host: Host::Ip(ip), port: None }
    }
}

impl FromStr for ServingAddress {
    type Err = InvalidAddress;

    fn from_str(text: &str) -> Result<Self, InvalidAddress> {
        let bare = text.strip_prefix('[').and_then(|text| text.strip_suffix(']')).unwrap_or(text);
        if let Some(host) = Host::read(bare) {
            return Ok(Self { host, port: None });
        }
        let address: ComputerAddress = text.parse()?;
        if !address.is_shareable() {
            return Err(InvalidAddress(text.to_owned()));
        }
        Ok(Self { host: address.host, port: Some(address.port) })
    }
}

impl fmt::Display for ServingAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.host, self.port) {
            (host, Some(port)) => ComputerAddress { host: host.clone(), port, interface: 0 }.fmt(f),
            (Host::Ip(ip), None) => ip.fmt(f),
            (Host::Name(name), None) => f.write_str(name),
        }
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
        let interface = match address {
            SocketAddr::V6(address) => address.scope_id(),
            SocketAddr::V4(_) => 0,
        };
        Self { host: Host::Ip(address.ip()), port: address.port(), interface }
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
                    interface: 0,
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
        match (self.socket(), &self.host) {
            (Some(address), _) => address.fmt(f),
            (None, Host::Name(name)) => write!(f, "{name}:{}", self.port),
            (None, Host::Ip(ip)) => write!(f, "{ip}:{}", self.port),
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
