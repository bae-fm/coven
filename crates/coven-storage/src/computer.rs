//! A store that another computer keeps, over the network (§20.2, format.md
//! D15): the computer that keeps the store serves its storage folder, and a
//! device's provider sends each storage operation to it.
//!
//! The two ends prove their keys in a TLS 1.3 handshake. The device knows the
//! computer by the key in the store's location, and the computer knows the
//! device by its access key, which a statement signed by the member ties to
//! the device's id.

mod access;
mod address;
mod address_list;
mod client;
mod dialer;
pub(crate) mod kept_json;
mod link;
mod reach;
mod server;
mod tls;
mod wire;

pub use access::{
    CodeStanding, ComputerAccess, ComputerStop, ComputerStopKind, HistoryRead, Introduction,
    ObjectChange, Standing,
};
pub use address::{ComputerAddress, InvalidAddress, ServingAddress};
pub use address_list::AddressList;
pub(crate) use client::ComputerClient;
pub use dialer::{ByteStream, ComputerDialer, DialError, TcpDialer};
pub use reach::{ComputerFinder, ComputerReach, ComputerRoute, FoundAddresses, ReachView};
pub(crate) use server::saved_addresses;
pub use server::{ComputerServer, NotServing, Serving, ServingOptions};
#[cfg(test)]
pub(crate) use tls::ComputerTls;
pub(crate) use wire::ComputerAnswer;
