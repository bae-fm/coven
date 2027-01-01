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
mod client;
mod dialer;
mod link;
mod server;
mod tls;
mod wire;

pub use access::{
    CodeStanding, ComputerAccess, ComputerStop, ComputerStopKind, HistoryRead, Introduction,
    ObjectChange, Standing,
};
pub use address::{ComputerAddress, InvalidAddress};
pub(crate) use client::ComputerClient;
pub use dialer::{ByteStream, ComputerDialer, DialError, TcpDialer};
pub use server::{ComputerServer, NotServing, Serving, ServingOptions};
pub(crate) use wire::ComputerAnswer;
