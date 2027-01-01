//! How a device opens a byte stream to a computer.

use super::ComputerAddress;
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

/// A two-way stream of bytes between a device and a computer. What it carries
/// is encrypted and authenticated above it.
pub trait ByteStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> ByteStream for S {}

/// Why no stream to an address opened.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
    /// No IP address was found for the address's name. A device with no
    /// network finds none, so this doesn't say whether it has one.
    #[error("no IP address was found for the name")]
    Lookup(#[source] io::Error),
    /// The connection failed.
    #[error(transparent)]
    Connect(#[from] io::Error),
}

/// Opens streams to the addresses of a computer that keeps a store.
#[async_trait::async_trait]
pub trait ComputerDialer: Send + Sync {
    /// Open a stream to `address`. Dropping the call ends the attempt.
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError>;
}

/// Opens TCP connections.
pub struct TcpDialer;

#[async_trait::async_trait]
impl ComputerDialer for TcpDialer {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let found = match address.socket() {
            Some(address) => vec![address],
            None => {
                let found = tokio::net::lookup_host((address.host(), address.port())).await;
                found.map_err(DialError::Lookup)?.collect()
            }
        };
        let stream = TcpStream::connect(&found[..]).await?;
        stream.set_nodelay(true)?;
        Ok(Box::new(stream))
    }
}
