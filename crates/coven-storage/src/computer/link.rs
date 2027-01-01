//! One connection's frames (format.md D15): a kind, a length, and a message
//! or an object's bytes. Each read and write may be dropped while it waits
//! and goes on where it was, and one that moves no bytes for the stall window
//! ends the exchange.

use super::wire::{DATA_LIMIT, MESSAGE_LIMIT};
use crate::providers::STALL_WINDOW;
use bytes::{Buf, BufMut, BytesMut};
use coven_foundation::clock::ClockRef;
use serde::{de::DeserializeOwned, Serialize};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::Poll;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf};

const MESSAGE: u8 = 1;
const DATA: u8 = 2;

/// A frame's kind and length.
const HEAD: usize = 5;

/// One frame that arrived.
pub(super) enum Frame {
    /// A JSON message.
    Message(BytesMut),
    /// Bytes of an object.
    Data(BytesMut),
}

/// The peer sent what its half of the exchange doesn't have.
#[derive(Debug, thiserror::Error)]
#[error("the other computer broke the protocol: {0}")]
pub(super) struct BrokenProtocol(pub(super) &'static str);

impl From<BrokenProtocol> for io::Error {
    fn from(broken: BrokenProtocol) -> Self {
        Self::new(io::ErrorKind::InvalidData, broken)
    }
}

/// No bytes moved for the stall window.
fn stalled() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, crate::providers::Stalled)
}

/// Run one step that moves bytes, for at most the stall window.
async fn moving<T>(clock: &ClockRef, step: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::select! {
        biased;
        moved = step => moved,
        () = clock.deadline(STALL_WINDOW) => Err(stalled()),
    }
}

/// The frames that arrive.
pub(super) struct Incoming<S> {
    stream: ReadHalf<S>,
    clock: ClockRef,
    arrived: BytesMut,
}

impl<S: AsyncRead + AsyncWrite> Incoming<S> {
    /// The next frame, once it arrived whole. While `patient`, its first
    /// byte may take any time: the peer has nothing to say yet, or works.
    async fn frame(&mut self, patient: bool) -> io::Result<Frame> {
        loop {
            if let Some(frame) = self.arrived_frame()? {
                return Ok(frame);
            }
            let begun = !self.arrived.is_empty();
            let read = self.stream.read_buf(&mut self.arrived);
            let read =
                if patient && !begun { read.await? } else { moving(&self.clock, read).await? };
            if read == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }

    /// Take the first frame out of the bytes that arrived, if it is whole.
    /// Its length is refused before room is made for it.
    fn arrived_frame(&mut self) -> io::Result<Option<Frame>> {
        let Some(head) = self.arrived.get(..HEAD) else {
            self.arrived.reserve(HEAD);
            return Ok(None);
        };
        let kind = head[0];
        let length = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let limit = match kind {
            MESSAGE => MESSAGE_LIMIT,
            DATA => DATA_LIMIT,
            _ => return Err(BrokenProtocol("a frame of an unknown kind").into()),
        };
        if length == 0 || length > limit {
            return Err(BrokenProtocol("a frame of a length no frame has").into());
        }
        if self.arrived.len() < HEAD + length {
            self.arrived.reserve(HEAD + length - self.arrived.len());
            return Ok(None);
        }
        self.arrived.advance(HEAD);
        let body = self.arrived.split_to(length);
        Ok(Some(if kind == MESSAGE { Frame::Message(body) } else { Frame::Data(body) }))
    }

    /// The next message. While `patient`, it may take any time to begin.
    pub(super) async fn message<T: DeserializeOwned>(&mut self, patient: bool) -> io::Result<T> {
        match self.frame(patient).await? {
            Frame::Message(message) => read_message(&message),
            Frame::Data(_) => Err(BrokenProtocol("an object's bytes in place of a message").into()),
        }
    }

    /// The next frame of an exchange under way.
    pub(super) async fn next(&mut self) -> io::Result<Frame> {
        self.frame(false).await
    }

    /// Whether the connection is open and the peer has said nothing: what an
    /// idle connection is before its next exchange.
    pub(super) fn quiet(&mut self) -> bool {
        if !self.arrived.is_empty() {
            return false;
        }
        let mut byte = [0; 1];
        let mut byte = ReadBuf::new(&mut byte);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        matches!(Pin::new(&mut self.stream).poll_read(&mut context, &mut byte), Poll::Pending)
    }

    /// Discard what the peer still sends until it closes, for as long as the
    /// caller allows it. Closing a socket that has unread bytes can take back
    /// what was last written to it.
    pub(super) async fn drained(&mut self) -> io::Result<()> {
        let mut discarded = [0; 4096];
        while self.stream.read(&mut discarded).await? > 0 {}
        Ok(())
    }
}

/// Read a message's JSON.
pub(super) fn read_message<T: DeserializeOwned>(message: &[u8]) -> io::Result<T> {
    serde_json::from_slice(message)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// The frames that go out.
pub(super) struct Outgoing<S> {
    stream: WriteHalf<S>,
    clock: ClockRef,
    waiting: BytesMut,
}

impl<S: AsyncRead + AsyncWrite> Outgoing<S> {
    fn queue(&mut self, kind: u8, bytes: &[u8]) {
        self.waiting.put_u8(kind);
        self.waiting.put_u32(bytes.len() as u32);
        self.waiting.put_slice(bytes);
    }

    /// Write out each frame that waits, whole, before the next one is made.
    pub(super) async fn flush(&mut self) -> io::Result<()> {
        while !self.waiting.is_empty() {
            let written = moving(&self.clock, self.stream.write_buf(&mut self.waiting)).await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
        }
        moving(&self.clock, self.stream.flush()).await
    }

    /// Send a message.
    pub(super) async fn message(&mut self, message: &impl Serialize) -> io::Result<()> {
        let message = serde_json::to_vec(message)?;
        if message.len() > MESSAGE_LIMIT {
            return Err(io::Error::other("a message exceeds the protocol's bound"));
        }
        self.queue(MESSAGE, &message);
        self.flush().await
    }

    /// Send at most [`DATA_LIMIT`] of an object's bytes.
    pub(super) async fn data(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.queue(DATA, bytes);
        self.flush().await
    }

    /// Say that nothing more goes out.
    pub(super) async fn close(&mut self) -> io::Result<()> {
        moving(&self.clock, self.stream.shutdown()).await
    }
}

/// The frames of `stream` in its two directions, which an exchange can wait
/// on together, with stalls judged by `clock`.
pub(super) fn frames<S: AsyncRead + AsyncWrite>(
    stream: S,
    clock: &ClockRef,
) -> (Incoming<S>, Outgoing<S>) {
    let (reading, writing) = tokio::io::split(stream);
    (
        Incoming { stream: reading, clock: clock.clone(), arrived: BytesMut::new() },
        Outgoing { stream: writing, clock: clock.clone(), waiting: BytesMut::new() },
    )
}
