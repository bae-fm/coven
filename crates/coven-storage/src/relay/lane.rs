//! One stream through the relay as the two ends use it: bytes in order both
//! ways, each way with its own credit (format.md D16).

use super::messages::{NoMessage, ToRelay, MOST_CREDIT, MOST_DATA};
use super::socket::CLOSING_WINDOW;
use bytes::{Buf, Bytes};
use coven_foundation::clock::ClockRef;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, ReadHalf, WriteHalf,
};
use tokio::sync::{mpsc, oneshot};

/// How many bytes wait between a stream's user and the messages, each way.
const BETWEEN: usize = 64 * 1024;

/// How many bytes the user takes before the sender hears that there is room
/// again. Each grant costs a message, and a sender whose credit runs out
/// waits for the grant to arrive.
const GRANTED_TOGETHER: u32 = 128 * 1024;

/// What arrives for one stream.
pub(super) enum Arrived {
    Data(Bytes),
    /// The other side has room for so many bytes more.
    Grant(u32),
}

/// A two-way stream of bytes through the relay. Dropping it ends the stream
/// once the bytes written before have gone out.
pub(crate) struct RelayedStream {
    bytes: DuplexStream,
    /// Its drop tells the lane that nobody uses the stream any more.
    _used: oneshot::Sender<()>,
}

impl AsyncRead for RelayedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.bytes).poll_read(context, into)
    }
}

impl AsyncWrite for RelayedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.bytes).poll_write(context, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.bytes).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.bytes).poll_shutdown(context)
    }
}

/// How a stream ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum LaneEnd {
    /// Nobody here uses it any more, so this side ends it.
    Here,
    /// The other side or the relay ended it.
    There,
    /// The other side sent more than it was granted, or granted more than the
    /// most.
    Broken,
}

/// Moves one stream's bytes between its user and the relay's messages.
pub(super) struct Lane {
    /// The stream's number on this side's connection.
    number: u32,
    from_user: ReadHalf<DuplexStream>,
    to_user: WriteHalf<DuplexStream>,
    unused: oneshot::Receiver<()>,
    clock: ClockRef,
}

/// What each direction of a stream has room for.
struct Flow {
    /// The bytes that arrived and that the user has yet to take.
    waiting: VecDeque<Bytes>,
    /// How many bytes the other side may still send.
    granted: u32,
    /// How many bytes the user took since the last grant.
    taken: u32,
    /// How many bytes this side may send.
    credit: u32,
}

impl Flow {
    fn hear(&mut self, arrived: Arrived) -> Result<(), NoMessage> {
        match arrived {
            Arrived::Data(bytes) => {
                let left = self.granted.checked_sub(bytes.len() as u32).ok_or(NoMessage)?;
                self.granted = left;
                self.waiting.push_back(bytes);
            }
            Arrived::Grant(count) => {
                let credit = self.credit.checked_add(count).filter(|sum| *sum <= MOST_CREDIT);
                self.credit = credit.filter(|_| count > 0).ok_or(NoMessage)?;
            }
        }
        Ok(())
    }

    /// The user took `count` bytes of the first that wait. Gives how many more
    /// the other side may send now, once they are worth a message.
    fn take(&mut self, count: usize) -> Option<u32> {
        let first = self.waiting.front_mut()?;
        first.advance(count);
        if first.is_empty() {
            self.waiting.pop_front();
        }
        self.taken += count as u32;
        if self.taken < GRANTED_TOGETHER {
            return None;
        }
        self.granted += self.taken;
        Some(std::mem::take(&mut self.taken))
    }
}

/// The stream `number`, and its user's end.
pub(super) fn lane(number: u32, clock: ClockRef) -> (Lane, RelayedStream) {
    let (bytes, moved) = tokio::io::duplex(BETWEEN);
    let (used, unused) = oneshot::channel();
    let (from_user, to_user) = tokio::io::split(moved);
    (Lane { number, from_user, to_user, unused, clock }, RelayedStream { bytes, _used: used })
}

impl Lane {
    /// Move bytes until the stream ends. `arrived` ends when the other side or
    /// the relay ended the stream, and `out` when the connection did.
    pub(super) async fn carry(
        self,
        mut arrived: mpsc::UnboundedReceiver<Arrived>,
        out: &mpsc::Sender<ToRelay>,
    ) -> LaneEnd {
        let Self { number, mut from_user, mut to_user, mut unused, clock } = self;
        let mut flow = Flow { waiting: VecDeque::new(), granted: MOST_CREDIT, taken: 0, credit: 0 };
        if out.send(ToRelay::Grant(number, MOST_CREDIT)).await.is_err() {
            return LaneEnd::There;
        }
        // Whether the user may still write, and once nobody uses the stream,
        // how long its last bytes may take to go out.
        let mut writes = true;
        let mut closing = None;
        let mut read = vec![0; MOST_DATA];
        loop {
            if closing.is_some() && !writes {
                return LaneEnd::Here;
            }
            let room = flow.credit.min(MOST_DATA as u32) as usize;
            let message = tokio::select! {
                biased;
                heard = arrived.recv() => match heard.map(|heard| flow.hear(heard)) {
                    Some(Ok(())) => None,
                    Some(Err(NoMessage)) => return LaneEnd::Broken,
                    // Nobody takes what arrived.
                    None if closing.is_some() => return LaneEnd::There,
                    None => {
                        hand_over(flow.waiting, to_user, unused).await;
                        return LaneEnd::There;
                    }
                },
                _ = &mut unused, if closing.is_none() => {
                    closing = Some(clock.deadline(CLOSING_WINDOW));
                    flow.waiting.clear();
                    None
                }
                () = late(&mut closing) => return LaneEnd::Here,
                taken = to_user.write(flow.waiting.front().map_or(&[], |first| &first[..])),
                    if !flow.waiting.is_empty() => match taken {
                    Ok(count) => flow.take(count).map(|count| ToRelay::Grant(number, count)),
                    // The user is gone, as `unused` says next.
                    Err(_) => {
                        flow.waiting.clear();
                        None
                    }
                },
                count = from_user.read(&mut read[..room]), if writes && room > 0 => match count {
                    Ok(count) if count > 0 => {
                        flow.credit -= count as u32;
                        Some(ToRelay::Data(number, Bytes::copy_from_slice(&read[..count])))
                    }
                    _ => {
                        writes = false;
                        None
                    }
                },
            };
            if let Some(message) = message {
                if out.send(message).await.is_err() {
                    return LaneEnd::There;
                }
            }
        }
    }
}

/// Ends with the time that a stream which nobody uses has.
async fn late(closing: &mut Option<Pin<Box<dyn Future<Output = ()> + Send>>>) {
    match closing {
        Some(late) => late.await,
        None => std::future::pending().await,
    }
}

/// Give the user the bytes that arrived before the end, for as long as the user
/// takes them.
async fn hand_over(
    waiting: VecDeque<Bytes>,
    mut to_user: WriteHalf<DuplexStream>,
    unused: oneshot::Receiver<()>,
) {
    let writing = async {
        for bytes in waiting {
            if to_user.write_all(&bytes).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = writing => {}
        _ = unused => {}
    }
}

#[cfg(test)]
#[path = "lane_tests.rs"]
mod tests;
