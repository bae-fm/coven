//! One WebSocket to the relay, which carries messages both ways until it ends.

use super::messages::{Closed, FromRelay, NoMessage, Reason, ToRelay, PING, PONG};
use super::Relay;
use crate::computer::ByteStream;
use bytes::Bytes;
use coven_foundation::clock::ClockRef;
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::WebSocketStream;

/// How often a side says that it is still there. The answer doesn't wake the
/// relay.
const PING_EVERY: Duration = Duration::from_secs(30);

/// A side that hears nothing for this long takes the relay as lost.
const SILENCE: Duration = Duration::from_secs(90);

/// How long the last messages and the relay's close may take.
pub(super) const CLOSING_WINDOW: Duration = Duration::from_secs(5);

/// The most bytes of one message of the relay. The longest is the list of a
/// computer's vouches, which has 40 bytes for each phone.
const MOST_MESSAGE: usize = 1024 * 1024;

/// How many messages wait to go out before their sender waits.
pub(super) const OUTGOING: usize = 16;

/// How long the relay has to take the connection of a side that waits for
/// nothing else.
const OPENING_WINDOW: Duration = Duration::from_secs(30);

/// Open a WebSocket to `path` of `relay` for such a side.
pub(super) async fn open(relay: &Relay, path: &str, clock: &ClockRef) -> Result<Socket, Closed> {
    let stream = tokio::select! {
        opened = relay.open(path) => opened.map_err(|error| {
            tracing::debug!(%error, "the relay can't be reached");
            Closed::UNSAID
        })?,
        () = clock.deadline(OPENING_WINDOW) => return Err(Closed::UNSAID),
    };
    Ok(Socket::new(stream, clock.clone()).await)
}

/// A WebSocket to the relay, past its handshake.
pub(super) struct Socket {
    stream: WebSocketStream<Box<dyn ByteStream>>,
    clock: ClockRef,
}

impl Socket {
    pub(super) async fn new(stream: Box<dyn ByteStream>, clock: ClockRef) -> Self {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MOST_MESSAGE))
            .max_frame_size(Some(MOST_MESSAGE));
        let stream = WebSocketStream::from_raw_socket(stream, Role::Client, Some(config)).await;
        Self { stream, clock }
    }

    /// The next message, or how the connection ended before one: the first one
    /// says what the relay made of the path.
    pub(super) async fn first(&mut self) -> Result<FromRelay, Closed> {
        let clock = self.clock.clone();
        heard(&mut self.stream, &clock).await
    }

    /// Send `message`, and hear the relay's answer to it.
    pub(super) async fn ask(&mut self, message: ToRelay) -> Result<FromRelay, Closed> {
        if let Err(error) = self.stream.send(Message::Binary(message.write())).await {
            // What the relay said before it closed says why.
            tracing::debug!(%error, "a message didn't reach the relay");
        }
        self.first().await
    }

    /// Close the connection, which is an ordinary end.
    pub(super) async fn finish(mut self) {
        let closing = async {
            if self.stream.close(Some(finished())).await.is_ok() {
                while let Some(Ok(_)) = self.stream.next().await {}
            }
        };
        tokio::select! {
            () = closing => {}
            () = self.clock.deadline(CLOSING_WINDOW) => {}
        }
    }

    /// Send what arrives on `out` and give `hear` each message of the relay,
    /// until the connection ends. Once nothing more can arrive on `out`, this
    /// side closes the connection, which is an ordinary end.
    pub(super) async fn carry(
        self,
        mut out: mpsc::Receiver<ToRelay>,
        mut hear: impl FnMut(FromRelay) -> Result<(), NoMessage>,
    ) -> Closed {
        let Self { stream, clock } = self;
        let (mut sink, mut stream) = stream.split();
        let hearing = async {
            loop {
                let message = match heard(&mut stream, &clock).await {
                    Ok(message) => message,
                    Err(closed) => return closed,
                };
                if let Err(error) = hear(message) {
                    tracing::warn!(%error, "left the relay");
                    return Closed::UNSAID;
                }
            }
        };
        let sending = async {
            let mut ping = clock.deadline(PING_EVERY);
            loop {
                let message = tokio::select! {
                    biased;
                    () = &mut ping => {
                        ping = clock.deadline(PING_EVERY);
                        Message::text(PING)
                    }
                    message = out.recv() => match message {
                        Some(message) => Message::Binary(message.write()),
                        None => break,
                    },
                };
                // The reading side learns how the connection ended.
                if sink.send(message).await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
            let closing = sink.send(Message::Close(Some(finished())));
            if let Err(error) = closing.await {
                tracing::debug!(%error, "closing a connection to the relay");
            }
        };
        let mut hearing = std::pin::pin!(hearing);
        tokio::select! {
            closed = &mut hearing => return closed,
            () = sending => {}
        }
        tokio::select! {
            _ = hearing => {}
            () = clock.deadline(CLOSING_WINDOW) => {}
        }
        Closed { reason: Some(Reason::Finished), until: None }
    }
}

/// What a side says that closes a connection with its work done.
fn finished() -> CloseFrame {
    CloseFrame { code: 1000.into(), reason: "".into() }
}

type Received = Option<Result<Message, tungstenite::Error>>;

/// The next message of the relay, or how the connection ended.
async fn heard(
    stream: &mut (impl StreamExt<Item = Result<Message, tungstenite::Error>> + Unpin),
    clock: &ClockRef,
) -> Result<FromRelay, Closed> {
    loop {
        let received: Received = tokio::select! {
            biased;
            received = stream.next() => received,
            () = clock.deadline(SILENCE) => {
                tracing::debug!("heard nothing of the relay for {} s", SILENCE.as_secs());
                return Err(Closed::UNSAID);
            }
        };
        match received {
            Some(Ok(Message::Binary(message))) => return read(message),
            Some(Ok(Message::Close(frame))) => return Err(closed(frame)),
            Some(Ok(Message::Text(text))) if text.as_str() == PONG => {}
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(Message::Text(_) | Message::Frame(_))) => {
                tracing::warn!("the relay sent text that is no answer to a ping");
                return Err(Closed::UNSAID);
            }
            Some(Err(error)) => {
                tracing::debug!(%error, "a connection to the relay ended");
                return Err(Closed::UNSAID);
            }
            None => return Err(Closed::UNSAID),
        }
    }
}

fn read(message: Bytes) -> Result<FromRelay, Closed> {
    FromRelay::read(message).map_err(|error| {
        tracing::warn!(%error, "left the relay");
        Closed::UNSAID
    })
}

/// What a close says: its code, and after the reason's name and a space the
/// time from which the relay accepts again.
fn closed(frame: Option<CloseFrame>) -> Closed {
    let Some(CloseFrame { code, reason: text }) = frame else { return Closed::UNSAID };
    let until = text.as_str().split_once(' ').and_then(|(_, time)| time.parse().ok());
    let until = until.and_then(super::messages::time);
    let reason = Reason::of_code(code.into());
    if reason == Some(Reason::DayLimit) && until.is_none() {
        tracing::warn!(text = text.as_str(), "the relay told a day's limit without its end");
    }
    Closed { reason, until }
}

#[cfg(test)]
#[path = "socket_tests.rs"]
mod tests;
