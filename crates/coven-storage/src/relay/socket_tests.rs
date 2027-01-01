use super::*;
use coven_foundation::clock::{within, FixedClock};
use std::sync::Arc;
use std::time::UNIX_EPOCH;
use tokio::io::DuplexStream;

/// A socket that carries, and the relay's end of it.
struct Ends {
    clock: Arc<FixedClock>,
    relay: WebSocketStream<DuplexStream>,
    carried: tokio::task::JoinHandle<Closed>,
    out: mpsc::Sender<ToRelay>,
}

impl Ends {
    async fn new() -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH));
        let (side, relay) = tokio::io::duplex(64 * 1024);
        let relay = WebSocketStream::from_raw_socket(relay, Role::Server, None).await;
        let socket = Socket::new(Box::new(side), clock.clone()).await;
        let (out, outgoing) = mpsc::channel(OUTGOING);
        let armed = clock.sleep_begun_after(1);
        let carried = tokio::spawn(socket.carry(outgoing, |_| Ok(())));
        armed.await;
        Self { clock, relay, carried, out }
    }

    async fn closed(self) -> Closed {
        within(self.carried).await.expect("the connection ends").unwrap()
    }
}

/// The side says each 30 seconds that it is there, and takes a relay that says
/// nothing for 90 as lost.
#[tokio::test]
async fn a_silent_relay_is_lost_after_90_seconds() {
    let mut ends = Ends::new().await;
    for _ in 0..2 {
        ends.clock.advance(Duration::from_secs(30));
        let said = within(ends.relay.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(said, Message::text("ping"));
    }
    assert!(!ends.carried.is_finished());
    ends.clock.advance(Duration::from_secs(30));
    assert_eq!(ends.closed().await, Closed::UNSAID);
}

#[tokio::test]
async fn a_close_says_why_and_until_when() {
    let mut ends = Ends::new().await;
    let reason = "day-limit 1798848000".into();
    ends.relay.close(Some(CloseFrame { code: 4012.into(), reason })).await.unwrap();
    let until = Some(UNIX_EPOCH + Duration::from_secs(1_798_848_000));
    assert_eq!(ends.closed().await, Closed { reason: Some(Reason::DayLimit), until });
}

/// What no relay says ends the connection.
async fn a_strange_message_ends_the_connection(message: Message) {
    let mut ends = Ends::new().await;
    ends.relay.send(message).await.unwrap();
    assert_eq!(ends.closed().await, Closed::UNSAID);
}

coven_foundation::test_cases! {
    tokio::test;
    a_strange_message_ends_the_connection;
    text_that_is_no_pong_ends_the_connection(Message::text("hello"));
    an_unknown_kind_ends_the_connection(Message::binary(vec![99, 1, 2]));
}

/// What went out before the end arrives, and the end is an ordinary one.
#[tokio::test]
async fn a_side_that_is_done_closes_with_1000() {
    let mut ends = Ends::new().await;
    ends.out.send(ToRelay::EndStream(3)).await.unwrap();
    drop(ends.out);
    let last = within(ends.relay.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(last, Message::binary(vec![36, 0, 0, 0, 3]));
    let Some(Ok(Message::Close(Some(frame)))) = within(ends.relay.next()).await.unwrap() else {
        panic!("the side closes");
    };
    assert_eq!(u16::from(frame.code), 1000);
    drop(ends.relay);
    let closed = within(ends.carried).await.expect("the connection ends").unwrap();
    assert_eq!(closed.reason, Some(Reason::Finished));
}
