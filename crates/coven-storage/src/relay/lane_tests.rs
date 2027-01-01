use super::*;
use coven_foundation::clock::{within, FixedClock};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

/// A stream's user, and the messages both ways.
struct Ends {
    user: RelayedStream,
    arrives: mpsc::UnboundedSender<Arrived>,
    said: mpsc::Receiver<ToRelay>,
    ended: tokio::task::JoinHandle<LaneEnd>,
    clock: Arc<FixedClock>,
}

impl Ends {
    /// A stream whose receiving end granted its first bytes.
    async fn new() -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH));
        let (lane, user) = lane(4, clock.clone());
        let (arrives, arrived) = mpsc::unbounded_channel();
        let (out, mut said) = mpsc::channel(64);
        let ended = tokio::spawn(async move { lane.carry(arrived, &out).await });
        assert_eq!(said.recv().await, Some(ToRelay::Grant(4, MOST_CREDIT)));
        Self { user, arrives, said, ended, clock }
    }

    fn arrives(&self, arrived: Arrived) {
        drop(self.arrives.send(arrived));
    }

    async fn says(&mut self) -> ToRelay {
        within(self.said.recv()).await.expect("the stream says more").unwrap()
    }
}

/// The user's bytes go out as far as the other side granted them.
#[tokio::test]
async fn bytes_wait_for_the_others_grant() {
    let mut ends = Ends::new().await;
    ends.user.write_all(b"abcdef").await.unwrap();
    ends.arrives(Arrived::Grant(4));
    assert_eq!(ends.says().await, ToRelay::Data(4, Bytes::from_static(b"abcd")));
    ends.arrives(Arrived::Grant(4));
    assert_eq!(ends.says().await, ToRelay::Data(4, Bytes::from_static(b"ef")));
}

/// A message carries what the user wrote, as far as a message goes: each one
/// wakes the relay.
#[tokio::test]
async fn bytes_go_out_in_few_messages() {
    let mut ends = Ends::new().await;
    ends.user.write_all(&[7; 60_000]).await.unwrap();
    ends.arrives(Arrived::Grant(MOST_CREDIT));
    assert_eq!(ends.says().await, ToRelay::Data(4, vec![7; 60_000].into()));
}

/// The other side hears of room as the user takes the bytes, in counts that are
/// worth a message.
#[tokio::test]
async fn room_is_granted_again_as_the_user_reads() {
    let mut ends = Ends::new().await;
    for _ in 0..8 {
        ends.arrives(Arrived::Data(vec![1; MOST_DATA].into()));
    }
    let mut taken = vec![0; MOST_CREDIT as usize];
    within(ends.user.read_exact(&mut taken)).await.unwrap().unwrap();
    for _ in 0..MOST_CREDIT / GRANTED_TOGETHER {
        assert_eq!(ends.says().await, ToRelay::Grant(4, GRANTED_TOGETHER));
    }
}

/// A peer that sends or grants more than it may ends its stream.
async fn a_peer_past_its_bounds_breaks_the_stream(past: fn() -> Vec<Arrived>) {
    let ends = Ends::new().await;
    for arrived in past() {
        ends.arrives(arrived);
    }
    let ended = within(ends.ended).await.expect("the stream ends").unwrap();
    assert_eq!(ended, LaneEnd::Broken);
}

coven_foundation::test_cases! {
    tokio::test;
    a_peer_past_its_bounds_breaks_the_stream;
    more_bytes_than_granted_break_the_stream(
        || (0..9).map(|_| Arrived::Data(vec![1; MOST_DATA].into())).collect()
    );
    a_grant_past_the_most_breaks_the_stream(
        || vec![Arrived::Grant(MOST_CREDIT), Arrived::Grant(1)]
    );
    a_grant_of_nothing_breaks_the_stream(|| vec![Arrived::Grant(0)]);
}

/// The user writes its last bytes and goes: they still go out.
#[tokio::test]
async fn the_last_bytes_go_out_before_the_end() {
    let mut ends = Ends::new().await;
    ends.arrives(Arrived::Grant(100));
    ends.user.write_all(b"last").await.unwrap();
    drop(ends.user);
    let said = within(ends.said.recv()).await.unwrap();
    assert_eq!(said, Some(ToRelay::Data(4, Bytes::from_static(b"last"))));
    assert_eq!(within(ends.ended).await.unwrap().unwrap(), LaneEnd::Here);
}

/// The other side grants nothing more, so the last bytes never go out. The
/// stream ends after five seconds all the same.
#[tokio::test]
async fn a_stream_that_nobody_reads_ends() {
    let mut ends = Ends::new().await;
    ends.user.write_all(b"last").await.unwrap();
    let begun = ends.clock.sleep_begun_after(ends.clock.sleeps_begun());
    drop(ends.user);
    begun.await;
    ends.clock.advance(Duration::from_secs(5));
    assert_eq!(within(ends.ended).await.unwrap().unwrap(), LaneEnd::Here);
}

/// The user is gone, its last bytes wait for a grant, and the other side ends
/// the stream meanwhile.
#[tokio::test]
async fn an_end_while_the_last_bytes_wait_ends_the_stream() {
    for _ in 0..16 {
        let mut ends = Ends::new().await;
        ends.user.write_all(b"last").await.unwrap();
        let begun = ends.clock.sleep_begun_after(ends.clock.sleeps_begun());
        drop(ends.user);
        begun.await;
        drop(ends.arrives);
        assert_eq!(within(ends.ended).await.unwrap().unwrap(), LaneEnd::There);
    }
}

/// The user still reads what arrived before the other side's end.
#[tokio::test]
async fn bytes_from_before_the_end_arrive() {
    let mut ends = Ends::new().await;
    for _ in 0..4 {
        ends.arrives(Arrived::Data(vec![1; MOST_DATA].into()));
    }
    drop(ends.arrives);
    let mut all = Vec::new();
    within(ends.user.read_to_end(&mut all)).await.unwrap().unwrap();
    assert_eq!(all.len(), 4 * MOST_DATA);
    assert_eq!(within(ends.ended).await.unwrap().unwrap(), LaneEnd::There);
}
