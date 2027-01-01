use super::*;
use crate::{RelayAnswers, TestRelay};
use coven_crypto::ComputerKeys;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::counted::Count;
use coven_foundation::task::HeardBugs;
use std::time::UNIX_EPOCH;
use tokio::io::AsyncReadExt;

/// A device that no computer of the relay's answers, unless the relay says
/// something else.
struct Device {
    relay: Arc<TestRelay>,
    dialer: RelayDialer,
    clock: Arc<FixedClock>,
    bugs: Arc<HeardBugs>,
    /// What the store's waits count, and what the way to the computer does.
    events: [Count; 2],
    computer: ComputerKey,
}

impl Device {
    fn new(answers: RelayAnswers) -> Self {
        let relay = TestRelay::new();
        relay.answer_devices(answers);
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let (bugs, events) = (HeardBugs::shared(), [Count::new(), Count::new()]);
        let heard = events.iter().map(Count::watch).collect();
        let dialer = RelayDialer::new(relay.named(), heard, clock.clone(), bugs.clone());
        let computer = ComputerKeys::generate().unwrap().public();
        Self { relay, dialer, clock, bugs, events, computer }
    }

    /// Dial the relay, which opens no stream.
    async fn dial(&self) {
        let never = |_| async { panic!("the relay opened a stream") };
        assert!(self.dialer.dial::<(), _>(&self.computer, never).await.is_err());
    }

    /// Dial the relay, and say how long it is left alone.
    async fn dials(&self) -> Option<u64> {
        self.dial().await;
        self.dialer.held().map(|held| held.as_secs())
    }
}

/// The relay's answer holds the next dial for `seconds`, and an event ends the
/// wait or doesn't.
async fn an_answer_holds_the_dialer(answers: RelayAnswers, seconds: u64, ends: bool) {
    let bugs = usize::from(answers == RelayAnswers::Closes(4000, 0));
    for event in 0..2 {
        let device = Device::new(answers);
        assert_eq!(device.dialer.held(), None);
        assert_eq!(device.dials().await, Some(seconds));
        device.events[event].raise();
        assert_eq!(device.dialer.held().is_none(), ends);
        device.clock.advance(Duration::from_secs(seconds));
        assert_eq!(device.dialer.held(), None);
        assert_eq!(device.bugs.take().len(), bugs);
    }
}

coven_foundation::test_cases! {
    tokio::test;
    an_answer_holds_the_dialer;
    a_relay_out_of_reach_holds_it_a_second(RelayAnswers::Unreachable, 1, true);
    a_computer_that_is_not_there_holds_it_a_second(RelayAnswers::Closes(4010, 0), 1, true);
    a_silent_side_holds_it_a_second(RelayAnswers::Closes(4002, 0), 1, true);
    a_computer_that_connected_again_holds_it_a_second(RelayAnswers::Closes(4003, 0), 1, true);
    a_failed_relay_holds_it_a_second(RelayAnswers::Closes(4005, 0), 1, true);
    too_many_connections_hold_it_a_minute(RelayAnswers::Closes(4006, 0), 60, true);
    too_many_devices_hold_it_a_minute(RelayAnswers::Closes(4011, 0), 60, true);
    a_days_limit_holds_it_until_the_day_ends(RelayAnswers::Closes(4012, 5000), 4000, false);
    a_day_that_is_over_holds_it_a_second(RelayAnswers::Closes(4012, 900), 1, true);
    a_day_with_no_end_holds_it_a_second(RelayAnswers::Closes(4012, 0), 1, true);
    an_end_before_a_stream_holds_it_a_second(RelayAnswers::Closes(1000, 0), 1, true);
    a_broken_protocol_holds_it_an_hour(RelayAnswers::Closes(4000, 0), 3600, false);
}

/// The wait doubles with each end that says nothing, up to a minute, also where
/// an event ended the wait before.
#[tokio::test]
async fn the_wait_doubles_up_to_a_minute() {
    let device = Device::new(RelayAnswers::Closes(4010, 0));
    for seconds in [1, 2, 4, 8, 16, 32, 60, 60] {
        assert_eq!(device.dials().await, Some(seconds));
        device.events[0].raise();
    }
}

/// The computer ends a stream that opened: the relay may be dialed again at
/// once.
#[tokio::test]
async fn a_stream_that_finished_holds_nothing() {
    let device = Device::new(RelayAnswers::Well);
    let keys = ComputerKeys::generate().unwrap();
    device.relay.vouch(&keys.public(), [1; 32], 9000);
    let (streams, _opened) = tokio::sync::mpsc::unbounded_channel();
    let record = crate::relay::agreements::tests::Record::new(device.clock.clone()).await;
    let served = crate::ServedRelay::new(device.relay.named(), Count::new().watch(), |_| {});
    let mut socket = crate::relay::RelaySocket::new(
        served,
        keys.clone(),
        record.agreements.clone(),
        streams,
        device.clock.clone(),
        device.bugs.clone(),
    );
    let (_switch, heard) = watch::channel(crate::relay::Switch::new(true));
    let computer = keys.public();
    let dialing = async {
        device.relay.until(|relay| relay.has(&computer)).await;
        let read = |mut stream: RelayedStream| async move { stream.read(&mut [0; 1]).await };
        let dialed = device.dialer.dial(&computer, read);
        let ends = async {
            device.relay.until(|relay| relay.streams(&computer) == 1).await;
            device.relay.close_devices(&computer, 1000, 0);
        };
        assert_eq!(tokio::join!(dialed, ends).0.unwrap(), 0);
    };
    tokio::select! {
        () = socket.keep(heard) => panic!("the relay stays on"),
        () = dialing => {}
    }
    assert_eq!(device.dialer.held(), None);
}

/// Two dials that failed together count as one.
#[tokio::test]
async fn tries_made_together_count_once() {
    let device = Device::new(RelayAnswers::Closes(4010, 0));
    tokio::join!(device.dial(), device.dial());
    assert_eq!(device.dialer.held(), Some(Duration::from_secs(1)));
}

/// Each limit is shown while it holds the dialer: until its time, until an event
/// that ends its wait, or until another answer. Nothing dials the relay to end
/// one.
#[tokio::test]
async fn a_limit_is_shown_while_it_holds_the_dialer() {
    let device = Device::new(RelayAnswers::Closes(4012, 5000));
    let (shows, mut shown) = tokio::sync::mpsc::unbounded_channel();
    let day = Some(RelayHeld {
        limit: RelayLimit::DayBytes,
        until: Some(UNIX_EPOCH + Duration::from_secs(5000)),
    });
    let many = Some(RelayHeld { limit: RelayLimit::TooManyDevices, until: None });
    let works = async {
        let mut next = async || within(shown.recv()).await.expect("the limit changes").unwrap();
        device.dial().await;
        assert_eq!(next().await, day);
        device.events[0].raise();
        device.clock.advance(Duration::from_secs(4000));
        assert_eq!(next().await, None);
        device.relay.answer_devices(RelayAnswers::Closes(4011, 0));
        for event in &device.events {
            device.dial().await;
            assert_eq!(next().await, many);
            event.raise();
            assert_eq!(next().await, None);
        }
        device.dial().await;
        assert_eq!(next().await, many);
        device.relay.answer_devices(RelayAnswers::Closes(4010, 0));
        device.dial().await;
        assert_eq!(next().await, None);
    };
    tokio::select! {
        never = device.dialer.show_limits(|limit| shows.send(limit).unwrap()) => match never {},
        () = works => {}
    }
}

/// A limit from before the app's column is kept, and one that ends while the
/// column is written, are shown too.
#[tokio::test]
async fn no_change_of_a_limit_is_missed() {
    let device = Device::new(RelayAnswers::Closes(4011, 0));
    device.dial().await;
    let (shows, mut shown) = tokio::sync::mpsc::unbounded_channel();
    let show = |limit: Option<RelayHeld>| {
        if limit.is_some() {
            device.dialer.shared.limit.send_replace(None);
        }
        shows.send(limit).unwrap();
    };
    let works = async {
        let mut next = async || within(shown.recv()).await.expect("the limit changes").unwrap();
        assert_eq!(next().await.map(|held| held.limit), Some(RelayLimit::TooManyDevices));
        assert_eq!(next().await, None);
    };
    tokio::select! {
        never = device.dialer.show_limits(show) => match never {},
        () = works => {}
    }
}
