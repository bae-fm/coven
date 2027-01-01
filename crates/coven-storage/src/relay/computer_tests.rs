use super::*;
use crate::relay::agreements::tests::{Record, PHONE};
use crate::relay::messages::PhoneId;
use crate::{RelayAnswers, TestRelay};
use coven_foundation::clock::{within, Clock, FixedClock};
use coven_foundation::counted::Count;
use coven_foundation::task::{spawn_owned, HeardBugs, OwnedTask};
use std::sync::Arc;
use std::time::UNIX_EPOCH;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

/// The computer's socket, and what a test hears of it.
pub(crate) struct Mac {
    pub(crate) relay: Arc<TestRelay>,
    pub(crate) keys: ComputerKeys,
    pub(crate) clock: Arc<FixedClock>,
    pub(crate) bugs: Arc<HeardBugs>,
    status: watch::Receiver<RelayStatus>,
    reports: Count,
    switch: watch::Sender<Switch>,
    streams: mpsc::UnboundedReceiver<RelayedStream>,
    pub(crate) record: Record,
    _task: OwnedTask,
}

impl Mac {
    pub(crate) async fn new(answers: RelayAnswers) -> Self {
        let relay = TestRelay::new();
        relay.answer_computers(answers);
        let keys = ComputerKeys::generate().unwrap();
        relay.vouch(&keys.public(), [1; 32], 9000);
        Self::of(relay, keys).await
    }

    async fn of(relay: Arc<TestRelay>, keys: ComputerKeys) -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let bugs = HeardBugs::shared();
        let (status, shown) = watch::channel(RelayServing::Connecting.into());
        let reports = Count::new();
        let (opens, streams) = mpsc::unbounded_channel();
        let record = Record::new(clock.clone()).await;
        // The phone that vouches is one that the computer knows.
        record.agreements.give(PHONE, PhoneId([1; 32])).await.unwrap();
        let served = ServedRelay::new(relay.named(), reports.watch(), move |shown| {
            status.send_replace(shown);
        });
        let mut socket = RelaySocket::new(
            served,
            keys.clone(),
            record.agreements.clone(),
            opens,
            clock.clone(),
            bugs.clone(),
        );
        let (switch, heard) = watch::channel(Switch::new(true));
        let keeping = async move { socket.keep(heard).await };
        let task = spawn_owned("keep the socket", bugs.clone(), keeping, |_| async {});
        Self {
            relay,
            keys,
            clock,
            bugs,
            status: shown,
            reports,
            switch,
            streams,
            record,
            _task: task,
        }
    }

    pub(crate) async fn shows(&mut self, status: RelayServing) {
        let shown = within(self.status.wait_for(|shown| shown.serving == status)).await;
        shown.expect("the status changes").unwrap();
    }

    fn tries(&self) -> usize {
        self.relay.tries("/computer/")
    }

    /// The app turns the relay on or off.
    fn turn(&self, on: bool) {
        let switch = self.switch.borrow().turned(on).expect("the switch stands the other way");
        self.record.agreements.turned(switch);
        self.switch.send_replace(switch);
    }

    /// How long the last wait that began lasts from now on. The computer shows
    /// an end's status and begins the wait after it in one step.
    async fn armed(&self, begun: u64) -> u64 {
        let (_, end) = self.clock.sleep_begun_after(begun).await;
        (end - self.clock.elapsed()).as_secs()
    }

    /// The computer leaves the relay alone for `seconds`, and then tries it
    /// again.
    async fn waits(&self, seconds: u64) {
        assert_eq!(self.armed(self.clock.sleeps_begun() - 1).await, seconds);
        let tries = self.tries();
        self.clock.advance(Duration::from_secs(seconds));
        self.relay.until(|relay| relay.tries("/computer/") > tries).await;
    }

    /// A device's stream to this computer, and its end here.
    async fn stream(&mut self) -> (RelayedStream, RelayedStream) {
        let (clock, bugs) = (self.clock.clone(), self.bugs.clone());
        let dialer = crate::relay::RelayDialer::new(self.relay.named(), Vec::new(), clock, bugs);
        let computer = self.keys.public();
        let device = dialer.dial(&computer, |stream| async { Ok(stream) }).await.unwrap();
        (device, within(self.streams.recv()).await.unwrap().unwrap())
    }
}

/// The relay's answer is shown as `status`, and the computer tries again after
/// `seconds`, or at a report.
async fn an_end_has_a_status_and_a_wait(answers: RelayAnswers, status: RelayServing, seconds: u64) {
    let bugs = usize::from(status == RelayServing::Fault);
    let mut mac = Mac::new(answers).await;
    mac.shows(status).await;
    assert_eq!(mac.bugs.take().len(), bugs);
    mac.relay.answer_computers(RelayAnswers::Well);
    mac.waits(seconds).await;
    let mut mac = Mac::new(answers).await;
    mac.shows(status).await;
    assert_eq!(mac.bugs.take().len(), bugs);
    mac.relay.answer_computers(RelayAnswers::Well);
    mac.reports.raise();
    mac.relay.until(|relay| relay.tries("/computer/") == 2).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_end_has_a_status_and_a_wait;
    a_relay_out_of_reach_is_tried_after_a_second(
        RelayAnswers::Unreachable, RelayServing::Unreachable, 1
    );
    a_silent_computer_tries_after_a_second(
        RelayAnswers::Closes(4002, 0), RelayServing::Unreachable, 1
    );
    a_failed_relay_is_tried_after_a_second(
        RelayAnswers::Closes(4005, 0), RelayServing::Unreachable, 1
    );
    too_many_connections_are_tried_after_a_second(
        RelayAnswers::Closes(4006, 0), RelayServing::Unreachable, 1
    );
    a_blocked_computer_tries_each_hour(
        RelayAnswers::Closes(4004, 0), RelayServing::Blocked, 3600
    );
    a_replaced_computer_tries_after_ten_minutes(
        RelayAnswers::Closes(4003, 0), RelayServing::Replaced, 600
    );
    a_broken_protocol_is_a_bug(
        RelayAnswers::Closes(4000, 0), RelayServing::Fault, 3600
    );
    a_wrong_proof_is_a_bug(
        RelayAnswers::Closes(4001, 0), RelayServing::Fault, 3600
    );
}

/// The wait doubles while the relay can't be reached, and is a second again once
/// it took the computer.
#[tokio::test]
async fn the_wait_doubles_until_the_relay_takes_the_computer() {
    let mut mac = Mac::new(RelayAnswers::Unreachable).await;
    let mut begun = 0;
    for seconds in [1, 2, 4] {
        // Each try has a time to open in, and then the wait.
        assert_eq!(mac.armed(begun + 1).await, seconds);
        begun = mac.clock.sleeps_begun();
        mac.clock.advance(Duration::from_secs(seconds));
    }
    mac.armed(begun + 1).await;
    mac.relay.answer_computers(RelayAnswers::Well);
    mac.reports.raise();
    mac.shows(RelayServing::Open).await;
    mac.relay.restart();
    mac.shows(RelayServing::Unreachable).await;
    mac.waits(1).await;
}

/// A report from while the computer was connected ends no wait that begins
/// later.
#[tokio::test]
async fn a_report_before_the_end_ends_no_wait() {
    let mut mac = Mac::new(RelayAnswers::Well).await;
    mac.shows(RelayServing::Open).await;
    mac.reports.raise();
    mac.relay.close_computer(&mac.keys.public(), 4003);
    mac.shows(RelayServing::Replaced).await;
    mac.waits(600).await;
}

/// The day's limit is shown until its time, also where the computer connects
/// again meanwhile.
#[tokio::test]
async fn a_days_limit_outlasts_the_connection() {
    let mut mac = Mac::new(RelayAnswers::Well).await;
    mac.shows(RelayServing::Open).await;
    let _stream = mac.stream().await;
    mac.relay.close_devices(&mac.keys.public(), 4012, 1060);
    mac.shows(RelayServing::OverLimit).await;
    mac.relay.restart();
    mac.shows(RelayServing::Unreachable).await;
    mac.waits(1).await;
    mac.shows(RelayServing::OverLimit).await;
    mac.clock.advance(Duration::from_secs(59));
    mac.shows(RelayServing::Open).await;
    assert_eq!(mac.tries(), 2);
}

/// The relay says something that the computer answers, while more streams than
/// there are places for messages wait to send.
#[tokio::test]
async fn an_answer_waits_beside_the_streams() {
    let mac = Mac::new(RelayAnswers::Unreachable).await;
    let (opens, _streams) = mpsc::unbounded_channel();
    let served = ServedRelay::new(mac.relay.named(), mac.reports.watch(), |_| {});
    let (clock, bugs) = (mac.clock.clone(), mac.bugs.clone());
    let mut socket = RelaySocket::new(
        served,
        mac.keys.clone(),
        mac.record.agreements.clone(),
        opens,
        clock,
        bugs,
    );
    let (out, mut said) = mpsc::channel(OUTGOING);
    let (hears, heard) = mpsc::unbounded_channel();
    let opened = 3 * OUTGOING as u32;
    for number in 1..=opened {
        hears.send(FromRelay::Opened(number)).unwrap();
    }
    let phone = PhoneId([9; 32]);
    hears.send(FromRelay::AgreementAsked(phone, [2; 32])).unwrap();
    let proof = mac.keys.relay_proof("relay.example.com", &[0; 32]);
    let hears_all = async {
        // The proof, a grant of each stream, and the answer.
        let mut all = Vec::new();
        for _ in 0..opened + 2 {
            all.push(said.recv().await.unwrap());
        }
        assert!(all.contains(&ToRelay::Disagree(phone, [2; 32])));
    };
    let switch = mac.switch.subscribe();
    within(async {
        tokio::select! {
            _ = socket.answer(proof, heard, out, 0, switch) => panic!("the connection goes on"),
            () = hears_all => {}
        }
    })
    .await
    .expect("the answer goes out");
}

/// The app turns the relay off while a device is connected. The stream has five
/// seconds to end, and the bytes that it sends before then arrive.
#[tokio::test]
async fn a_relay_turned_off_lets_the_streams_end() {
    let mut mac = Mac::new(RelayAnswers::Well).await;
    mac.shows(RelayServing::Open).await;
    let (mut device, mut served) = mac.stream().await;
    mac.turn(false);
    served.write_all(b"off").await.unwrap();
    drop(served);
    let mut heard = Vec::new();
    within(device.read_to_end(&mut heard)).await.unwrap().unwrap();
    assert_eq!(heard, b"off");
    mac.shows(RelayServing::Off).await;
    mac.turn(true);
    mac.shows(RelayServing::Open).await;
    let (mut device, mut served) = mac.stream().await;
    device.write_all(b"on").await.unwrap();
    within(served.read_exact(&mut [0; 2])).await.unwrap().unwrap();
    let begun = mac.clock.sleeps_begun();
    mac.turn(false);
    assert_eq!(mac.armed(begun).await, 5);
    mac.clock.advance(Duration::from_secs(5));
    mac.shows(RelayServing::Off).await;
    mac.relay.until(|relay| !relay.has(&mac.keys.public())).await;
}

/// The app turns the relay off and on before the computer's task hears of either. The
/// computer leaves the connection that it had, and connects again.
#[tokio::test]
async fn a_relay_turned_off_and_on_at_once_gets_a_new_connection() {
    let mut mac = Mac::new(RelayAnswers::Well).await;
    mac.shows(RelayServing::Open).await;
    mac.turn(false);
    mac.turn(true);
    mac.relay.until(|relay| relay.tries("/computer/") == 2).await;
    mac.shows(RelayServing::Open).await;
}

/// A copy of the Mac's disk runs on another Mac. Each replaces the other at
/// most once in ten minutes.
#[tokio::test]
async fn two_computers_with_one_key_replace_each_other_slowly() {
    let mut first = Mac::new(RelayAnswers::Well).await;
    first.shows(RelayServing::Open).await;
    let mut second = Mac::of(first.relay.clone(), first.keys.clone()).await;
    second.shows(RelayServing::Open).await;
    first.shows(RelayServing::Replaced).await;
    first.waits(600).await;
    second.shows(RelayServing::Replaced).await;
    first.shows(RelayServing::Open).await;
}

#[tokio::test]
async fn a_computer_without_a_vouch_waits_for_one() {
    let mut mac = Mac::of(TestRelay::new(), ComputerKeys::generate().unwrap()).await;
    mac.shows(RelayServing::NoVouch).await;
    mac.relay.vouch(&mac.keys.public(), [1; 32], 9000);
    mac.shows(RelayServing::Open).await;
}

/// Each reason for which the relay ends a stream ends that one alone: the socket
/// and its next stream go on.
async fn an_ended_stream_ends_alone(code: u16) {
    let mut mac = Mac::new(RelayAnswers::Well).await;
    mac.shows(RelayServing::Open).await;
    let (mut device, mut served) = mac.stream().await;
    device.write_all(b"before").await.unwrap();
    let mut heard = [0; 6];
    within(served.read_exact(&mut heard)).await.unwrap().unwrap();
    mac.relay.close_devices(&mac.keys.public(), code, 0);
    assert_eq!(within(served.read(&mut heard)).await.unwrap().unwrap(), 0);
    let (mut device, mut served) = mac.stream().await;
    served.write_all(b"after!").await.unwrap();
    within(device.read_exact(&mut heard)).await.unwrap().unwrap();
    assert_eq!((&heard, mac.tries()), (b"after!", 1));
    assert_eq!(mac.status.borrow().serving, RelayServing::Open);
}

coven_foundation::test_cases! {
    tokio::test;
    an_ended_stream_ends_alone;
    a_device_that_finished_ends_its_stream(1000);
    a_device_that_broke_the_protocol_ends_its_stream(4000);
    a_failure_of_the_relay_ends_a_stream(4005);
    the_last_vouchs_end_ends_a_stream(4013);
    a_lost_device_ends_its_stream(4014);
}
