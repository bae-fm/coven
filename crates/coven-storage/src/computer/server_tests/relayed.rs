//! Ana's phone reaches her Mac through a relay: when it tries the relay, what
//! each answer of the relay holds back, and what the Mac does with the streams
//! that the relay opens.

use super::reaching::{at, Lead, Opened, Paths, Phone, AWAY, HOME};
use super::*;
use crate::computer::ComputerRoute;
use crate::{RelayAnswers, RelayHeld, RelayLimit, RelayServing, RelayStatus, TestRelay};
use coven_foundation::clock::Clock;

/// The phone that vouches for the Mac.
const VOUCHING: [u8; 32] = [1; 32];

/// Ana's Mac, whose app has the relay on, and her phone, whose app names the
/// relay too. The Mac's addresses lead where a test says.
struct Household {
    mac: Mac,
    server: ComputerServer,
    relay: Arc<TestRelay>,
    paths: Arc<Paths>,
    phone: Phone,
}

pub(super) fn relayed() -> ServingOptions {
    ServingOptions { relay: true, ..at(&[HOME], Some(AWAY)) }
}

impl Household {
    async fn new(addresses: Lead, opened: Opened) -> Self {
        let mac = Mac::new().await;
        let relay = TestRelay::new();
        relay.vouch(&mac.keys.public(), VOUCHING, 9_000_000);
        let server = mac.serve_through(relayed(), Some(relay.named())).await.unwrap();
        mac.stands(RelayServing::Open).await;
        // The Mac knows the phone that vouches.
        server.served.agreements.give(DEVICE, crate::PhoneId(VOUCHING)).await.unwrap();
        let paths = Paths::new(&[(HOME, addresses.clone()), (AWAY, addresses)]);
        let list = server.serving().unwrap().addresses;
        let phone = Phone::through(&mac, &paths, list, opened, Some(relay.named())).await;
        Self { mac, server, relay, paths, phone }
    }

    /// An open store whose computer no address reaches.
    async fn away() -> Self {
        Self::new(Lead::Refuses, Opened::Store).await
    }

    fn to_mac(&self) -> Lead {
        Lead::To(self.server.served.clone())
    }

    /// Wait until the phone's relayed connection ended.
    async fn cut(&self) {
        self.phone.moves_to(ComputerRoute::None).await;
    }

    fn dials(&self) -> usize {
        self.relay.tries("/device/")
    }

    fn limit(&self) -> Option<RelayHeld> {
        self.phone.reach.relay_limit()
    }
}

impl Mac {
    /// Wait until the server shows `status` for the relay.
    pub(super) async fn stands(&self, status: impl Into<RelayStatus>) {
        let status = status.into();
        let mut shown = self.relayed.subscribe();
        let heard = within(shown.wait_for(|shown| *shown == Some(status))).await;
        drop(heard.expect("the relay's status changes").unwrap());
    }
}

#[tokio::test]
async fn the_relay_carries_the_work_where_no_address_answers() {
    let house = Household::away().await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
    // More than each side grants at once.
    let bytes: Vec<u8> = (0..1_500_000_u32).map(|at| (at % 251) as u8).collect();
    house.phone.storage.create(&file(1), &bytes).await.unwrap();
    assert_eq!(house.phone.storage.read(&file(1)).await.unwrap(), bytes);
    assert_eq!(house.dials(), 1);
    // Each message wakes the relay.
    assert!(house.relay.woken() < 2 * 1_500_000 / 8192, "{} messages", house.relay.woken());
    assert!(house.mac.bugs.take().is_empty());
}

/// An address that drops what it gets says nothing. The relay is tried after a
/// second.
#[tokio::test]
async fn the_addresses_have_a_second_before_the_relay() {
    let house = Household::new(Lead::Silent, Opened::Store).await;
    let storage = house.phone.storage.clone();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    house.paths.dialed(AWAY, 1).await;
    let clock = &house.mac.clock;
    let (_, early) = clock.sleep_begun_after(clock.sleeps_begun() - 1).await;
    assert_eq!((early - clock.elapsed(), house.dials()), (Duration::from_secs(1), 0));
    clock.advance(Duration::from_secs(1));
    assert_eq!(within(asking).await.unwrap().unwrap().unwrap(), None);
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
}

#[tokio::test]
async fn an_address_that_answers_needs_no_relay() {
    let house = Household::away().await;
    house.paths.lead(HOME, house.to_mac());
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Local);
    assert_eq!(house.dials(), 0);
}

/// The router at home comes back, and nothing changes on the phone. It tries
/// the addresses again each minute, and a download under way goes on.
#[tokio::test]
async fn an_address_that_comes_back_takes_the_next_request() {
    let house = Household::away().await;
    let bytes = vec![7; 2_000_000];
    house.phone.storage.create(&file(1), &bytes).await.unwrap();
    let mut stream = house.phone.storage.stream_object(&file(1), None).await.unwrap();
    let (mut arrived, mut step) = (0, vec![0; 1024]);
    // The tries that began as the connection opened are over.
    house.paths.dialed(AWAY, 2).await;
    house.paths.lead(AWAY, house.to_mac());
    for part in 1..=6 {
        while arrived < part * 300_000 {
            arrived += stream.read(&mut step).await.unwrap();
        }
        assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
        house.mac.clock.advance(Duration::from_secs(10));
    }
    house.phone.moves_to(ComputerRoute::External).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.dials(), 1);
    loop {
        match stream.read(&mut step).await.unwrap() {
            0 => break,
            read => arrived += read,
        }
    }
    assert_eq!(arrived, bytes.len());
}

/// Each transfer of one phone goes over one connection, so the phone leaves the
/// relay's few connections to the household's other devices.
#[tokio::test]
async fn a_devices_requests_take_turns_on_one_connection() {
    let house = Household::away().await;
    let asked = (0..40).map(|_| house.phone.asks());
    for answer in within(futures_util::future::join_all(asked)).await.unwrap() {
        answer.unwrap();
    }
    assert_eq!(house.dials(), 1);
    assert_eq!(house.relay.streams(&house.mac.keys.public()), 1);
}

#[tokio::test]
async fn two_devices_use_the_relay_at_once() {
    let house = Household::away().await;
    let list = house.phone.list();
    let relay = Some(house.relay.named());
    let tablet = Phone::through(&house.mac, &house.paths, list, Opened::Store, relay).await;
    house.phone.asks().await.unwrap();
    tablet.asks().await.unwrap();
    assert_eq!(house.relay.streams(&house.mac.keys.public()), 2);
    house.phone.storage.create(&slot(1), b"one").await.unwrap();
    assert_eq!(tablet.storage.read(&slot(1)).await.unwrap(), b"one");
}

/// Ana turns the relay off, and the phone is connected through it alone. It
/// hears so there, and the relay hears nothing more of it.
#[tokio::test]
async fn a_list_whose_mark_is_down_dials_no_relay() {
    let house = Household::away().await;
    house.phone.asks().await.unwrap();
    let before = house.phone.list();
    let off = ServingOptions { relay: false, ..relayed() };
    let told = house.server.tell(&off, None).await.unwrap();
    assert!(told.number() > before.number() && !told.has_relay());
    house.phone.until(|phone| phone.list() == told).await;
    house.cut().await;
    house.mac.stands(RelayServing::Off).await;
    house.relay.until(|relay| !relay.has(&house.mac.keys.public())).await;
    let dialed = house.dials();
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    assert_eq!(house.dials(), dialed);
    // On again: the relay has the computer back.
    house.server.tell(&relayed(), None).await.unwrap();
    house.mac.stands(RelayServing::Open).await;
}

#[tokio::test]
async fn a_device_whose_app_names_no_relay_ignores_the_mark() {
    let house = Household::away().await;
    let list = house.phone.list();
    assert!(list.has_relay());
    let phone = Phone::through(&house.mac, &house.paths, list, Opened::Store, None).await;
    assert_eq!(phone.asks().await, Err(StorageFailure::ComputerNotReached));
    house.paths.lead(HOME, house.to_mac());
    phone.asks().await.unwrap();
}

#[tokio::test]
async fn a_computer_whose_app_names_no_relay_turns_none_on() {
    let mac = Mac::new().await;
    assert!(matches!(mac.serve_as(relayed()).await, Err(NotServing::NoRelay)));
}

/// The relay changes what it passes: TLS between the phone and the Mac refuses
/// it.
#[tokio::test]
async fn bytes_that_the_relay_changed_are_refused() {
    let house = Household::away().await;
    house.relay.alter_bytes();
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    assert_eq!(house.phone.reach.route(), ComputerRoute::None);
    assert!(house.phone.reach.relay_held().is_some());
}

/// The relay restarts. The Mac and the phone connect again after a second each.
#[tokio::test]
async fn a_relay_that_drops_is_used_again_after_a_second() {
    let house = Household::away().await;
    house.phone.asks().await.unwrap();
    house.relay.restart();
    house.mac.stands(RelayServing::Unreachable).await;
    house.cut().await;
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    house.mac.clock.advance(Duration::from_secs(1));
    house.mac.stands(RelayServing::Open).await;
    house.phone.asks().await.unwrap();
}

/// The day's bytes are used up. The relay is left alone until the next day, and
/// the addresses are tried as before.
#[tokio::test]
async fn a_days_limit_holds_the_relay_alone() {
    let house = Household::away().await;
    house.phone.asks().await.unwrap();
    let until = UNIX_EPOCH + Duration::from_secs(160);
    house.relay.answer_devices(RelayAnswers::Closes(4012, 160));
    house.relay.close_devices(&house.mac.keys.public(), 4012, 160);
    house.mac.stands(RelayStatus { serving: RelayServing::OverLimit, until: Some(until) }).await;
    house.cut().await;
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    assert_eq!(house.limit(), Some(RelayHeld { limit: RelayLimit::DayBytes, until: Some(until) }));
    // Neither another network nor a report ends it.
    house.phone.network.join(false);
    house.mac.reports.raise();
    let dialed = house.dials();
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    assert_eq!(house.dials(), dialed);
    house.paths.lead(AWAY, house.to_mac());
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
    // The next day.
    house.paths.lead(AWAY, Lead::Refuses);
    house.phone.network.join(false);
    house.relay.answer_devices(RelayAnswers::Well);
    house.mac.clock.set(until);
    house.mac.stands(RelayServing::Open).await;
    assert_eq!(house.relay.tries("/computer/"), 1);
    house.phone.asks().await.unwrap();
    assert_eq!((house.phone.reach.route(), house.limit()), (ComputerRoute::Relay, None));
}

/// The Mac's own sync and its direct devices don't wait for a relay that
/// refuses it.
#[tokio::test]
async fn a_relay_that_refuses_the_computer_delays_nothing() {
    let mac = Mac::new().await;
    let relay = TestRelay::new();
    relay.answer_computers(RelayAnswers::Silent);
    let server = mac.serve_through(relayed(), Some(relay.named())).await.unwrap();
    let paths = Paths::new(&[(HOME, Lead::To(server.served.clone()))]);
    let list = server.serving().unwrap().addresses;
    let phone = Phone::through(&mac, &paths, list, Opened::Store, None).await;
    phone.asks().await.unwrap();
    mac.stands(RelayServing::Connecting).await;
    within(server.stop()).await.expect("the server stops");
}

/// Somebody who knows the Mac's key opens a stream and proves nothing. The Mac
/// ends the stream after 30 seconds, and the phone's goes on.
#[tokio::test]
async fn a_stream_that_presents_nothing_ends_after_30_seconds() {
    let house = Household::away().await;
    house.phone.asks().await.unwrap();
    let computer = house.mac.keys.public();
    let clock: ClockRef = house.mac.clock.clone();
    let dialer = crate::relay::RelayDialer::new(
        house.relay.named(),
        Vec::new(),
        clock,
        house.mac.bugs.clone(),
    );
    let (silent, goes) = tokio::sync::oneshot::channel();
    let asked = dialer.dial(&computer, |mut stream| async move {
        silent.send(()).unwrap();
        stream.read(&mut [0; 1]).await
    });
    let waited = async {
        goes.await.unwrap();
        assert_eq!(house.relay.streams(&computer), 2);
        house.mac.clock.advance(Duration::from_secs(29));
        house.phone.asks().await.unwrap();
        assert_eq!(house.relay.streams(&computer), 2);
        house.mac.clock.advance(Duration::from_secs(1));
    };
    let (ended, ()) = within(async { tokio::join!(asked, waited) }).await.expect("the stream ends");
    assert_eq!(ended.unwrap(), 0);
    house.relay.until(|relay| relay.streams(&computer) == 1).await;
    house.phone.asks().await.unwrap();
}

/// A code on paper has old addresses and the mark. The restore reaches the Mac
/// through the relay, also where the Mac comes back to it later.
#[tokio::test]
async fn a_restore_goes_through_the_relay() {
    let house = Household::new(Lead::Refuses, Opened::Bootstrap).await;
    house.relay.answer_devices(RelayAnswers::Closes(4010, 0));
    let storage = house.phone.storage.clone();
    let mut begun = house.mac.clock.sleeps_begun();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    // The try that failed begins a wait for the relay.
    while house.phone.reach.relay_held().is_none() {
        (begun, _) = within(house.mac.clock.sleep_begun_after(begun)).await.unwrap();
    }
    house.relay.answer_devices(RelayAnswers::Well);
    house.mac.clock.advance(Duration::from_secs(1));
    assert_eq!(within(asking).await.unwrap().unwrap().unwrap(), None);
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
}

/// A start that fails serves nobody, through the relay either, and a stop ends
/// the connection to the relay.
#[tokio::test]
async fn a_start_that_fails_asks_the_relay_for_nothing() {
    let mac = Mac::new().await;
    let another = mac.serve().await;
    let relay = TestRelay::new();
    relay.vouch(&mac.keys.public(), VOUCHING, 9_000_000);
    let taken = ServingOptions { listen: another.listening, ..relayed() };
    let started = mac.serve_through(taken, Some(relay.named())).await;
    assert!(matches!(started, Err(NotServing::PortInUse)));
    let server = mac.serve_through(relayed(), Some(relay.named())).await.unwrap();
    mac.stands(RelayServing::Open).await;
    // The one that started is the one that asked.
    assert_eq!(relay.tries("/computer/"), 1);
    server.stop().await;
    relay.until(|relay| !relay.has(&mac.keys.public())).await;
}
