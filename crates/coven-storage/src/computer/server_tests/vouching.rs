//! Ana's phone vouches for her Mac at the relay: when it asks, what each answer
//! leads to, and what it shows.

use super::reaching::{Lead, Opened, Paths, Phone, AWAY, HOME};
use super::relayed::relayed;
use super::*;
use crate::computer::ComputerRoute;
use crate::relay::DAY;
use crate::{
    PhoneId, RelayAnswers, RelayServing, RelayVouch, SavedVouch, TestKey, TestRelay, VouchLimit,
    VouchRecord, VouchStatus, Vouching, VouchingKeyState, VouchingRefusal,
};
use coven_foundation::clock::Clock;
use std::time::SystemTime;

/// When a vouch of the relay ends first, in seconds.
const END: u64 = 90 * 24 * 60 * 60;

/// What the phone's store keeps and shows.
struct Kept {
    saved: Mutex<SavedVouch>,
    reading: watch::Sender<Reading>,
    /// Each status that differs from the one before.
    shown: watch::Sender<Vec<VouchStatus>>,
    /// How often the phone began to wait.
    waits: Count,
    /// How often the person retried.
    retries: Count,
    /// How often the phone reached a network.
    networks: Count,
}

/// What becomes of a read of the phone's store.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reading {
    Answers,
    /// It fails.
    Fails,
    /// Another call of the store comes first.
    Waits,
}

#[async_trait::async_trait]
impl VouchRecord for Kept {
    async fn saved(&self) -> Result<SavedVouch, StorageError> {
        let mut reading = self.reading.subscribe();
        let now = *reading.wait_for(|reading| *reading != Reading::Waits).await.unwrap();
        match now {
            Reading::Fails => Err(StorageFailure::Encoding.into()),
            _ => Ok(*lock_unpoisoned(&self.saved)),
        }
    }
    async fn save(&self, saved: SavedVouch) -> Result<(), StorageError> {
        *lock_unpoisoned(&self.saved) = saved;
        Ok(())
    }
    fn retries(&self) -> u64 {
        self.retries.count()
    }
    fn networks(&self) -> u64 {
        self.networks.count()
    }
    fn show(&self, status: VouchStatus) {
        self.shown.send_if_modified(|shown| {
            let changes = shown.last() != Some(&status);
            if changes {
                shown.push(status);
            }
            changes
        });
        if status.vouch != RelayVouch::Asking {
            self.waits.raise();
        }
    }
}

impl Kept {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            saved: Mutex::default(),
            reading: watch::channel(Reading::Answers).0,
            shown: watch::channel(Vec::new()).0,
            waits: Count::new(),
            retries: Count::new(),
            networks: Count::new(),
        })
    }

    fn now(&self) -> VouchStatus {
        *self.shown.borrow().last().expect("the phone shows something")
    }

    /// Wait until the phone shows `vouch`.
    async fn shows(&self, vouch: RelayVouch) -> VouchStatus {
        let mut shown = self.shown.subscribe();
        let is = |shown: &Vec<VouchStatus>| shown.last().is_some_and(|last| last.vouch == vouch);
        let heard = within(shown.wait_for(is)).await;
        drop(heard.unwrap_or_else(|| panic!("the phone shows {vouch:?}")).unwrap());
        self.now()
    }

    /// Wait until the phone shows `vouch` after it asked the relay again.
    async fn asks_and_shows(&self, before: usize, vouch: RelayVouch) -> VouchStatus {
        let mut shown = self.shown.subscribe();
        let is = |shown: &Vec<VouchStatus>| {
            shown.len() > before && shown.last().is_some_and(|last| last.vouch == vouch)
        };
        let heard = within(shown.wait_for(is)).await;
        drop(heard.unwrap_or_else(|| panic!("the phone asks and shows {vouch:?}")).unwrap());
        self.now()
    }

    fn count(&self) -> usize {
        self.shown.borrow().len()
    }
}

/// Ana's Mac with the relay on, and her phone, whose app keeps a key that the
/// relay doesn't know at first.
struct Household {
    mac: Mac,
    server: ComputerServer,
    relay: Arc<TestRelay>,
    paths: Arc<Paths>,
    key: Arc<TestKey>,
    kept: Arc<Kept>,
    phone: Phone,
}

impl Household {
    /// One whose phone reaches the Mac at home, where `home` is true.
    async fn new(home: bool, prepare: impl FnOnce(&Mac, &TestRelay)) -> Self {
        Self::serving(relayed(), home, prepare).await
    }

    /// One whose Mac serves as `options` says.
    async fn serving(
        options: ServingOptions,
        home: bool,
        prepare: impl FnOnce(&Mac, &TestRelay),
    ) -> Self {
        let mac = Mac::new().await;
        let relay = TestRelay::new();
        relay.vouches_end(END);
        let on = options.relay;
        let server = mac.serve_through(options, Some(relay.named())).await.unwrap();
        mac.stands(if on { RelayServing::NoVouch } else { RelayServing::Off }).await;
        let lead = if home { Lead::To(server.served.clone()) } else { Lead::Refuses };
        let paths = Paths::new(&[(HOME, lead), (AWAY, Lead::Refuses)]);
        let (key, kept) = (TestKey::new(), Kept::new());
        prepare(&mac, &relay);
        let phone = open(&mac, &server, &relay, &paths, &key, &kept).await;
        Self { mac, server, relay, paths, key, kept, phone }
    }

    /// One whose phone is at home as the person turns the relay on. The Mac has the
    /// phone's id, and waits for the relay, and the phone asked for no vouch yet.
    async fn turned_on() -> Self {
        let off = ServingOptions { relay: false, ..relayed() };
        let house = Self::serving(off, true, |_, relay| {
            relay.answer_computers(RelayAnswers::Waits);
        })
        .await;
        house.phone.asks().await.unwrap();
        house.kept.shows(RelayVouch::Off).await;
        house.server.tell(&relayed(), None).await.unwrap();
        house.gives_its_id().await;
        house
    }

    /// The Mac has the phone's id, and the phone asked the relay for no vouch yet.
    async fn gives_its_id(&self) {
        self.server.served.agreements.until_given().await;
        // The Mac answers this one after the phone's id.
        self.phone.asks().await.unwrap();
        assert_eq!(self.heard(), [48]);
    }

    /// One whose phone vouches.
    async fn vouched() -> Self {
        let house = Self::new(true, |_, _| {}).await;
        house.kept.shows(RelayVouch::Valid).await;
        house.heard();
        house
    }

    /// The store on the phone closes and opens again.
    async fn reopen(self) -> Self {
        let Self { mac, server, relay, paths, key, kept, phone } = self;
        drop(phone);
        kept.shown.send_modify(Vec::clear);
        let phone = open(&mac, &server, &relay, &paths, &key, &kept).await;
        Self { mac, server, relay, paths, key, kept, phone }
    }

    fn lead(&self, home: bool) {
        let mac = Lead::To(self.server.served.clone());
        self.paths.lead(HOME, if home { mac } else { Lead::Refuses });
    }

    fn heard(&self) -> Vec<u8> {
        self.relay.take_heard_of_phones()
    }

    /// Let the time pass up to `at`. The Mac hears nothing of the relay in a step
    /// that long, so it connects to the relay again, and then stands as `relay`
    /// says.
    async fn until(&self, at: SystemTime, relay: RelayServing) {
        self.mac.clock.set(at - Duration::from_secs(10));
        self.mac.stands(RelayServing::Unreachable).await;
        self.mac.clock.advance(Duration::from_secs(1));
        self.mac.stands(relay).await;
        self.mac.clock.set(at);
    }

    /// The phone's connections end, and it connects again.
    async fn connects_again(&self) {
        self.phone.network.join(false);
        self.phone.asks().await.unwrap();
    }

    /// The phone's id at the relay.
    fn id(&self) -> PhoneId {
        lock_unpoisoned(&self.kept.saved).phone.expect("the phone has a key")
    }

    fn vouch_ends(&self) -> Option<u64> {
        self.relay.vouch_of(&self.mac.keys.public(), self.id())
    }

    /// Wait until the phone did what each connection, report and time so far asks of
    /// it, and waits for the next one.
    async fn settle(&self) {
        let mut waits = self.kept.waits.watch();
        waits.read();
        // The phone looks at each of them again.
        self.phone.reach.try_better();
        within(waits.changed()).await.expect("the phone waits").unwrap();
    }

    /// The phone reaches a network, which is a report.
    fn reaches_a_network(&self) {
        self.kept.networks.raise();
        self.mac.reports.raise();
    }

    /// The person retries everything now, which is a report too.
    fn retries(&self) {
        self.kept.retries.raise();
        self.mac.reports.raise();
    }
}

async fn open(
    mac: &Mac,
    server: &ComputerServer,
    relay: &Arc<TestRelay>,
    paths: &Arc<Paths>,
    key: &Arc<TestKey>,
    kept: &Arc<Kept>,
) -> Phone {
    let list = server.serving().unwrap().addresses;
    let vouching = Vouching { key: key.clone(), record: kept.clone() };
    Phone::vouching(mac, paths, list, Opened::Store, Some(relay.named()), Some(vouching)).await
}

fn seconds(at: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(at)
}

/// At home the phone vouches by itself, and away it reaches the Mac through the
/// relay.
#[tokio::test]
async fn a_phone_at_home_vouches_and_reaches_the_computer_away() {
    let house = Household::new(true, |_, _| {}).await;
    let valid = house.kept.shows(RelayVouch::Valid).await;
    assert_eq!((valid.until, valid.next), (Some(seconds(END)), None));
    assert_eq!(house.heard(), [48, 49]);
    house.mac.stands(RelayServing::Open).await;
    house.lead(false);
    house.connects_again().await;
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
    assert!(house.mac.bugs.take().is_empty());
}

/// The Mac doesn't know the phone yet, and nothing leads to it. The phone asks
/// again once it is at home, and once a day.
#[tokio::test]
async fn a_phone_that_the_computer_does_not_know_needs_a_connection() {
    let house = Household::new(false, |_, _| {}).await;
    let needs = house.kept.shows(RelayVouch::NeedsConnection).await;
    assert_eq!(needs.next, Some(house.mac.clock.now() + DAY));
    assert_eq!(house.heard(), [48, 49]);
    let before = house.kept.count();
    house.until(needs.next.unwrap(), RelayServing::NoVouch).await;
    house.kept.asks_and_shows(before, RelayVouch::NeedsConnection).await;
    assert_eq!(house.heard(), [49]);
    house.lead(true);
    house.phone.asks().await.unwrap();
    house.kept.shows(RelayVouch::Valid).await;
}

/// The phone renews from 60 days before the end, on a connection to the Mac
/// alone, also after its store was closed.
#[tokio::test]
async fn a_vouch_is_renewed_sixty_days_before_its_end() {
    let house = Household::vouched().await;
    house.mac.clock.set(seconds(END) - 60 * DAY - Duration::from_secs(1));
    house.connects_again().await;
    house.settle().await;
    assert!(house.heard().is_empty());
    let house = house.reopen().await;
    house.kept.shows(RelayVouch::Valid).await;
    house.relay.vouches_end(2 * END);
    house.mac.clock.advance(Duration::from_secs(1));
    house.connects_again().await;
    while house.kept.now().until != Some(seconds(2 * END)) {
        house.kept.asks_and_shows(house.kept.count(), RelayVouch::Valid).await;
    }
    assert_eq!(house.heard(), [50]);
    assert_eq!(house.vouch_ends(), Some(2 * END));
}

/// A renewal that fails leaves the vouch as it is, and its end beside the failure.
#[tokio::test]
async fn a_renewal_that_fails_keeps_the_end() {
    let house = Household::vouched().await;
    house.relay.answer_phones([Some((4005, 0))]);
    house.mac.clock.set(seconds(END) - 60 * DAY);
    house.connects_again().await;
    let failed = house.kept.shows(RelayVouch::Unanswered).await;
    assert_eq!(failed.until, Some(seconds(END)));
    assert_eq!(failed.next, Some(house.mac.clock.now() + Duration::from_secs(60)));
    house.mac.clock.advance(Duration::from_secs(60));
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [50, 50]);
}

/// A vouch that ended makes way for a new one, with no way to the Mac but the
/// relay.
#[tokio::test]
async fn a_vouch_that_ended_is_asked_for_again_through_the_relay_alone() {
    let house = Household::vouched().await;
    house.lead(false);
    house.phone.network.join(false);
    house
        .relay
        .drop_vouch(&house.mac.keys.public(), lock_unpoisoned(&house.kept.saved).phone.unwrap());
    house.mac.stands(RelayServing::NoVouch).await;
    house.relay.vouches_end(3 * END);
    house.until(seconds(END), RelayServing::NoVouch).await;
    while house.kept.now().until != Some(seconds(3 * END)) {
        house.kept.asks_and_shows(house.kept.count(), RelayVouch::Valid).await;
    }
    assert_eq!(house.heard(), [49]);
    // The relay said before that the Mac isn't there, and has its wait for that.
    house.mac.clock.advance(Duration::from_secs(60));
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
}

/// The phone's first connection opens while its store still reads what it kept. The
/// phone gives its id there too, and so hears that the relay ended its vouch.
#[tokio::test]
async fn a_connection_that_opens_first_gets_the_id_too() {
    let house = Household::vouched().await;
    house.relay.drop_vouch(&house.mac.keys.public(), house.id());
    house.mac.stands(RelayServing::NoVouch).await;
    house.kept.reading.send_replace(Reading::Waits);
    let house = house.reopen().await;
    house.phone.asks().await.unwrap();
    let opened = house.phone.reach.opens();
    house.kept.reading.send_replace(Reading::Answers);
    house.kept.shows(RelayVouch::Valid).await;
    while house.vouch_ends().is_none() {
        house.settle().await;
    }
    assert_eq!(house.heard(), [49]);
    assert_eq!(house.phone.reach.opens(), opened);
}

/// The phone's store can't read what it kept, which can be a limit of the relay's.
/// The phone asks the relay nothing until the store reads it.
#[tokio::test]
async fn a_record_that_is_not_read_asks_the_relay_nothing() {
    let house = Household::vouched().await;
    house.kept.reading.send_replace(Reading::Fails);
    let house = house.reopen().await;
    for minutes in [1, 2] {
        let shown = house.kept.shows(RelayVouch::Unanswered).await;
        let wait = Duration::from_secs(60 * minutes);
        assert_eq!((shown.until, shown.next), (None, Some(house.mac.clock.now() + wait)));
        let before = house.kept.count();
        house.mac.clock.advance(wait);
        if minutes == 1 {
            house.kept.asks_and_shows(before, RelayVouch::Unanswered).await;
        }
        house.kept.reading.send_replace(if minutes == 1 {
            Reading::Fails
        } else {
            Reading::Answers
        });
    }
    let valid = house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(valid.until, Some(seconds(END)));
    assert!(house.heard().is_empty());
}

/// The phone's store can't read what it kept, and the person has the relay off. The
/// phone shows that, and no failure, until the relay is on.
#[tokio::test]
async fn a_record_that_is_not_read_is_no_failure_while_the_mark_is_down() {
    let house = Household::vouched().await;
    let off = ServingOptions { relay: false, ..relayed() };
    house.server.tell(&off, None).await.unwrap();
    house.kept.shows(RelayVouch::Off).await;
    house.kept.reading.send_replace(Reading::Fails);
    let house = house.reopen().await;
    let shown = house.kept.shows(RelayVouch::Off).await;
    assert_eq!((shown.until, shown.next), (None, None));
    house.phone.asks().await.unwrap();
    house.server.tell(&relayed(), None).await.unwrap();
    let shown = house.kept.shows(RelayVouch::Unanswered).await;
    assert_eq!(shown.next, Some(house.mac.clock.now() + Duration::from_secs(60)));
}

/// The Mac fails to keep the id that the phone gives on a new connection. The phone
/// gives it again on the same connection, after a minute.
#[tokio::test]
async fn an_id_that_the_computer_failed_to_keep_is_given_again() {
    let house = Household::vouched().await;
    house.relay.drop_vouch(&house.mac.keys.public(), house.id());
    house.mac.stands(RelayServing::NoVouch).await;
    house.mac.rule.unregistered.store(true, Ordering::SeqCst);
    house.connects_again().await;
    house.settle().await;
    let opened = house.phone.reach.opens();
    house.mac.rule.unregistered.store(false, Ordering::SeqCst);
    // The phone's passes keep the connection in use.
    house.mac.clock.advance(Duration::from_secs(30));
    house.phone.asks().await.unwrap();
    house.settle().await;
    assert!(house.heard().is_empty());
    house.mac.clock.advance(Duration::from_secs(30));
    while house.vouch_ends().is_none() {
        house.settle().await;
    }
    assert_eq!(house.heard(), [49]);
    assert_eq!(house.phone.reach.opens(), opened);
}

/// The relay ended the vouch before its time. The phone hears so from the Mac on
/// its next connection, and not before.
#[tokio::test]
async fn a_vouch_that_ended_early_is_asked_for_on_the_next_connection() {
    let house = Household::vouched().await;
    let phone = lock_unpoisoned(&house.kept.saved).phone.unwrap();
    house.relay.drop_vouch(&house.mac.keys.public(), phone);
    house.mac.stands(RelayServing::NoVouch).await;
    house.settle().await;
    assert!(house.heard().is_empty());
    let before = house.kept.count();
    house.connects_again().await;
    house.kept.asks_and_shows(before + 1, RelayVouch::Valid).await;
    assert_eq!(house.heard(), [49]);
    assert_eq!(house.vouch_ends(), Some(END));
}

/// The phone hears that it vouches before the Mac hears the relay's list, and connects
/// to the Mac meanwhile. The vouch goes on, and the phone asks for no other one.
#[tokio::test]
async fn a_connection_before_the_relays_list_keeps_the_vouch() {
    let house = Household::new(true, |mac, relay| relay.hold_lists(&mac.keys.public())).await;
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [48, 49]);
    house.connects_again().await;
    house.settle().await;
    assert!(house.heard().is_empty());
    assert_eq!(house.kept.now().until, Some(seconds(END)));
    house.relay.send_lists(&house.mac.keys.public());
    house.mac.stands(RelayServing::Open).await;
    house.connects_again().await;
    house.settle().await;
    assert!(house.heard().is_empty());
}

/// The phone is revoked, and it has an end in its store that is still to come. It
/// asks once, and a later connection asks nothing more until the app says so.
#[tokio::test]
async fn a_revoked_phone_asks_once() {
    let house = Household::vouched().await;
    let phone = lock_unpoisoned(&house.kept.saved).phone.unwrap();
    house.relay.answer_phones([Some((4027, 0))]);
    house.relay.drop_vouch(&house.mac.keys.public(), phone);
    house.mac.stands(RelayServing::NoVouch).await;
    for _ in 0..2 {
        house.connects_again().await;
        let revoked = house.kept.shows(RelayVouch::Revoked).await;
        assert_eq!((revoked.until, revoked.next), (None, None));
        house.settle().await;
    }
    assert_eq!(house.heard(), [49]);
    assert_eq!(house.key.state(), VouchingKeyState::Refused(VouchingRefusal::Revoked));
    house.key.try_again();
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [48, 49]);
}

/// While the person has the relay off, the phone neither asks nor fails.
#[tokio::test]
async fn a_list_whose_mark_is_down_asks_the_relay_nothing() {
    let house = Household::vouched().await;
    let off = ServingOptions { relay: false, ..relayed() };
    house.server.tell(&off, None).await.unwrap();
    let shown = house.kept.shows(RelayVouch::Off).await;
    assert_eq!((shown.until, shown.next), (Some(seconds(END)), None));
    house.mac.clock.set(seconds(END) - 30 * DAY);
    house.connects_again().await;
    house.settle().await;
    assert!(house.heard().is_empty());
    house.server.tell(&relayed(), None).await.unwrap();
    house.relay.vouches_end(2 * END);
    house.kept.shows(RelayVouch::Valid).await;
    house.connects_again().await;
    while house.kept.now().until != Some(seconds(2 * END)) {
        house.kept.asks_and_shows(house.kept.count(), RelayVouch::Valid).await;
    }
}

/// Ana turns the relay on while her phone is at home. The phone hears so before the
/// Mac is connected to the relay, and vouches once the Mac is.
#[tokio::test]
async fn a_phone_vouches_once_the_computer_reached_the_relay() {
    let house = Household::turned_on().await;
    house.relay.answer_computers(RelayAnswers::Well);
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [49]);
}

/// Ana turns the relay off and on again while the relay enrolls her phone's key. The
/// Mac's connection from before is still closing as the phone gives its id, and the phone
/// vouches once the Mac is connected again.
#[tokio::test]
async fn a_phone_vouches_once_the_computer_reached_the_relay_again() {
    let house = Household::new(true, |_, relay| {
        relay.hold_ends(true);
        relay.answer_phone_connections(RelayAnswers::Waits);
    })
    .await;
    house.phone.asks().await.unwrap();
    let off = ServingOptions { relay: false, ..relayed() };
    house.server.tell(&off, None).await.unwrap();
    house.relay.until(|relay| !relay.has(&house.mac.keys.public())).await;
    house.server.tell(&relayed(), None).await.unwrap();
    house.relay.answer_phone_connections(RelayAnswers::Well);
    house.gives_its_id().await;
    house.relay.hold_ends(false);
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [49]);
}

/// The Mac can't reach the relay that Ana turned on, or the relay says nothing to it
/// for 30 seconds. The phone asks the relay then, which says that the Mac isn't there.
async fn a_computer_that_does_not_reach_the_relay_holds_up_no_phone(
    answers: RelayAnswers,
    seconds: u64,
) {
    let house = Household::turned_on().await;
    house.relay.answer_computers(answers);
    house.mac.clock.advance(Duration::from_secs(seconds));
    house.kept.shows(RelayVouch::Unanswered).await;
    assert_eq!(house.heard(), [49]);
}

coven_foundation::test_cases! {
    tokio::test;
    a_computer_that_does_not_reach_the_relay_holds_up_no_phone;
    a_relay_that_refuses_the_computer_holds_up_no_phone(RelayAnswers::Closes(4005, 0), 0);
    a_relay_that_says_nothing_holds_up_no_phone(RelayAnswers::Waits, 30);
}

/// Ana removes the phone while the Mac's answer to its id waits for the relay. The
/// phone hears so at once, and asks the relay nothing.
#[tokio::test]
async fn a_phone_that_waits_for_its_answer_hears_its_stop() {
    let house = Household::turned_on().await;
    let keys = lock_unpoisoned(&house.phone.said.keys).iter().map(copy).collect::<Vec<_>>();
    let stop = ComputerStop { kind: ComputerStopKind::DeviceRemoved, slot: NonZeroU64::MIN };
    house.mac.rule.now(&keys[0], Standing::Stopped(stop));
    house.kept.shows(RelayVouch::Unanswered).await;
    assert_eq!(lock_unpoisoned(&house.phone.said.stopped).first(), Some(&stop));
    assert!(house.heard().is_empty());
}

/// A vouch that ends while the relay is off isn't shown after its end.
#[tokio::test]
async fn a_vouch_ends_while_the_mark_is_down() {
    let house = Household::vouched().await;
    let off = ServingOptions { relay: false, ..relayed() };
    house.server.tell(&off, None).await.unwrap();
    assert_eq!(house.kept.shows(RelayVouch::Off).await.until, Some(seconds(END)));
    let before = house.kept.count();
    house.mac.clock.set(seconds(END));
    let ended = house.kept.asks_and_shows(before, RelayVouch::Off).await;
    assert_eq!((ended.until, ended.next), (None, None));
    assert!(house.heard().is_empty());
}

/// Nobody answers. The phone waits a minute, and twice as long after each try up
/// to an hour. Another network ends a wait, and so does the person's retry.
#[tokio::test]
async fn an_unanswered_try_waits_longer_each_time() {
    let silent = [None; 9].map(|_: Option<()>| Some((4005, 0)));
    let house = Household::new(true, |_, relay| relay.answer_phones(silent)).await;
    for minutes in [1, 2, 4, 8, 16, 32, 60] {
        let shown = house.kept.shows(RelayVouch::Unanswered).await;
        let at = house.mac.clock.now() + Duration::from_secs(60 * minutes);
        assert_eq!(shown.next, Some(at));
        let before = house.kept.count();
        house.mac.clock.advance(Duration::from_secs(60 * minutes - 1));
        house.connects_again().await;
        house.settle().await;
        assert_eq!(house.kept.count(), before, "a connection ends no such wait");
        house.mac.clock.advance(Duration::from_secs(1));
        house.kept.asks_and_shows(before + 1, RelayVouch::Unanswered).await;
    }
    house.kept.shows(RelayVouch::Unanswered).await;
    let before = house.kept.count();
    house.mac.reports.raise();
    house.settle().await;
    assert_eq!(house.kept.count(), before, "that the person needs the Mac ends no such wait");
    house.reaches_a_network();
    house.kept.asks_and_shows(before + 1, RelayVouch::Unanswered).await;
    house.retries();
    house.kept.shows(RelayVouch::Valid).await;
}

/// A limit that ends at a time of the relay's holds the phone over a restart, and
/// no report ends it.
async fn a_limit_with_a_time_outlasts_the_open_store(
    code: u16,
    vouch: RelayVouch,
    limit: VouchLimit,
) {
    let until = Some(seconds(1000));
    let house = Household::new(true, |_, relay| relay.answer_phones([Some((code, 1000))])).await;
    assert_eq!(house.kept.shows(vouch).await.next, until);
    assert_eq!(lock_unpoisoned(&house.kept.saved).held, Some((limit, seconds(1000))));
    house.heard();
    let house = house.reopen().await;
    assert_eq!(house.kept.shows(vouch).await.next, until);
    house.retries();
    house.settle().await;
    assert!(house.heard().is_empty());
    house.until(seconds(1000), RelayServing::NoVouch).await;
    house.kept.shows(RelayVouch::Valid).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_limit_with_a_time_outlasts_the_open_store;
    an_hours_requests_outlast_the_open_store(
        4032, RelayVouch::TooManyRequests, VouchLimit::Requests
    );
    a_months_computers_outlast_the_open_store(
        4034, RelayVouch::TooManyComputers, VouchLimit::Computers
    );
}

/// By the phone's clock, which is ahead, the relay's time is over as it arrives. The
/// phone asks once, and then waits for an hour.
#[tokio::test]
async fn a_limit_whose_time_is_over_asks_once() {
    let house = Household::new(true, |_, relay| relay.answer_phones([Some((4032, 50))])).await;
    let shown = house.kept.shows(RelayVouch::TooManyRequests).await;
    assert_eq!(shown.next, Some(house.mac.clock.now() + Duration::from_secs(3600)));
    house.settle().await;
    assert_eq!(house.heard(), [48]);
}

/// The person deletes another store on the phone and asks again. The place of that
/// store at the relay isn't free yet, so the phone asks again soon.
#[tokio::test]
async fn a_place_is_taken_soon_after_it_is_free() {
    let refuses = [Some((4033, 90_000_000)); 2];
    let house = Household::new(true, |_, relay| relay.answer_phones(refuses)).await;
    let minutes = |minutes: u64| Some(house.mac.clock.now() + Duration::from_secs(60 * minutes));
    let shown = house.kept.shows(RelayVouch::TooManyComputers).await;
    assert_eq!(shown.next, minutes(1));
    assert_eq!(lock_unpoisoned(&house.kept.saved).held, None);
    house.heard();
    house.mac.reports.raise();
    house.settle().await;
    assert!(house.heard().is_empty(), "no other report frees a place");
    let before = house.kept.count();
    house.retries();
    let shown = house.kept.asks_and_shows(before + 1, RelayVouch::TooManyComputers).await;
    assert_eq!(shown.next, minutes(2));
    house.until(shown.next.unwrap(), RelayServing::NoVouch).await;
    house.kept.shows(RelayVouch::Valid).await;
}

/// The Mac takes no id from a restored phone that is yet to be registered. The
/// phone asks the relay nothing until then.
#[tokio::test]
async fn a_phone_vouches_once_it_is_registered() {
    let unregistered =
        |mac: &Mac, _: &TestRelay| mac.rule.unregistered.store(true, Ordering::SeqCst);
    let house = Household::new(true, unregistered).await;
    house.kept.shows(RelayVouch::Unanswered).await;
    assert_eq!(house.heard(), [48]);
    house.mac.rule.unregistered.store(false, Ordering::SeqCst);
    house.mac.clock.advance(Duration::from_secs(60));
    house.kept.shows(RelayVouch::Valid).await;
    assert_eq!(house.heard(), [49]);
}

/// The Mac can't keep the phone's id, so the phone asks the relay nothing yet.
#[tokio::test]
async fn a_computer_that_does_not_keep_the_id_is_asked_again() {
    let house = Household::new(false, |_, _| {}).await;
    house.kept.shows(RelayVouch::NeedsConnection).await;
    house.heard();
    // A folder where the file belongs: no file can take its place.
    let file = house.mac.lock.kept_storage().path().join(".coven-relay-phones");
    std::fs::create_dir(&file).unwrap();
    house.lead(true);
    house.phone.asks().await.unwrap();
    house.kept.shows(RelayVouch::Unanswered).await;
    assert!(house.heard().is_empty());
    std::fs::remove_dir(&file).unwrap();
    house.mac.clock.advance(Duration::from_secs(60));
    house.kept.shows(RelayVouch::Valid).await;
}

/// Ana removes the phone while the relay carries its idle connection. The phone
/// hears so on its next one, and then the Mac ends its vouch.
#[tokio::test]
async fn a_removed_phone_hears_its_stop_before_its_vouch_ends() {
    let house = Household::vouched().await;
    house.lead(false);
    house.connects_again().await;
    assert_eq!(house.phone.reach.route(), ComputerRoute::Relay);
    let keys = lock_unpoisoned(&house.phone.said.keys).iter().map(copy).collect::<Vec<_>>();
    let stop = ComputerStop { kind: ComputerStopKind::DeviceRemoved, slot: NonZeroU64::MIN };
    house.mac.rule.now(&keys[0], Standing::Stopped(stop));
    house.phone.moves_to(ComputerRoute::None).await;
    assert!(house.vouch_ends().is_some());
    house.phone.asks().await.unwrap_err();
    assert_eq!(lock_unpoisoned(&house.phone.said.stopped).first(), Some(&stop));
    let phone = lock_unpoisoned(&house.kept.saved).phone.unwrap();
    let computer = house.mac.keys.public();
    house.relay.until(|relay| relay.vouch_of(&computer, phone).is_none()).await;
}
