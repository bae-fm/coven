//! Ana's phone reaches her Mac at home and away: which address carries its
//! connections, what the Mac tells of its addresses, and what the app finds.

use super::*;
use crate::computer::{ComputerFinder, ComputerRoute, FoundAddresses};
use coven_foundation::network_watch::{NetworkSource, NetworkWatch, TestNetwork};
use coven_foundation::task::spawn_owned;
use tokio::sync::mpsc;

pub(super) const HOME: &str = "192.168.1.20:4710";
pub(super) const AWAY: &str = "household.example.net:4710";
/// Another address on the home network.
pub(super) const MOVED: &str = "192.168.1.30:4710";

/// Where an address leads on a test's network.
#[derive(Clone)]
pub(super) enum Lead {
    To(Arc<Served>),
    Refuses,
    /// Its name isn't found.
    NotFound,
    /// Nothing answers, until the address leads elsewhere.
    Silent,
}

/// The networks between the phone and the computers, which a test drives.
pub(super) struct Paths {
    leads: watch::Sender<HashMap<&'static str, Lead>>,
    dialed: watch::Sender<Vec<String>>,
}

impl Paths {
    pub(super) fn new(leads: &[(&'static str, Lead)]) -> Arc<Self> {
        let leads = watch::channel(leads.iter().cloned().collect()).0;
        Arc::new(Self { leads, dialed: watch::channel(Vec::new()).0 })
    }
    pub(super) fn lead(&self, address: &'static str, lead: Lead) {
        self.leads.send_modify(|leads| drop(leads.insert(address, lead)));
    }
    pub(super) fn dials(&self, address: &str) -> usize {
        self.dialed.borrow().iter().filter(|dialed| *dialed == address).count()
    }
    /// Wait until `address` was dialed `times` times.
    pub(super) async fn dialed(&self, address: &str, times: usize) {
        let mut dialed = self.dialed.subscribe();
        let enough = |dialed: &Vec<String>| dialed.iter().filter(|at| *at == address).count();
        let heard = within(dialed.wait_for(|dialed| enough(dialed) >= times)).await;
        drop(heard.expect("the phone dials the address").unwrap());
    }
}

#[async_trait::async_trait]
impl ComputerDialer for Paths {
    async fn dial(&self, address: &ComputerAddress) -> Result<Box<dyn ByteStream>, DialError> {
        let address = address.to_string();
        self.dialed.send_modify(|dialed| dialed.push(address.clone()));
        let mut leads = self.leads.subscribe();
        loop {
            let lead = leads.borrow_and_update().get(address.as_str()).cloned();
            match lead {
                Some(Lead::To(served)) => return Ok(Pipe { served, unread: DATA_LIMIT }.open()),
                Some(Lead::Silent) => leads.changed().await.unwrap(),
                Some(Lead::NotFound) => {
                    return Err(DialError::Lookup(io::Error::other("no such name")))
                }
                Some(Lead::Refuses) | None => {
                    return Err(DialError::Connect(io::ErrorKind::ConnectionRefused.into()))
                }
            }
        }
    }
}

/// The app's finder, whose one search a test has find addresses.
struct Finds(Mutex<Option<mpsc::UnboundedReceiver<ComputerAddress>>>);

impl ComputerFinder for Finds {
    fn look(&self, _computer: ComputerKey) -> FoundAddresses {
        match lock_unpoisoned(&self.0).take() {
            Some(finds) => Box::pin(futures_util::stream::unfold(finds, |mut finds| async {
                finds.recv().await.map(|address| (address, finds))
            })),
            None => Box::pin(futures_util::stream::pending()),
        }
    }
}

/// How a phone reaches the computer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Opened {
    /// Its store is open.
    Store,
    /// It restores, joins or pairs.
    Bootstrap,
}

/// Ana's phone.
pub(super) struct Phone {
    pub(super) storage: Arc<StorageConnection>,
    pub(super) said: Arc<Said>,
    pub(super) reach: Arc<ComputerReach>,
    pub(super) network: TestNetwork,
    finds: mpsc::UnboundedSender<ComputerAddress>,
    _watch: NetworkWatch,
}

impl Phone {
    async fn new(mac: &Mac, paths: &Arc<Paths>, list: AddressList, opened: Opened) -> Self {
        Self::through(mac, paths, list, opened, None).await
    }

    /// A phone whose app names `relay`.
    pub(super) async fn through(
        mac: &Mac,
        paths: &Arc<Paths>,
        list: AddressList,
        opened: Opened,
        relay: Option<Relay>,
    ) -> Self {
        Self::vouching(mac, paths, list, opened, relay, None).await
    }

    /// A phone that vouches for the computer at `relay` with `vouching`.
    pub(super) async fn vouching(
        mac: &Mac,
        paths: &Arc<Paths>,
        list: AddressList,
        opened: Opened,
        relay: Option<Relay>,
        vouching: Option<Vouching>,
    ) -> Self {
        let network = TestNetwork::new(true, false);
        let bugs: BugSinkRef = mac.bugs.clone();
        let watch = NetworkWatch::start(&NetworkSource::Test(network.clone()), &bugs).unwrap();
        let (finds, found) = mpsc::unbounded_channel();
        let finder = Some(Arc::new(Finds(Mutex::new(Some(found)))) as Arc<dyn ComputerFinder>);
        let reach = match opened {
            Opened::Store => ComputerReach::of_store(
                finder,
                relay,
                vouching,
                mac.reports.watch(),
                watch.view(),
                mac.clock.clone(),
                bugs.clone(),
            ),
            Opened::Bootstrap => ComputerReach::of_bootstrap(
                finder,
                relay,
                watch.view(),
                mac.clock.clone(),
                bugs.clone(),
            ),
        };
        let (searched, computer) = (reach.clone(), mac.keys.public());
        let search = async move { match searched.look(computer, || {}).await {} };
        drop(spawn_owned("look for the computer", bugs, search, |_| async {}));
        let keys = MemberKeys::generate().unwrap();
        mac.rule.now(&keys, Standing::Inside);
        let said = mac.said_through(reach.clone(), &[&keys], None);
        let storage = mac.device_knowing(paths.clone(), &said, list).await;
        Self { storage, said, reach, network, finds, _watch: watch }
    }

    /// Ask the computer for one thing.
    pub(super) async fn asks(&self) -> Result<(), StorageFailure> {
        match self.storage.status(&slot(1)).await {
            Ok(None) => Ok(()),
            Ok(Some(stored)) => panic!("nobody stored {stored:?}"),
            Err(error) => Err(error.failure()),
        }
    }

    /// Wait until `done` says that the way is as the test wants it.
    pub(super) async fn until(&self, done: impl Fn(&Self) -> bool) {
        let mut way = self.reach.follow();
        let waited = async {
            while !done(self) {
                way.changed().await;
            }
        };
        within(waited).await.expect("the way changes");
    }

    pub(super) async fn moves_to(&self, route: ComputerRoute) {
        self.until(|phone| phone.reach.route() == route).await;
    }

    /// The address list that the phone has.
    pub(super) fn list(&self) -> AddressList {
        let StorageConfig::OwnComputer { addresses, .. } = self.storage.config() else {
            panic!("a computer's location");
        };
        addresses.expect("the phone knows the addresses")
    }

    pub(super) fn finds(&self, address: &str) {
        self.finds.send(address.parse().unwrap()).unwrap();
    }
}

/// How the Mac serves with these addresses.
pub(super) fn at(local: &[&str], external: Option<&str>) -> ServingOptions {
    ServingOptions {
        local: local.iter().map(|text| text.parse().unwrap()).collect(),
        external: external.map(|text| text.parse().unwrap()),
        ..options()
    }
}

/// Ana's Mac as it serves with [`HOME`] and [`AWAY`], and her phone, which
/// knows both. They lead where `home` and `away` say.
struct Household {
    mac: Mac,
    server: ComputerServer,
    paths: Arc<Paths>,
    phone: Phone,
}

/// Where one of the Mac's addresses leads as a test begins.
#[derive(Clone, Copy)]
enum First {
    Mac,
    Refuses,
    NotFound,
    Silent,
}

impl Household {
    async fn new(home: First, away: First, opened: Opened) -> Self {
        let mac = Mac::new().await;
        let server = mac.serve_as(at(&[HOME], Some(AWAY))).await.unwrap();
        let lead = |first| match first {
            First::Mac => Lead::To(server.served.clone()),
            First::Refuses => Lead::Refuses,
            First::NotFound => Lead::NotFound,
            First::Silent => Lead::Silent,
        };
        let paths = Paths::new(&[(HOME, lead(home)), (AWAY, lead(away))]);
        let list = server.serving().unwrap().addresses;
        let phone = Phone::new(&mac, &paths, list, opened).await;
        Self { mac, server, paths, phone }
    }

    async fn open(home: First, away: First) -> Self {
        Self::new(home, away, Opened::Store).await
    }

    fn to_mac(&self) -> Lead {
        Lead::To(self.server.served.clone())
    }
}

#[tokio::test]
async fn both_kinds_answer_and_the_local_one_carries_the_connection() {
    let house = Household::open(First::Mac, First::Mac).await;
    house.phone.asks().await.unwrap();
    house.phone.moves_to(ComputerRoute::Local).await;
    let dialed = house.paths.dials(AWAY);
    house.phone.asks().await.unwrap();
    assert_eq!(house.paths.dials(AWAY), dialed);
}

#[tokio::test]
async fn the_external_address_carries_the_connection_alone() {
    let house = Household::open(First::Refuses, First::Mac).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
    house.phone.asks().await.unwrap();
    assert_eq!(house.paths.dials(AWAY), 1);
}

/// The external address answers first. The local one answers later, and the
/// next request goes to it.
#[tokio::test]
async fn a_local_address_that_answers_later_takes_the_next_request() {
    let house = Household::open(First::Silent, First::Mac).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
    house.paths.dialed(HOME, 2).await;
    house.paths.lead(HOME, house.to_mac());
    house.phone.moves_to(ComputerRoute::Local).await;
    // No later request needs the external address.
    house.paths.lead(AWAY, Lead::Refuses);
    house.phone.asks().await.unwrap();
    assert_eq!(house.paths.dials(AWAY), 1);
}

/// Ben's phone hears at his office that the router gave the computer another
/// local address, and goes over to it.
#[tokio::test]
async fn a_new_local_address_is_heard_over_the_external_one() {
    let house = Household::open(First::Refuses, First::Mac).await;
    house.phone.asks().await.unwrap();
    house.paths.lead(MOVED, house.to_mac());
    let told = house.server.tell(&at(&[MOVED], Some(AWAY)), None).await.unwrap();
    assert_eq!(told.number(), 2);
    house.phone.moves_to(ComputerRoute::Local).await;
    assert_eq!(house.phone.list(), told);
    assert_eq!(house.phone.said.told.borrow().last(), Some(&told));
    house.phone.asks().await.unwrap();
}

#[tokio::test]
async fn a_new_external_address_is_heard_over_a_local_one() {
    const NEW: &str = "home.example.org:4710";
    let house = Household::open(First::Mac, First::Refuses).await;
    house.phone.asks().await.unwrap();
    let told = house.server.tell(&at(&[HOME], Some(NEW)), None).await.unwrap();
    house.phone.until(|phone| phone.list() == told).await;
    // The phone leaves the house.
    house.paths.lead(HOME, Lead::Refuses);
    house.paths.lead(NEW, house.to_mac());
    house.phone.network.join(false);
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
}

/// The phone hears list 3, and then list 2, which was on its way: it keeps 3.
#[tokio::test]
async fn a_list_that_arrives_late_changes_nothing() {
    let house = Household::open(First::Mac, First::Refuses).await;
    house.phone.asks().await.unwrap();
    let list = |number, local: &str| at(&[local], None).list(1).unwrap().numbered(number);
    let (earlier, later) = (list(2, HOME), list(3, MOVED));
    house.server.served.told.send_replace(later.clone());
    house.phone.until(|phone| phone.list() == later).await;
    house.server.served.told.send_replace(earlier.clone());
    // The computer tells it between two requests.
    house.phone.asks().await.unwrap();
    house.phone.asks().await.unwrap();
    assert!(!house.phone.said.told.borrow().contains(&earlier));
    assert_eq!(house.phone.list(), later);
}

/// Ana restored her Mac from Monday's backup, and the folder's list has an
/// earlier number again. The phone says which one it has, and takes the Mac's.
async fn a_restored_computers_list_reaches_the_phone(since: u64) {
    let mac = Mac::new().await;
    let server = mac.serve_as(at(&[HOME], None)).await.unwrap();
    let monday = server.serving().unwrap().addresses;
    let known = at(&[HOME], Some(AWAY)).list(1).unwrap().numbered(monday.number() + since);
    let paths = Paths::new(&[(HOME, Lead::To(server.served.clone()))]);
    let phone = Phone::new(&mac, &paths, known.clone(), Opened::Store).await;
    phone.asks().await.unwrap();
    let told = server.serving().unwrap().addresses;
    assert_eq!(told, monday.numbered(known.number() + 1));
    assert_eq!(phone.list(), told);
    // A restart goes on from there.
    server.stop().await;
    let server = mac.serve_as(at(&[MOVED], None)).await.unwrap();
    assert_eq!(server.serving().unwrap().addresses.number(), told.number() + 1);
}

coven_foundation::test_cases! {
    tokio::test;
    a_restored_computers_list_reaches_the_phone;
    a_list_with_an_earlier_number_reaches_the_phone(3);
    another_list_with_the_phones_number_reaches_the_phone(0);
}

/// No number is left above the one that this phone says, so the Mac keeps its
/// own and serves the phone.
#[tokio::test]
async fn a_number_that_no_change_reaches_is_not_taken() {
    let mac = Mac::new().await;
    let server = mac.serve_as(at(&[HOME], None)).await.unwrap();
    let list = server.serving().unwrap().addresses;
    let known = list.clone().numbered(u64::MAX);
    let paths = Paths::new(&[(HOME, Lead::To(server.served.clone()))]);
    let phone = Phone::new(&mac, &paths, known, Opened::Store).await;
    phone.asks().await.unwrap();
    assert_eq!(server.serving().unwrap().addresses, list);
}

/// The code had no room for an address. The first connection gives the phone
/// the full list of the same number.
#[tokio::test]
async fn the_full_list_replaces_what_a_code_had_of_it() {
    let mac = Mac::new().await;
    let long = |at: char| format!("{}.{}.com", "a".repeat(60), at.to_string().repeat(60));
    let hosts = [HOME.to_owned(), long('b'), long('c'), long('d')];
    let hosts: Vec<&str> = hosts.iter().map(String::as_str).collect();
    let server = mac.serve_as(at(&hosts, Some(AWAY))).await.unwrap();
    let full = server.serving().unwrap().addresses;
    let shown = full.for_code();
    assert!(!shown.is_full() && shown.number() == full.number());
    let paths = Paths::new(&[(HOME, Lead::To(server.served.clone()))]);
    let phone = Phone::new(&mac, &paths, shown, Opened::Store).await;
    phone.asks().await.unwrap();
    assert_eq!(phone.list(), full);
}

/// At Ben's office another machine has the home address, and can't prove the
/// computer's key.
#[tokio::test]
async fn another_computer_at_a_known_address_counts_as_no_answer() {
    let house = Household::open(First::Refuses, First::Mac).await;
    let another = Mac::new().await;
    let other = another.serve().await;
    house.paths.lead(HOME, Lead::To(other.served.clone()));
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
    house.paths.lead(AWAY, Lead::Refuses);
    house.phone.network.join(false);
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
}

#[tokio::test]
async fn a_found_address_takes_over_from_the_external_one() {
    let house = Household::open(First::Refuses, First::Mac).await;
    house.phone.asks().await.unwrap();
    house.paths.lead(MOVED, house.to_mac());
    house.phone.finds(MOVED);
    house.phone.moves_to(ComputerRoute::Local).await;
    house.phone.asks().await.unwrap();
    // It is no address of the list.
    assert_eq!(house.phone.list().local(), [HOME.parse().unwrap()]);
}

/// No known address leads to the computer. An open store's request fails at
/// once, and the next one after the find succeeds.
#[tokio::test]
async fn a_found_address_reaches_a_computer_that_no_known_one_does() {
    let house = Household::open(First::Refuses, First::Refuses).await;
    assert_eq!(house.phone.asks().await, Err(StorageFailure::ComputerNotReached));
    house.paths.lead(MOVED, house.to_mac());
    house.phone.finds(MOVED);
    house.phone.until(|phone| !phone.reach.found_after(0).is_empty()).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Local);
}

/// The phone goes from the home Wi-Fi to the office's. Its connection led
/// through the home network, so the next request takes a new one.
#[tokio::test]
async fn another_wifi_network_takes_a_new_connection() {
    let house = Household::open(First::Mac, First::Refuses).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Local);
    house.paths.lead(HOME, Lead::Refuses);
    house.paths.lead(AWAY, house.to_mac());
    house.phone.network.join(false);
    assert_eq!(house.phone.reach.route(), ComputerRoute::None);
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
}

/// A download goes on over the connection that it has, as the phone's network
/// changes and a local address takes over.
#[tokio::test]
async fn a_download_finishes_on_the_connection_it_has() {
    let house = Household::open(First::Mac, First::Refuses).await;
    let bytes = vec![7; 4 * DATA_LIMIT];
    house.phone.storage.create(&file(1), &bytes).await.unwrap();
    let mut stream = house.phone.storage.stream_object(&file(1), None).await.unwrap();
    let (mut arrived, mut step) = (0, vec![0; 1024]);
    arrived += stream.read(&mut step).await.unwrap();
    house.phone.network.join(false);
    house.phone.asks().await.unwrap();
    assert_eq!(house.paths.dials(HOME), 2);
    loop {
        match stream.read(&mut step).await.unwrap() {
            0 => break,
            read => arrived += read,
        }
    }
    assert_eq!(arrived, bytes.len());
}

/// The computer closes a connection that waits. The phone notices at once, so
/// what the app shows is true, and the finder looks again.
#[tokio::test]
async fn a_connection_that_the_computer_closes_counts_as_none() {
    let house = Household::open(First::Mac, First::Refuses).await;
    house.phone.asks().await.unwrap();
    assert_eq!(house.phone.reach.route(), ComputerRoute::Local);
    house.mac.clock.advance(Duration::from_secs(300));
    house.phone.moves_to(ComputerRoute::None).await;
}

/// Nothing answers at all: an open store's request gives up after 15 seconds.
#[tokio::test]
async fn silent_addresses_are_given_up() {
    let house = Household::open(First::Silent, First::Silent).await;
    let storage = house.phone.storage.clone();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    house.paths.dialed(AWAY, 1).await;
    house.mac.clock.advance(Duration::from_secs(15));
    let given_up = within(asking).await.unwrap().unwrap();
    assert_eq!(failure(given_up), StorageFailure::ComputerNotReached);
}

/// A code on paper has old addresses. The restore waits for the finder, and
/// goes on at the address it finds.
#[tokio::test]
async fn a_bootstrap_waits_for_the_finder() {
    let house = Household::new(First::Refuses, First::Refuses, Opened::Bootstrap).await;
    let storage = house.phone.storage.clone();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    house.paths.dialed(AWAY, 1).await;
    house.mac.clock.advance(Duration::from_secs(20));
    house.paths.lead(MOVED, house.to_mac());
    house.phone.finds(MOVED);
    assert_eq!(within(asking).await.unwrap().unwrap().unwrap(), None);
}

/// The device is on a network, so what it lacks is the computer, also where no
/// name can be looked up, as while the household's router has no internet.
async fn a_bootstrap_that_finds_nothing_ends_after_a_minute(addresses: First) {
    let house = Household::new(addresses, addresses, Opened::Bootstrap).await;
    let storage = house.phone.storage.clone();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    house.paths.dialed(AWAY, 1).await;
    house.mac.clock.advance(Duration::from_secs(60));
    let given_up = within(asking).await.unwrap().unwrap();
    assert_eq!(failure(given_up), StorageFailure::ComputerNotReached);
}

coven_foundation::test_cases! {
    tokio::test;
    a_bootstrap_that_finds_nothing_ends_after_a_minute;
    a_bootstrap_whose_addresses_refuse_ends_after_a_minute(First::Refuses);
    a_bootstrap_whose_names_are_not_found_ends_after_a_minute(First::NotFound);
}

/// No computer of the household is on a cellular network, so the call doesn't
/// wait for the finder there.
#[tokio::test]
async fn a_bootstrap_on_a_cellular_network_does_not_wait() {
    let house = Household::new(First::Refuses, First::Refuses, Opened::Bootstrap).await;
    house.phone.network.join_cellular();
    let asked = within(house.phone.asks()).await.expect("nothing waits");
    assert_eq!(asked, Err(StorageFailure::ComputerNotReached));
}

/// A restore waits for the finder on a Wi-Fi network that the computer isn't
/// on. The phone moves to cellular, where the external address has its own time
/// to answer.
#[tokio::test]
async fn another_network_gives_the_addresses_their_time_again() {
    let house = Household::new(First::Refuses, First::Refuses, Opened::Bootstrap).await;
    let storage = house.phone.storage.clone();
    let asking = tokio::spawn(async move { storage.status(&slot(1)).await });
    house.paths.dialed(AWAY, 1).await;
    house.mac.clock.advance(Duration::from_secs(20));
    house.paths.lead(AWAY, house.to_mac());
    house.phone.network.join_cellular();
    assert_eq!(within(asking).await.unwrap().unwrap().unwrap(), None);
    assert_eq!(house.phone.reach.route(), ComputerRoute::External);
}

/// A device that heard of no address says so.
#[tokio::test]
async fn a_device_that_knows_no_address_says_so() {
    let house = Household::open(First::Refuses, First::Refuses).await;
    let storage = house.mac.device_at(house.paths.clone(), &house.phone.said, None).await;
    let error = storage.status(&slot(1)).await.unwrap_err();
    let cause = std::error::Error::source(&error).expect("the failure has a cause").to_string();
    assert_eq!(cause, "this device knows no address of the computer that keeps the store");
}

/// The list's number rises with each change, and a new start of the server
/// goes on from it.
#[tokio::test]
async fn the_lists_number_rises_with_each_change() {
    let mac = Mac::new().await;
    let number = |server: &ComputerServer| server.serving().unwrap().addresses.number();
    let server = mac.serve().await;
    assert_eq!(number(&server), 1);
    assert_eq!(server.tell(&options(), None).await.unwrap().number(), 1);
    assert_eq!(server.tell(&at(&[HOME], None), None).await.unwrap().number(), 2);
    let renamed = ServingOptions { name: "Kitchen Mac".into(), ..at(&[HOME], None) };
    assert_eq!(server.tell(&renamed, None).await.unwrap().number(), 3);
    server.stop().await;
    assert_eq!(number(&mac.serve_as(renamed).await.unwrap()), 3);
    assert_eq!(number(&mac.serve().await), 4);
}

/// A computer with many interfaces gives more local addresses than a list has.
#[tokio::test]
async fn devices_hear_the_first_local_addresses() {
    let mac = Mac::new().await;
    let given: Vec<String> = (1..=17).map(|at| format!("10.0.0.{at}:4710")).collect();
    let given: Vec<&str> = given.iter().map(String::as_str).collect();
    let server = mac.serve_as(at(&given, None)).await.unwrap();
    let told = server.serving().unwrap().addresses;
    let told: Vec<String> = told.local().iter().map(ToString::to_string).collect();
    assert_eq!(told, given[..16]);
}

/// An address list that can't be read says nothing of the number that devices
/// have, so the server doesn't start with another.
#[tokio::test]
async fn a_damaged_list_fails_the_start() {
    let mac = Mac::new().await;
    mac.serve().await.stop().await;
    let list = mac.lock.kept_storage().path().join(".coven-addresses");
    assert!(list.exists());
    std::fs::write(&list, r#"{"number":1"#).unwrap();
    assert!(matches!(mac.serve_as(options()).await, Err(NotServing::Storage(_))));
}
