use super::*;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::network_watch::{NetworkSource, NetworkWatch, TestNetwork};
use coven_foundation::task::HeardBugs;
use futures_util::FutureExt;
use std::sync::Mutex;
use tokio::sync::mpsc;

/// The app's finder, which a test drives: each search it began, and what the
/// search that runs finds.
#[derive(Default)]
struct Finder {
    searches: Mutex<Vec<mpsc::UnboundedSender<ComputerAddress>>>,
}

impl ComputerFinder for Finder {
    fn look(&self, _computer: ComputerKey) -> FoundAddresses {
        let (found, finds) = mpsc::unbounded_channel();
        coven_foundation::locks::lock_unpoisoned(&self.searches).push(found);
        Box::pin(futures_util::stream::unfold(finds, |mut finds| async {
            finds.recv().await.map(|address| (address, finds))
        }))
    }
}

/// A device and the way it takes, with no connection behind it.
struct Device {
    network: TestNetwork,
    _watch: NetworkWatch,
    finder: Arc<Finder>,
    reach: Arc<ComputerReach>,
    heard: Arc<Mutex<usize>>,
    looking: Pin<Box<dyn std::future::Future<Output = Infallible> + Send>>,
}

impl Device {
    fn on(network: TestNetwork) -> Self {
        let bugs = HeardBugs::shared();
        let source = NetworkSource::Test(network.clone());
        let watch = NetworkWatch::start(&source, &(bugs.clone() as BugSinkRef)).unwrap();
        let finder = Arc::new(Finder::default());
        let clock = Arc::new(FixedClock::new(std::time::UNIX_EPOCH));
        let reports = coven_foundation::counted::Count::new().watch();
        let finds = Some(finder.clone() as Arc<dyn ComputerFinder>);
        let reach = ComputerReach::of_store(finds, None, None, reports, watch.view(), clock, bugs);
        let heard = Arc::new(Mutex::new(0));
        let (searched, hears) = (reach.clone(), heard.clone());
        let computer = coven_crypto::ComputerKeys::generate().unwrap().public();
        let looking = Box::pin(async move {
            searched
                .look(computer, move || *coven_foundation::locks::lock_unpoisoned(&hears) += 1)
                .await
        });
        Self { network, _watch: watch, finder, reach, heard, looking }
    }

    /// Have the search act on what changed.
    fn settle(&mut self) {
        // Each turn can end with one more thing to hear.
        for _ in 0..8 {
            assert!((&mut self.looking).now_or_never().is_none(), "the search goes on");
        }
    }

    /// How many searches the app began, and whether the last one runs.
    fn searches(&mut self) -> (usize, bool) {
        self.settle();
        let searches = coven_foundation::locks::lock_unpoisoned(&self.finder.searches);
        (searches.len(), searches.last().is_some_and(|found| !found.is_closed()))
    }

    fn find(&mut self, address: &str) {
        self.settle();
        let searches = coven_foundation::locks::lock_unpoisoned(&self.finder.searches);
        searches.last().expect("a search runs").send(address.parse().unwrap()).unwrap();
        drop(searches);
        self.settle();
    }

    fn found(&self) -> Vec<String> {
        self.reach.found_after(0).iter().map(|(_, address)| address.to_string()).collect()
    }

    fn open(&self, path: Path) -> OpenRoute {
        self.reach.opened(path, self.reach.joined())
    }
}

fn wifi() -> TestNetwork {
    TestNetwork::new(true, false)
}

#[tokio::test]
async fn the_route_is_the_best_open_connections_kind() {
    let device = Device::on(wifi());
    assert_eq!(device.reach.route(), ComputerRoute::None);
    let external = device.open(Path::External);
    assert_eq!(device.reach.route(), ComputerRoute::External);
    assert!(external.is_current());
    let local = device.open(Path::Local);
    assert_eq!(device.reach.route(), ComputerRoute::Local);
    assert!(local.is_current() && !external.is_current());
    drop(local);
    assert_eq!(device.reach.route(), ComputerRoute::External);
    drop(external);
    assert_eq!(device.reach.route(), ComputerRoute::None);
}

/// A connection of the network that the device left counts for nothing, and
/// its end changes nothing of the new network's.
#[tokio::test]
async fn another_network_starts_the_way_again() {
    let mut device = Device::on(wifi());
    let earlier = device.open(Path::Local);
    drop(device.open(Path::External));
    device.network.join(false);
    assert_eq!(device.reach.route(), ComputerRoute::None);
    assert!(!earlier.is_current());
    let now = device.open(Path::External);
    drop(earlier);
    assert_eq!(device.reach.route(), ComputerRoute::External);
    device.find("10.0.0.9:1");
    assert_eq!(device.found(), ["10.0.0.9:1"]);
    device.network.join(false);
    assert!(device.found().is_empty());
    drop(now);
}

/// The search runs from the start, also during an external connection, and a
/// local one ends it.
#[tokio::test]
async fn the_finder_looks_until_a_local_address_carries_the_connection() {
    let mut device = Device::on(wifi());
    assert_eq!(device.searches(), (1, true));
    let external = device.open(Path::External);
    assert_eq!(device.searches(), (1, true));
    let local = device.open(Path::Local);
    assert_eq!(device.searches(), (1, false));
    drop((external, local));
    assert_eq!(device.searches(), (2, true));
    drop(device.looking);
    assert!(device.finder.searches.lock().unwrap()[1].is_closed());
}

#[tokio::test]
async fn the_finder_looks_on_no_cellular_network() {
    let mut device = Device::on(wifi());
    assert_eq!(device.searches(), (1, true));
    device.network.join_cellular();
    assert_eq!(device.searches(), (1, false));
    device.network.join(false);
    assert_eq!(device.searches(), (2, true));
}

#[tokio::test]
async fn the_finder_looks_while_there_is_a_network() {
    let mut device = Device::on(TestNetwork::new(false, false));
    assert_eq!(device.searches(), (0, false));
    device.network.join(false);
    assert_eq!(device.searches(), (1, true));
    device.network.lose();
    assert_eq!(device.searches(), (1, false));
}

/// Ana's router lost its line: her phone is on her Mac's network all the same.
#[tokio::test]
async fn the_finder_looks_on_a_network_without_internet() {
    let mut device = Device::on(wifi());
    let earlier = device.open(Path::Local);
    device.network.join_without_internet();
    assert!(!earlier.is_current());
    assert_eq!(device.searches(), (1, true));
}

/// Where the platform can't tell what the network is, the finder looks.
#[tokio::test]
async fn the_finder_looks_when_coven_cannot_tell() {
    let network = wifi();
    network.cannot_tell();
    let mut device = Device::on(network);
    assert_eq!(device.searches(), (1, true));
}

/// Another Wi-Fi network has other computers.
#[tokio::test]
async fn the_finder_looks_again_on_another_network() {
    let mut device = Device::on(wifi());
    assert_eq!(device.searches(), (1, true));
    device.network.join(false);
    assert_eq!(device.searches(), (2, true));
}

/// A computer announces itself again when it wakes up: each time is heard, and
/// the address is dialed again.
#[tokio::test]
async fn an_address_found_again_is_new_again() {
    let mut device = Device::on(wifi());
    device.find("10.0.0.9:1");
    device.find("10.0.0.8:1");
    device.find("10.0.0.9:1");
    assert_eq!(*device.heard.lock().unwrap(), 3);
    assert_eq!(device.found(), ["10.0.0.8:1", "10.0.0.9:1"]);
    let again: Vec<u64> = device.reach.found_after(2).iter().map(|(find, _)| *find).collect();
    assert_eq!(again, [3]);
}

/// Anything on the network can announce the computer's key, so a device keeps
/// the latest finds alone.
#[tokio::test]
async fn a_device_keeps_the_latest_finds() {
    let mut device = Device::on(wifi());
    for at in 0..=MOST_FOUND {
        device.find(&format!("10.0.0.{}:1", at + 1));
    }
    let found = device.found();
    assert_eq!((found.len(), found[0].as_str()), (MOST_FOUND, "10.0.0.2:1"));
}

/// The app's search found all it can. It begins again with another network.
#[tokio::test]
async fn a_search_that_ends_begins_again_on_another_network() {
    let mut device = Device::on(wifi());
    assert_eq!(device.searches(), (1, true));
    device.finder.searches.lock().unwrap().clear();
    assert_eq!(device.searches(), (0, false));
    device.network.join(false);
    assert_eq!(device.searches(), (1, true));
}

/// Only an external connection has a local address to move to. Each change that
/// can make one answer is a reason to try.
#[tokio::test]
async fn an_external_connection_has_reasons_to_move() {
    let mut device = Device::on(wifi());
    assert_eq!(device.reach.reasons_to_move(), None);
    let external = device.open(Path::External);
    let first = device.reach.reasons_to_move().expect("it opened");
    device.find("10.0.0.9:1");
    let second = device.reach.reasons_to_move().expect("an address was found");
    device.reach.try_better();
    let third = device.reach.reasons_to_move().expect("a list came, or a connection was cut");
    assert!(first < second && second < third);
    let local = device.open(Path::Local);
    assert_eq!(device.reach.reasons_to_move(), None);
    drop((external, local));
}

#[tokio::test]
async fn a_view_hears_connections_finds_and_networks() {
    let mut device = Device::on(wifi());
    device.settle();
    let reach = device.reach.clone();
    let mut way = reach.follow();
    assert!(way.changed().now_or_never().is_none());
    let open = device.open(Path::Local);
    within(way.changed()).await.expect("a connection opened");
    drop(open);
    within(way.changed()).await.expect("it closed");
    device.find("10.0.0.9:1");
    within(way.changed()).await.expect("an address was found");
    device.network.join(false);
    within(way.changed()).await.expect("the network changed");
}

/// The relay alone carries the device's connections until an address answers, and
/// again once that connection is gone. Whoever asks less often meanwhile hears
/// of each change.
#[tokio::test]
async fn the_relay_carries_the_requests_until_an_address_does() {
    let device = Device::on(wifi());
    let relayed = device.open(Path::Relay);
    assert!(device.reach.is_relayed());
    let mut direct = Box::pin(device.reach.relay_changes(true));
    assert!(direct.as_mut().now_or_never().is_none());
    let external = device.open(Path::External);
    within(direct).await;
    assert!(!device.reach.is_relayed());
    drop(external);
    within(device.reach.relay_changes(false)).await;
    drop(relayed);
    within(device.reach.relay_changes(true)).await;
}
