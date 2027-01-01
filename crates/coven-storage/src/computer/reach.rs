//! How a device reaches the computer that keeps its store (§20.2): which kind
//! of address carries its connections, and the addresses that the app finds on
//! the local network.

use super::address_list::AddressKind;
use super::ComputerAddress;
use crate::computer::client::{Connections, Voucher};
use crate::relay::{NotThrough, Phone, Relay, RelayDialer, RelayHeld, RelayedStream, Vouching};
use coven_crypto::ComputerKey;
use coven_foundation::clock::ClockRef;
use coven_foundation::counted::{Count, CountWatch};
use coven_foundation::network_watch::{NetworkKind, NetworkView, NetworkWatch};
use coven_foundation::task::BugSinkRef;
use futures_util::stream::{Stream, StreamExt};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// How many found addresses a device keeps. A network can announce any number.
const MOST_FOUND: usize = 16;

/// The addresses that a [`ComputerFinder`] finds, as it finds them.
pub type FoundAddresses = Pin<Box<dyn Stream<Item = ComputerAddress> + Send>>;

/// Finds a computer that keeps a store on the local network, where the app on
/// that computer announces it (§20.2).
pub trait ComputerFinder: Send + Sync {
    /// Look for the computer with the key `computer`, and give each address at
    /// which it announces itself, again when it announces itself again. The
    /// search begins with this call and lasts until the stream is dropped. An
    /// address needs no check: the computer there proves its key. A stream
    /// that ends has nothing more to find until the next call.
    fn look(&self, computer: ComputerKey) -> FoundAddresses;
}

/// What carries this device's connection to the computer that keeps the store
/// (§20.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComputerRoute {
    /// A local address of its list, or one that the app found.
    Local,
    /// Its external address.
    External,
    /// The relay that the app named.
    Relay,
    /// No connection to the computer is open.
    None,
}

// `coven_sync_status.route` holds a route by its name (api.md E4).
coven_foundation::column_names!(ComputerRoute, "computer route", {
    Local => "local",
    External => "external",
    Relay => "relay",
    None => "none",
});

/// A way that a connection takes, the better one first. New requests go to the
/// best that is open.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Path {
    Local,
    External,
    Relay,
}

impl From<AddressKind> for Path {
    fn from(kind: AddressKind) -> Self {
        match kind {
            AddressKind::Local => Self::Local,
            AddressKind::External => Self::External,
        }
    }
}

/// What a device knows of the way to the computer on the network that it is
/// on. Another network starts it again: a connection of the earlier one can
/// have lost its path, and an address found there leads elsewhere here.
#[derive(Clone, Default)]
struct Way {
    /// How many networks the watch had heard of when this one began.
    joined: u64,
    /// How many connections are open on each path, by its place in `Path`.
    open: [usize; 3],
    /// The addresses that the app found, each with a number that its finding
    /// gave it, so that one found again is dialed again.
    found: Vec<(u64, ComputerAddress)>,
    finds: u64,
    /// How many reasons came to try the better paths, on any network.
    reasons: u64,
    /// How many connections have opened, on any network.
    opens: u64,
}

impl Way {
    /// The best path that a connection has open.
    fn path(&self) -> Option<Path> {
        let paths = [Path::Local, Path::External, Path::Relay];
        paths.into_iter().find(|path| self.open[*path as usize] > 0)
    }

    fn route(&self) -> ComputerRoute {
        match self.path() {
            Some(Path::Local) => ComputerRoute::Local,
            Some(Path::External) => ComputerRoute::External,
            Some(Path::Relay) => ComputerRoute::Relay,
            None => ComputerRoute::None,
        }
    }
}

/// The way to the computer, which the connections, their counts and the
/// search share.
struct SharedWay {
    network: NetworkView,
    way: watch::Sender<Way>,
    /// The device joined another network, or the app found the computer.
    events: Count,
    /// What the store's waits hear that says that the computer may answer now.
    reports: Option<CountWatch>,
}

impl SharedWay {
    /// The way on the network that the device is on now.
    fn settled(&self) -> Way {
        let moved = self.way.send_if_modified(|way| {
            // Read under the lock of the way, so that the way never goes back
            // to an earlier network.
            let joined = self.network.current().networks;
            let moved = way.joined != joined;
            if moved {
                let (finds, reasons) = (way.finds, way.reasons + 1);
                *way = Way { joined, finds, reasons, opens: way.opens, ..Way::default() };
            }
            moved
        });
        if moved {
            self.events.raise();
        }
        self.way.borrow().clone()
    }

    fn route(&self) -> ComputerRoute {
        self.settled().route()
    }
}

/// What a device's connections to the computer that keeps its store share,
/// from one connection to the next: one for each open store, and one for each
/// restore, join or pairing until its store is open.
pub struct ComputerReach {
    finder: Option<Arc<dyn ComputerFinder>>,
    /// How many calls run whose tries wait for what the finder finds, where no
    /// address answers. An open store's passes try again by themselves, and a
    /// restore, a join or a pairing doesn't.
    calls: AtomicUsize,
    bugs: BugSinkRef,
    /// The relay that the app named, with what it answered last.
    relay: Option<RelayDialer>,
    /// The phone that vouches for the computer there, where the app keeps a key
    /// for it.
    voucher: Option<Voucher>,
    shared: Arc<SharedWay>,
}

impl ComputerReach {
    /// How an open store reaches its computer: through `relay` where no address
    /// answers, if the app named one. On a phone it vouches for the computer there
    /// with `vouching`. Each of `reports` says that the computer may answer now,
    /// and ends the relay's wait unless the relay gave a time.
    pub fn of_store(
        finder: Option<Arc<dyn ComputerFinder>>,
        relay: Option<Relay>,
        vouching: Option<Vouching>,
        reports: CountWatch,
        network: NetworkView,
        clock: ClockRef,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        let voucher = relay.clone().zip(vouching).map(|(relay, Vouching { key, record })| {
            Voucher::new(Phone::new(relay, key, clock.clone(), bugs.clone()), record, bugs.clone())
        });
        let relay = relay.map(|relay| (relay, clock));
        Self::new(finder, relay, voucher, Some(reports), network, 0, bugs)
    }

    /// How a call that has no open store yet reaches the computer: where no
    /// address answers, its tries wait for what the finder finds.
    pub fn of_bootstrap(
        finder: Option<Arc<dyn ComputerFinder>>,
        relay: Option<Relay>,
        network: NetworkView,
        clock: ClockRef,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        Self::new(finder, relay.map(|relay| (relay, clock)), None, None, network, 1, bugs)
    }

    /// How a handle that only reads reaches the computer: at the addresses it
    /// knows. It hears nothing of the network, and nothing looks for it.
    pub fn of_reader(bugs: BugSinkRef) -> Arc<Self> {
        Self::new(None, None, None, None, NetworkWatch::unwatched().view(), 0, bugs)
    }

    fn new(
        finder: Option<Arc<dyn ComputerFinder>>,
        relay: Option<(Relay, ClockRef)>,
        voucher: Option<Voucher>,
        reports: Option<CountWatch>,
        network: NetworkView,
        calls: usize,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        let events = Count::new();
        let relay = relay.map(|(relay, clock)| {
            let may_answer = reports.iter().cloned().chain([events.watch()]).collect();
            RelayDialer::new(relay, may_answer, clock, bugs.clone())
        });
        let way = Way { joined: network.current().networks, ..Way::default() };
        let shared = Arc::new(SharedWay { network, way: watch::channel(way).0, events, reports });
        Arc::new(Self { finder, calls: AtomicUsize::new(calls), bugs, relay, voucher, shared })
    }

    /// Count one more call, until what this returns is dropped.
    fn begin_call(&self) -> Call<'_> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Call(&self.calls)
    }

    /// Run `call`, the rest of a join whose store is open now: the app looks for
    /// the computer with the key `computer` until the call ends, and the call's
    /// tries wait for what it finds. `found` hears of each address found.
    pub async fn during_call<T>(
        &self,
        computer: ComputerKey,
        found: impl Fn(),
        call: impl Future<Output = T>,
    ) -> T {
        let _counted = self.begin_call();
        tokio::select! {
            biased;
            ended = call => ended,
            never = self.look(computer, found) => match never {},
        }
    }

    pub(super) fn bugs(&self) -> &BugSinkRef {
        &self.bugs
    }

    /// Give `show` the limit of the relay that holds this device back, or none, as
    /// that changes, for as long as this runs.
    pub async fn show_relay_limits(&self, show: impl Fn(Option<RelayHeld>)) -> Infallible {
        match &self.relay {
            Some(relay) => relay.show_limits(show).await,
            None => std::future::pending().await,
        }
    }

    /// The limit that the relay told this device last.
    #[cfg(test)]
    pub(super) fn relay_limit(&self) -> Option<RelayHeld> {
        self.relay.as_ref().and_then(RelayDialer::limit)
    }

    /// Whether the app named a relay.
    pub(super) fn has_relay(&self) -> bool {
        self.relay.is_some()
    }

    /// How long the relay is left alone from now on, or `None` when it may be
    /// dialed.
    pub(super) fn relay_held(&self) -> Option<Duration> {
        self.relay.as_ref().and_then(RelayDialer::held)
    }

    /// Reach the computer with the key `computer` through the relay, and have
    /// `prove` check that it is at the other end. Without a relay, this never
    /// ends.
    pub(super) async fn through_relay<T, P>(
        &self,
        computer: &ComputerKey,
        prove: impl FnOnce(RelayedStream) -> P,
    ) -> Result<T, NotThrough>
    where
        P: Future<Output = io::Result<T>>,
    {
        match &self.relay {
            Some(relay) => relay.dial(computer, prove).await,
            None => std::future::pending().await,
        }
    }

    /// The relay answered nothing in the time that the computer has to answer.
    pub(super) fn relay_unanswered(&self) {
        if let Some(relay) = &self.relay {
            relay.unanswered();
        }
    }

    /// Vouch for the computer of `connections` at the relay, for as long as they are
    /// there. Without a key of the app's, this ends.
    pub(super) async fn vouch(&self, connections: &Connections) {
        if let Some(voucher) = &self.voucher {
            voucher.keep(connections).await;
        }
    }

    /// How many connections to the computer have opened.
    pub(super) fn opens(&self) -> u64 {
        self.shared.way.borrow().opens
    }

    /// Whether a connection to the computer is open.
    pub(super) fn is_connected(&self) -> bool {
        self.route() != ComputerRoute::None
    }

    /// What carries the device's connections now.
    pub fn route(&self) -> ComputerRoute {
        self.shared.route()
    }

    /// Whether the relay alone carries the device's connections now.
    pub(super) fn is_relayed(&self) -> bool {
        self.route() == ComputerRoute::Relay
    }

    /// Resolves once [`Self::is_relayed`] answers other than `seen`.
    pub(super) async fn relay_changes(&self, seen: bool) {
        let mut way = self.follow();
        while self.is_relayed() == seen {
            way.changed().await;
        }
    }

    /// Follow the way to the computer.
    pub fn follow(&self) -> ReachView {
        let mut network = self.shared.network.clone();
        network.read();
        let reports = self.shared.reports.clone();
        ReachView {
            shared: self.shared.clone(),
            way: self.shared.way.subscribe(),
            network,
            reports,
        }
    }

    /// The network that the device is on, as a count of those before it.
    pub(super) fn joined(&self) -> u64 {
        self.shared.settled().joined
    }

    /// The addresses found after the find numbered `after`.
    pub(super) fn found_after(&self, after: u64) -> Vec<(u64, ComputerAddress)> {
        self.shared.settled().found.into_iter().filter(|(find, _)| *find > after).collect()
    }

    /// Whether the finder looks now: no local address carries a connection,
    /// and the device may be on the computer's own network. That network needs
    /// no internet access.
    fn looks(&self) -> bool {
        self.finder.is_some()
            && self.shared.network.current().kind == NetworkKind::Other
            && self.route() != ComputerRoute::Local
    }

    /// Whether a try that no address answered waits for the finder.
    pub(super) fn waits_for_finds(&self) -> bool {
        self.calls.load(Ordering::SeqCst) > 0 && self.looks()
    }

    /// A connection opened on `path`, on the network that was `joined`. Where a
    /// better path can be, it is a reason to try that again.
    pub(super) fn opened(&self, path: Path, joined: u64) -> OpenRoute {
        let open = OpenRoute { shared: self.shared.clone(), path, joined };
        open.count(|open| *open += 1);
        self.shared.way.send_modify(|way| way.opens += 1);
        if path != Path::Local {
            self.try_better();
        }
        open
    }

    /// There is a new reason to try the better paths: the computer told a
    /// later list, or a connection was cut.
    pub(super) fn try_better(&self) {
        self.shared.way.send_modify(|way| way.reasons += 1);
    }

    /// The path that carries the connections, and how many reasons to try the
    /// better ones came so far. While the relay carries them, each report of the
    /// store's counts as one. None while there is no better path, and while no
    /// connection is open: a new one tries each path anyway.
    pub(super) fn reasons_to_move(&self) -> Option<(Path, u64)> {
        let way = self.shared.settled();
        let path = way.path().filter(|path| *path != Path::Local)?;
        let reports = self.shared.reports.as_ref().filter(|_| path == Path::Relay);
        let reported = reports.map_or(0, CountWatch::count);
        Some((path, way.reasons + reported))
    }

    /// Look for the computer with the key `computer` wherever a local address
    /// would be of use, for as long as this runs. Each address found goes to the
    /// connections, and `found` hears of it. Dropping the call lets the app's
    /// search go.
    pub async fn look(&self, computer: ComputerKey, found: impl Fn()) -> Infallible {
        let Some(finder) = &self.finder else {
            match std::future::pending::<Infallible>().await {}
        };
        let mut way = self.follow();
        loop {
            while !self.looks() {
                way.changed().await;
            }
            let joined = self.joined();
            tracing::debug!("looking for the computer that keeps the store");
            // A search that found all it can lasts until it has a reason to
            // begin again.
            let mut search = finder.look(computer).chain(futures_util::stream::pending());
            while self.looks() && self.joined() == joined {
                tokio::select! {
                    biased;
                    () = way.changed() => {}
                    Some(address) = search.next() => {
                        if self.add_found(address, joined) {
                            found();
                        }
                    }
                }
            }
        }
    }

    /// Keep an address found on the network that was `joined`, unless the
    /// device has left that network.
    fn add_found(&self, address: ComputerAddress, joined: u64) -> bool {
        self.shared.settled();
        tracing::debug!(%address, "found the computer that keeps the store");
        self.shared.way.send_if_modified(|way| {
            if way.joined != joined {
                return false;
            }
            way.finds += 1;
            way.reasons += 1;
            way.found.retain(|(_, known)| *known != address);
            way.found.push((way.finds, address));
            if way.found.len() > MOST_FOUND {
                way.found.remove(0);
            }
            true
        }) && {
            self.shared.events.raise();
            true
        }
    }
}

/// One call that runs, which its drop takes off the count.
struct Call<'a>(&'a AtomicUsize);

impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Hears each change of the way to the computer.
pub struct ReachView {
    shared: Arc<SharedWay>,
    way: watch::Receiver<Way>,
    network: NetworkView,
    reports: Option<CountWatch>,
}

impl ReachView {
    /// Resolves once the way has changed since this last resolved: a
    /// connection opened or closed, the app found an address, the device's
    /// network changed, or a report came.
    pub async fn changed(&mut self) {
        let reported = async {
            let heard = match &mut self.reports {
                Some(reports) => reports.changed().await.is_ok(),
                None => false,
            };
            // The store's waits end with the store.
            if !heard {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            () = self.network.changed() => {
                self.network.read();
                self.shared.settled();
            }
            // The shared way has the sender.
            _ = self.way.changed() => {}
            () = reported => {}
        }
    }
}

/// Counts one open connection until it is dropped.
pub(super) struct OpenRoute {
    shared: Arc<SharedWay>,
    path: Path,
    joined: u64,
}

impl OpenRoute {
    pub(super) fn path(&self) -> Path {
        self.path
    }

    /// Whether the next request may use the connection: it was opened on this
    /// network, and none is open on a better path.
    pub(super) fn is_current(&self) -> bool {
        let way = self.shared.settled();
        way.joined == self.joined && way.path().is_none_or(|best| self.path <= best)
    }

    fn count(&self, change: impl FnOnce(&mut usize)) {
        self.shared.settled();
        self.shared.way.send_if_modified(|way| {
            let counted = way.joined == self.joined;
            if counted {
                change(&mut way.open[self.path as usize]);
            }
            counted
        });
    }
}

impl Drop for OpenRoute {
    fn drop(&mut self) {
        self.count(|open| *open -= 1);
    }
}

#[cfg(test)]
#[path = "reach_tests.rs"]
mod tests;
