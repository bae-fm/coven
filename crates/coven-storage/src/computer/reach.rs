//! How a device reaches the computer that keeps its store (§20.2): which kind
//! of address carries its connections, and the addresses that the app finds on
//! the local network.

use super::address_list::AddressKind;
use super::ComputerAddress;
use coven_crypto::ComputerKey;
use coven_foundation::network_watch::{NetworkKind, NetworkView, NetworkWatch};
use coven_foundation::task::BugSinkRef;
use futures_util::stream::{Stream, StreamExt};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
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

/// Which kind of address of the computer that keeps the store carries this
/// device's connection to it (§20.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComputerRoute {
    /// A local address of its list, or one that the app found.
    Local,
    /// Its external address.
    External,
    /// No connection to the computer is open.
    None,
}

// `coven_sync_status.route` holds a route by its name (api.md E4).
coven_foundation::column_names!(ComputerRoute, "computer route", {
    Local => "local",
    External => "external",
    None => "none",
});

/// What a device knows of the way to the computer on the network that it is
/// on. Another network starts it again: a connection of the earlier one can
/// have lost its path, and an address found there leads elsewhere here.
#[derive(Clone, Default)]
struct Way {
    /// How many networks the watch had heard of when this one began.
    joined: u64,
    /// How many connections of each kind are open.
    local: usize,
    external: usize,
    /// The addresses that the app found, each with a number that its finding
    /// gave it, so that one found again is dialed again.
    found: Vec<(u64, ComputerAddress)>,
    finds: u64,
    /// How many reasons came to try the local addresses, on any network.
    reasons: u64,
}

impl Way {
    fn route(&self) -> ComputerRoute {
        match (self.local, self.external) {
            (0, 0) => ComputerRoute::None,
            (0, _) => ComputerRoute::External,
            _ => ComputerRoute::Local,
        }
    }
}

/// The way to the computer, which the connections, their counts and the
/// search share.
struct SharedWay {
    network: NetworkView,
    way: watch::Sender<Way>,
}

impl SharedWay {
    /// The way on the network that the device is on now.
    fn settled(&self) -> Way {
        self.way.send_if_modified(|way| {
            // Read under the lock of the way, so that the way never goes back
            // to an earlier network.
            let joined = self.network.current().networks;
            let moved = way.joined != joined;
            if moved {
                let (finds, reasons) = (way.finds, way.reasons + 1);
                *way = Way { joined, finds, reasons, ..Way::default() };
            }
            moved
        });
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
    shared: Arc<SharedWay>,
}

impl ComputerReach {
    /// How an open store reaches its computer.
    pub fn of_store(
        finder: Option<Arc<dyn ComputerFinder>>,
        network: NetworkView,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        Self::new(finder, network, 0, bugs)
    }

    /// How a call that has no open store yet reaches the computer: where no
    /// address answers, its tries wait for what the finder finds.
    pub fn of_bootstrap(
        finder: Option<Arc<dyn ComputerFinder>>,
        network: NetworkView,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        Self::new(finder, network, 1, bugs)
    }

    /// How a handle that only reads reaches the computer: at the addresses it
    /// knows. It hears nothing of the network, and nothing looks for it.
    pub fn of_reader(bugs: BugSinkRef) -> Arc<Self> {
        Self::new(None, NetworkWatch::unwatched().view(), 0, bugs)
    }

    fn new(
        finder: Option<Arc<dyn ComputerFinder>>,
        network: NetworkView,
        calls: usize,
        bugs: BugSinkRef,
    ) -> Arc<Self> {
        let way = Way { joined: network.current().networks, ..Way::default() };
        let shared = Arc::new(SharedWay { network, way: watch::channel(way).0 });
        Arc::new(Self { finder, calls: AtomicUsize::new(calls), bugs, shared })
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
        call: impl std::future::Future<Output = T>,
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

    /// Which kind of address carries the device's connections now.
    pub fn route(&self) -> ComputerRoute {
        self.shared.route()
    }

    /// Follow the way to the computer.
    pub fn follow(&self) -> ReachView {
        let mut network = self.shared.network.clone();
        network.read();
        ReachView { shared: self.shared.clone(), way: self.shared.way.subscribe(), network }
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

    /// A connection of `kind` opened, on the network that was `joined`. An
    /// external one is a reason to try the local addresses again.
    pub(super) fn opened(&self, kind: AddressKind, joined: u64) -> OpenRoute {
        let open = OpenRoute { shared: self.shared.clone(), kind, joined };
        open.count(|open| *open += 1);
        if kind == AddressKind::External {
            self.try_local();
        }
        open
    }

    /// There is a new reason to try the local addresses: the computer told a
    /// later list, or a connection was cut.
    pub(super) fn try_local(&self) {
        self.shared.way.send_modify(|way| way.reasons += 1);
    }

    /// How many reasons to try the local addresses came so far, while an
    /// external address carries the connections, and none otherwise: a new
    /// connection tries each address anyway.
    pub(super) fn reasons_to_move(&self) -> Option<u64> {
        let way = self.shared.settled();
        (way.route() == ComputerRoute::External).then_some(way.reasons)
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
        })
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
}

impl ReachView {
    /// Resolves once the way has changed since this last resolved: a
    /// connection opened or closed, the app found an address, or the device's
    /// network changed.
    pub async fn changed(&mut self) {
        tokio::select! {
            biased;
            () = self.network.changed() => {
                self.network.read();
                self.shared.settled();
            }
            // The shared way has the sender.
            _ = self.way.changed() => {}
        }
    }
}

/// Counts one open connection until it is dropped.
pub(super) struct OpenRoute {
    shared: Arc<SharedWay>,
    kind: AddressKind,
    joined: u64,
}

impl OpenRoute {
    /// Whether the next request may use the connection: it was opened on this
    /// network, and it is a local one where one is open.
    pub(super) fn is_current(&self) -> bool {
        let way = self.shared.settled();
        way.joined == self.joined
            && (self.kind == AddressKind::Local || way.route() != ComputerRoute::Local)
    }

    fn count(&self, change: impl FnOnce(&mut usize)) {
        self.shared.settled();
        self.shared.way.send_if_modified(|way| {
            let counted = way.joined == self.joined;
            if counted {
                change(match self.kind {
                    AddressKind::Local => &mut way.local,
                    AddressKind::External => &mut way.external,
                });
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
