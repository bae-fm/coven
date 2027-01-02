//! A device's connections to the computer that keeps its store (§20.2): which
//! address each takes, which one a request uses, and what the computer tells of
//! its addresses.

use crate::computer::access::Introduction;
use crate::computer::address_list::AddressKind;
use crate::computer::dialer::{ByteStream, ComputerDialer, DialError};
use crate::computer::link::{frames, BrokenProtocol, Frame, Incoming, Outgoing};
use crate::computer::reach::{ComputerReach, OpenRoute};
use crate::computer::tls::DeviceTls;
use crate::computer::wire::{
    ComputerAnswer, Greeting, Hello, Refusal, Reply, Request, DATA_LIMIT, TOGETHER,
};
use crate::computer::{AddressList, ComputerAddress};
use crate::providers::own_computer_error;
use crate::{ByteProgress, StorageError, StorageFailure};
use coven_crypto::{AccessKey, ComputerKey, Keeper};
use coven_foundation::clock::ClockRef;
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::report_carried;
use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::task::noop_waker_ref;
use std::future::{poll_fn, Future};
use std::io;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{watch, Notify, Semaphore, SemaphorePermit};

/// How long the addresses have to answer as the computer. A computer on the
/// same network answers within milliseconds, one across the world within a
/// second or two, and one that sleeps doesn't answer.
const REACH_WINDOW: Duration = Duration::from_secs(15);

/// How long a call that has no open store waits in all for the computer, while
/// the app looks for it on the local network.
const FIND_WINDOW: Duration = Duration::from_secs(60);

/// How long an idle connection is used again. The computer ends one that is
/// idle for longer than that.
const IDLE_WINDOW: Duration = Duration::from_secs(60);

type Stream = tokio_rustls::client::TlsStream<Box<dyn ByteStream>>;

/// Which of the computer's addresses a try dials.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Each,
    Local,
}

/// An open connection to the computer.
struct Connection {
    incoming: Incoming<Stream>,
    outgoing: Outgoing<Stream>,
    route: OpenRoute,
}

impl Connection {
    /// Whether the connection, which waits for its next exchange, is open. The
    /// computer says nothing there but its address list, which goes to `told`.
    /// While it is open, `context` wakes once more arrives.
    fn is_open(&mut self, told: &Told, context: &mut Context<'_>) -> bool {
        loop {
            match pin!(self.incoming.message::<Reply>(true)).poll(context) {
                Poll::Pending => return true,
                Poll::Ready(Ok(Reply::Told(list))) => told.say(list),
                Poll::Ready(_) => return false,
            }
        }
    }
}

/// The connections that wait for the next exchange, each with when its last
/// one ended.
struct Idle(Vec<(Connection, Duration)>);

impl Idle {
    /// The connection that waited the shortest, if an exchange that begins `now`
    /// may use it, and whether one was met that the computer had closed.
    fn take(&mut self, now: Duration, told: &Told) -> (Option<Connection>, bool) {
        let mut context = Context::from_waker(noop_waker_ref());
        let mut closed = false;
        while let Some((mut connection, since)) = self.0.pop() {
            if now.saturating_sub(since) < IDLE_WINDOW && connection.route.is_current() {
                if connection.is_open(told, &mut context) {
                    return (Some(connection), closed);
                }
                closed = true;
            }
        }
        (None, closed)
    }

    /// Have `connection`, whose exchange ended `now`, wait, and close each that
    /// no exchange uses any more.
    fn keep(&mut self, connection: Connection, now: Duration) {
        self.0.push((connection, now));
        self.0.retain(|(connection, _)| connection.route.is_current());
    }

    fn close_each(&mut self) {
        self.0.clear();
    }

    /// Close each that the computer closed, and return whether there was one.
    /// `context` wakes once more arrives on another.
    fn close_closed(&mut self, told: &Told, context: &mut Context<'_>) -> bool {
        let waited = self.0.len();
        self.0.retain_mut(|(connection, _)| connection.is_open(told, context));
        self.0.len() < waited
    }
}

/// The latest list that the computer told on an open connection.
struct Told(watch::Sender<Option<AddressList>>);

impl Told {
    fn say(&self, list: AddressList) {
        self.0.send_if_modified(|latest| {
            let later = latest.as_ref().is_none_or(|latest| list.replaces(latest));
            if later {
                *latest = Some(list);
            }
            later
        });
    }
}

/// The next reply. While `patient`, it may take any time to begin. A list that
/// the computer told before it heard the request is none, and goes to `told`.
async fn reply(incoming: &mut Incoming<Stream>, told: &Told, patient: bool) -> io::Result<Reply> {
    loop {
        match incoming.message(patient).await? {
            Reply::Told(list) => told.say(list),
            reply => return Ok(reply),
        }
    }
}

/// One exchange's connection. Dropping it closes the connection, which an
/// exchange that ended well gives back instead.
pub(super) struct Lease<'a> {
    connections: &'a Connections,
    connection: Connection,
    _place: SemaphorePermit<'a>,
}

impl Lease<'_> {
    /// The exchange is over: the connection waits for the next one.
    pub(super) fn give_back(self) {
        self.connections.keep(self.connection);
    }

    /// The next frame of the object that arrives.
    pub(super) async fn next(&mut self) -> Result<Frame, StorageError> {
        let arrived = self.connection.incoming.next().await;
        arrived.map_err(|error| self.connections.lost(error))
    }

    /// The next reply of an exchange with several.
    pub(super) async fn reply(&mut self) -> Result<Reply, StorageError> {
        let replied = self.connection.incoming.message(false).await;
        replied.map_err(|error| self.connections.lost(error))
    }

    /// Send a request and its body, and hear the reply. A reply that comes
    /// while the body goes out is the computer's refusal to take the rest.
    async fn exchange(
        &mut self,
        request: &Request,
        body: &[u8],
        sent: &ByteProgress,
    ) -> io::Result<Reply> {
        let Connection { incoming, outgoing, .. } = &mut self.connection;
        let told = &self.connections.told;
        let mut sending = std::pin::pin!(async {
            outgoing.message(request).await?;
            let mut gone = 0;
            for step in body.chunks(DATA_LIMIT) {
                outgoing.data(step).await?;
                gone += step.len() as u64;
                sent.moved(gone);
            }
            Ok::<_, io::Error>(())
        });
        {
            let mut early = std::pin::pin!(reply(incoming, told, true));
            tokio::select! {
                reply = &mut early => return reply,
                gone = &mut sending => {
                    if let Err(error) = gone {
                        // The computer can have refused and closed: what it
                        // said is still there to read.
                        tracing::debug!(%error, "sending to the computer that keeps the store");
                    }
                }
            }
        }
        reply(incoming, told, false).await
    }
}

/// The connection ended, or broke the protocol, within an exchange.
pub(super) fn cut(error: io::Error) -> StorageError {
    let broken = error
        .get_ref()
        .is_some_and(|source| source.is::<BrokenProtocol>() || source.is::<serde_json::Error>());
    let failure = if broken { StorageFailure::Protocol } else { StorageFailure::Network };
    own_computer_error(failure, error)
}

/// Why no address answered as the computer.
#[derive(Debug, thiserror::Error)]
enum NoAnswer {
    #[error("this device knows no address of the computer that keeps the store")]
    NoneKnown,
    #[error("no address of the computer that keeps the store answered: {}", .0.join("; "))]
    Tried(Vec<String>),
}

/// Whether a failed try shows that this device has a network: a refusal, a
/// silence or another computer's answer does. A name that isn't found shows
/// neither.
fn shows_network(error: &DialError) -> bool {
    match error {
        DialError::Lookup(_) => false,
        DialError::Connect(error) => {
            !matches!(error.kind(), io::ErrorKind::NetworkUnreachable | io::ErrorKind::NetworkDown)
        }
    }
}

/// This device's connections to one computer.
pub(super) struct Connections {
    /// The computer's key.
    computer: ComputerKey,
    access: AccessKey,
    tls: DeviceTls,
    dialer: Arc<dyn ComputerDialer>,
    introduction: Arc<dyn Introduction>,
    reach: Arc<ComputerReach>,
    clock: ClockRef,
    /// The computer's address list, as this device last heard it.
    known: Mutex<Option<AddressList>>,
    /// Held while the device hears a list, so that lists from two connections
    /// are judged one after the other.
    hearing: tokio::sync::Mutex<()>,
    /// What the computer told on an open connection, until the device hears
    /// it.
    told: Told,
    idle: Mutex<Idle>,
    /// One more connection waits.
    kept: Notify,
    places: Semaphore,
}

impl Connections {
    pub(super) fn new(
        computer: ComputerKey,
        known: Option<AddressList>,
        access: AccessKey,
        tls: DeviceTls,
        introduction: Arc<dyn Introduction>,
        reach: Arc<ComputerReach>,
        dialer: Arc<dyn ComputerDialer>,
        clock: ClockRef,
    ) -> Self {
        Self {
            computer,
            access,
            tls,
            dialer,
            reach,
            introduction,
            clock,
            known: Mutex::new(known),
            hearing: tokio::sync::Mutex::new(()),
            told: Told(watch::channel(None).0),
            idle: Mutex::new(Idle(Vec::new())),
            kept: Notify::new(),
            places: Semaphore::new(TOGETHER),
        }
    }

    /// The computer's address list, as this device last heard it.
    pub(super) fn known(&self) -> Option<AddressList> {
        lock_unpoisoned(&self.known).clone()
    }

    /// Dial the addresses of `scope` together, and take the first that answers
    /// as the computer, with its kind and the network it was dialed on. One
    /// that answers with another key is another computer, which has the address
    /// on this network. An address that the app finds meanwhile joins them, and
    /// another network starts them again.
    async fn race(&self, scope: Scope) -> Result<(Stream, AddressKind, u64), StorageError> {
        let mut way = self.reach.follow();
        let mut attempts = FuturesUnordered::new();
        let attempt = |kind: AddressKind, address: ComputerAddress| async move {
            let met = async { Ok(self.tls.meet(self.dialer.dial(&address).await?).await?) };
            (kind, met.await.map_err(|error: DialError| (address, error)))
        };
        let known = || {
            let known = self.known().into_iter();
            let listed = known.flat_map(|list| {
                let owned = |(kind, address): (_, &ComputerAddress)| (kind, address.clone());
                list.addresses().map(owned).collect::<Vec<_>>()
            });
            listed
                .filter(move |(kind, _)| scope == Scope::Each || *kind == AddressKind::Local)
                .collect::<Vec<_>>()
        };
        let mut failed = Vec::new();
        // A device that knows no address says nothing of its network.
        let mut network = known().is_empty();
        let (mut joined, mut finds) = (None, 0);
        let mut late = self.clock.deadline(REACH_WINDOW);
        let mut last = self.clock.deadline(FIND_WINDOW);
        let mut overdue = false;
        loop {
            let now = self.reach.joined();
            if joined != Some(now) {
                attempts.clear();
                (joined, finds, overdue) = (Some(now), 0, false);
                late = self.clock.deadline(REACH_WINDOW);
                for (kind, address) in known() {
                    attempts.push(attempt(kind, address));
                }
            }
            for (find, address) in self.reach.found_after(finds) {
                finds = find;
                attempts.push(attempt(AddressKind::Local, address));
            }
            let waits = scope == Scope::Each && self.reach.waits_for_finds();
            if (attempts.is_empty() || overdue) && !waits {
                break;
            }
            tokio::select! {
                biased;
                Some((kind, met)) = attempts.next() => match met {
                    Ok(stream) => return Ok((stream, kind, now)),
                    Err((address, error)) => {
                        network |= shows_network(&error);
                        failed.push(format!("{address}: {error}"));
                    }
                },
                () = way.changed() => {}
                () = &mut late, if !overdue => {
                    overdue = true;
                    if !attempts.is_empty() {
                        network = true;
                        failed.push(format!(
                            "addresses with no answer in {} s: {}",
                            REACH_WINDOW.as_secs(),
                            attempts.len()
                        ));
                    }
                }
                () = &mut last => {
                    // The app looks only while this device is on a network.
                    network = true;
                    failed.push(format!(
                        "the app did not find the computer on the local network in {} s",
                        FIND_WINDOW.as_secs()
                    ));
                    break;
                }
            }
        }
        let failure =
            if network { StorageFailure::ComputerNotReached } else { StorageFailure::Network };
        let cause = if failed.is_empty() { NoAnswer::NoneKnown } else { NoAnswer::Tried(failed) };
        Err(own_computer_error(failure, cause))
    }

    /// Keep the address list that the computer told, where it takes the place
    /// of the one this device has.
    async fn hear(&self, list: AddressList) -> Result<(), StorageError> {
        if !list.is_full() {
            return Err(cut(BrokenProtocol("a computer that tells a part of its list").into()));
        }
        let _hearing = self.hearing.lock().await;
        self.introduction.told(&list).await?;
        let later = self.known().is_none_or(|known| list.replaces(&known));
        if later {
            *lock_unpoisoned(&self.known) = Some(list);
            self.reach.try_local();
        }
        Ok(())
    }

    /// Let `connection` wait for the next exchange.
    fn keep(&self, connection: Connection) {
        lock_unpoisoned(&self.idle).keep(connection, self.clock.elapsed());
        self.kept.notify_one();
    }

    /// An open connection that is still in use from earlier, or a new one.
    pub(super) async fn lease(&self) -> Result<Lease<'_>, StorageError> {
        let place = self.places.acquire().await.expect("the places are never closed");
        let (waited, closed) = lock_unpoisoned(&self.idle).take(self.clock.elapsed(), &self.told);
        if closed {
            self.reach.try_local();
        }
        let connection = match waited {
            Some(connection) => connection,
            None => open(self, Scope::Each).await?,
        };
        Ok(Lease { connections: self, connection, _place: place })
    }

    /// Close each waiting connection that the computer closed, once it did,
    /// and hear what the computer tells on the others.
    async fn watch_waiting(&self) {
        loop {
            let watched = poll_fn(|context| {
                if lock_unpoisoned(&self.idle).close_closed(&self.told, context) {
                    self.reach.try_local();
                }
                Poll::<()>::Pending
            });
            tokio::select! {
                () = watched => {}
                () = self.kept.notified() => {}
            }
        }
    }

    /// Keep each list that the computer tells on an open connection. One that
    /// this device fails to record is told again at the next connection.
    async fn hear_told(&self) {
        let mut told = self.told.0.subscribe();
        // The sender lasts as long as these connections.
        while told.changed().await.is_ok() {
            let Some(list) = told.borrow_and_update().clone() else { continue };
            let Err(error) = self.hear(list).await else { continue };
            if !report_carried(self.reach.bugs().as_ref(), &error) {
                tracing::warn!(%error, "the computer's new address list is not recorded");
            }
        }
    }

    /// A connection was cut within an exchange. Those that wait took the same
    /// path, so none of them is used again.
    fn lost(&self, error: io::Error) -> StorageError {
        lock_unpoisoned(&self.idle).close_each();
        self.reach.try_local();
        cut(error)
    }

    /// Ask for one thing, and hear the reply with the connection it came on.
    ///
    /// A refusal says that the computer did nothing for the request. Where it
    /// says that history stopped the device, the connection may be older than
    /// the pair the device now has: the device connects again, and what the
    /// computer answers then counts.
    pub(super) async fn ask(
        &self,
        request: Request,
        body: &[u8],
        sent: &ByteProgress,
    ) -> Result<(Reply, Lease<'_>), StorageError> {
        let mut again = false;
        loop {
            let mut lease = self.lease().await?;
            match lease.exchange(&request, body, sent).await.map_err(|error| self.lost(error))? {
                Reply::Refused(Refusal::Stopped(_)) if !again => {
                    lock_unpoisoned(&self.idle).close_each();
                    again = true;
                }
                Reply::Refused(refusal) => return Err(super::refused(refusal)),
                Reply::Failed(failed) => {
                    lease.give_back();
                    return Err(ComputerAnswer::Failed(failed).into());
                }
                reply => return Ok((reply, lease)),
            }
        }
    }
}

/// Reach the computer at an address of `scope`, and tell it who connects. A
/// stop that it answers with is this device's own, for what it says now of
/// itself, and is recorded before the call returns.
async fn open(connections: &Connections, scope: Scope) -> Result<Connection, StorageError> {
    let Connections { introduction, reach, .. } = connections;
    let (stream, kind, joined) = connections.race(scope).await?;
    let (mut incoming, mut outgoing) = frames(stream, &connections.clock);
    let hello = Hello {
        store: introduction.store(),
        statements: introduction
            .statements(Keeper::Computer(&connections.computer), &connections.access)
            .await?,
        code: introduction.code(),
        addresses: connections.known(),
    };
    outgoing.message(&hello).await.map_err(cut)?;
    match incoming.message(false).await.map_err(cut)? {
        Greeting::Welcome(list) => {
            connections.hear(list).await?;
            let route = reach.opened(kind, joined);
            Ok(Connection { incoming, outgoing, route })
        }
        Greeting::Refused(refusal) => {
            if let Refusal::Stopped(stop) = refusal {
                introduction.stopped(stop).await?;
            }
            Err(ComputerAnswer::Refused(refusal).into())
        }
    }
}

/// Keep `connections` as the computer and the network change: notice each that
/// closes while it waits, hear the address lists the computer tells, and move
/// to a local address.
pub(super) async fn tend(connections: Arc<Connections>) {
    tokio::join!(connections.watch_waiting(), connections.hear_told(), move_to_local(&connections),);
}

/// While an external address carries the connections, try the local ones again
/// for each new reason to. One that answers waits for the next request, which
/// goes to it.
async fn move_to_local(connections: &Connections) {
    let mut way = connections.reach.follow();
    let mut tried = None;
    loop {
        let reasons = connections.reach.reasons_to_move();
        if reasons.is_none() || reasons == tried {
            way.changed().await;
            continue;
        }
        tried = reasons;
        match open(connections, Scope::Local).await {
            Ok(connection) => {
                tracing::debug!("a local address of the computer that keeps the store answers");
                connections.keep(connection);
            }
            Err(error) => {
                tracing::debug!(%error, "no local address of the computer answers");
            }
        }
    }
}
