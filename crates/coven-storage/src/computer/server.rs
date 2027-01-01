//! The computer that keeps a store serves its storage folder to the devices
//! of the store's members (§20.2), while the app has it on.

mod address_file;
mod connection;

use super::access::{ComputerAccess, HistoryRead};
use super::address_list::{InvalidList, MOST_LOCAL};
use super::tls::ComputerTls;
use super::wire::{Refusal, TOGETHER};
use super::{AddressList, ByteStream, ServingAddress};
use crate::providers::OwnComputerStorage;
use crate::relay::{Agreements, Relay, RelaySocket, RelayedStream, ServedRelay, Switch};
use crate::{StorageConfig, StorageError};
pub(crate) use address_file::saved_addresses;
use connection::{Connection, Via};
use coven_crypto::{AccessKey, ComputerKey, ComputerKeys};
use coven_foundation::clock::ClockRef;
use coven_foundation::files::KeptStorage;
use coven_foundation::id_source::{DeviceId, IdSourceRef, InviteId, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::{caught, report, report_carried, spawn_owned, BugSinkRef, OwnedTask};
use coven_kept_objects::KeptObjects;
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

/// How many peers may be proving their key and saying who they are at once.
/// Each has the greeting's window for it, so peers that say nothing leave
/// room for a device within seconds.
const GREETED_TOGETHER: usize = 64;

/// How many streams of the relay's this computer serves at once: as many as
/// the relay opens for one computer.
const RELAYED_TOGETHER: usize = 16;

/// How many connections one access key, or one code, may have open. More than
/// its exchanges under way: a phone that changed networks leaves connections
/// behind that this computer hears nothing of.
const CONNECTIONS: usize = 4 * TOGETHER;

/// How long the server waits after the system refused it a connection, such
/// as while the process has no free file handle.
const ACCEPT_AGAIN: Duration = Duration::from_secs(1);

/// How the app has the computer serve a store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServingOptions {
    /// The address and port this computer listens on. Port 0 takes a free
    /// one, which [`Serving::listening`] tells.
    pub listen: SocketAddr,
    /// The addresses at which the devices reach this computer on its own
    /// network, the most useful first: devices hear the first 16, and a code
    /// leaves out the last ones that it has no room for. One without a port has the port that this
    /// computer listens on.
    pub local: Vec<ServingAddress>,
    /// The address at which the devices reach it from other networks. This or a
    /// local one is needed: a device that heard of none could not connect
    /// again.
    pub external: Option<ServingAddress>,
    /// What the person calls this computer.
    pub name: String,
    /// Whether devices also reach this computer through the relay that the
    /// builder was given, where no address of the computer answers them. The
    /// devices hear whether it is on, and dial the relay only then.
    pub relay: bool,
}

impl ServingOptions {
    /// Refuse a name that shows nothing, no addresses, and a relay that is on
    /// where the app named none, as `relay` says.
    pub fn check(&self, relay: Option<&Relay>) -> Result<(), NotServing> {
        if self.relay && relay.is_none() {
            return Err(NotServing::NoRelay);
        }
        self.list(self.listen.port()).map(drop)
    }

    /// The list that these options say, before it has its number, for a
    /// computer that listens on the port `listening`.
    fn list(&self, listening: u16) -> Result<AddressList, NotServing> {
        let external = self.external.clone().map(|address| address.at(listening));
        let local = self.local.iter().take(MOST_LOCAL);
        let local = local.cloned().map(|address| address.at(listening)).collect();
        AddressList::of_computer(0, self.name.clone(), external, local, self.relay).map_err(
            |invalid| match invalid {
                InvalidList::NoAddress => NotServing::NoAddress,
                InvalidList::Name(error) => NotServing::InvalidName(Arc::new(error)),
                InvalidList::TooMany => unreachable!("the list takes the first {MOST_LOCAL}"),
                InvalidList::OneDevice(address) => {
                    unreachable!("a `ServingAddress` names no interface, and {address} does")
                }
            },
        )
    }
}

/// How a computer serves a store now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Serving {
    /// The address and port it listens on.
    pub listening: SocketAddr,
    /// What the person calls it and where devices reach it, as devices hear it
    /// and codes carry it.
    pub addresses: AddressList,
}

/// Why the computer doesn't serve the store.
#[derive(Clone, Debug, thiserror::Error)]
pub enum NotServing {
    /// Another program listens on the port.
    #[error("another program on this computer uses the port")]
    PortInUse,
    /// This computer doesn't have the address to listen on.
    #[error("this computer has no such address to listen on")]
    AddressNotHere,
    /// The system doesn't let the program listen on the port.
    #[error("the system does not let the app listen on the port")]
    PortDenied,
    /// The name is empty, too long or has control characters.
    #[error("the computer's name is empty or invalid")]
    InvalidName(#[source] Arc<StorageError>),
    /// The app gave no address at which the devices reach this computer.
    #[error("the app gave no address at which other devices reach this computer")]
    NoAddress,
    /// The options turn the relay on, and the app gave the builder none.
    #[error("the app named no relay")]
    NoRelay,
    /// The store's folder or this computer's key can't be used.
    #[error("coven can't use the store's storage folder or this computer's key")]
    Storage(#[source] Arc<StorageError>),
    /// The system refused to listen for another reason.
    #[error("the system refused to listen")]
    System(#[source] Arc<io::Error>),
}

impl From<io::Error> for NotServing {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::AddrInUse => Self::PortInUse,
            io::ErrorKind::AddrNotAvailable => Self::AddressNotHere,
            io::ErrorKind::PermissionDenied => Self::PortDenied,
            _ => Self::System(Arc::new(error)),
        }
    }
}

/// What each connection reads: the store it serves, and the limits that the
/// connections share.
struct Served {
    store: StoreId,
    key: ComputerKey,
    location: StorageConfig,
    /// The address list that each device is told.
    told: watch::Sender<AddressList>,
    /// Held while the list gets a number, so that one change is saved and told
    /// before the next has its number.
    numbering: tokio::sync::Mutex<()>,
    /// The folder that has the address list's file.
    folder: KeptStorage,
    ids: IdSourceRef,
    storage: OwnComputerStorage,
    access: Arc<dyn ComputerAccess>,
    /// The phones that vouch for this computer at the relay.
    agreements: Arc<Agreements>,
    clock: ClockRef,
    tls: ComputerTls,
    bugs: BugSinkRef,
    greetings: Arc<Semaphore>,
    places: Mutex<HashMap<Holder, Weak<Places>>>,
    /// How many slots the devices have stored since the server started, and
    /// how many of them this computer has since read as far as it can.
    slots_stored: AtomicU64,
    slots_read: AtomicU64,
}

/// What a limit counts the connections of. A peer makes access keys as it
/// likes, so one that only a code lets in counts under the code too.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Holder {
    Key(AccessKey),
    Code(DeviceId, InviteId),
}

/// What one holder may have at once.
struct Places {
    connections: Arc<Semaphore>,
    exchanges: Semaphore,
}

impl Served {
    /// The places of `holder`, which its connections share.
    fn places(&self, holder: Holder) -> Arc<Places> {
        let mut places = lock_unpoisoned(&self.places);
        if let Some(shared) = places.get(&holder).and_then(Weak::upgrade) {
            return shared;
        }
        places.retain(|_, shared| shared.strong_count() > 0);
        let fresh = Arc::new(Places {
            connections: Arc::new(Semaphore::new(CONNECTIONS)),
            exchanges: Semaphore::new(TOGETHER),
        });
        places.insert(holder, Arc::downgrade(&fresh));
        fresh
    }

    /// Save `given` under its number, which has a device that has `known` take
    /// the list. The caller holds `numbering`, and tells the devices the answer.
    async fn number(
        &self,
        given: AddressList,
        known: Option<AddressList>,
    ) -> Result<AddressList, StorageError> {
        address_file::numbered(&self.folder, &self.ids, given, known).await
    }

    /// Tell each device the list, which is saved.
    fn tell(&self, list: &AddressList) {
        self.told.send_if_modified(|told| {
            let changed = told != list;
            told.clone_from(list);
            changed
        });
    }

    /// Have the list replace `known`, which a device that was let in has, and
    /// have this computer record it as it does a change of its own. When
    /// the list can't be saved, the device goes on with the one it has until a
    /// later connection.
    async fn outnumber(&self, known: AddressList) {
        if self.told.borrow().is_heard_over(&known) {
            return;
        }
        let _numbering = self.numbering.lock().await;
        let list = self.told.borrow().clone();
        match self.number(list, Some(known)).await {
            Ok(list) => {
                self.tell(&list);
                if let Err(error) = self.access.renumbered(&list).await {
                    self.failed("record its address list", &error);
                }
            }
            Err(error) => self.failed("save its address list", &error),
        }
    }

    /// Hand the bug that `error` carries to the app, or log that this
    /// computer could not do `work`: the device hears only that it can't now.
    fn failed(&self, work: &'static str, error: &StorageError) {
        if !report_carried(self.bugs.as_ref(), error) {
            tracing::warn!(%error, "the computer that keeps the store failed to {work}");
        }
    }

    /// Read history as far as this computer can.
    async fn read_forward(&self) -> Result<HistoryRead, Refusal> {
        let stored = self.slots_stored.load(Ordering::SeqCst);
        match self.access.read_forward().await {
            Ok(read) => {
                self.slots_read.fetch_max(stored, Ordering::SeqCst);
                Ok(read)
            }
            Err(error) => {
                self.failed("read the store's history", &error);
                Err(Refusal::Unavailable)
            }
        }
    }

    /// Read each slot that a device stored here, so that what it changes, a
    /// removal above all, counts also while the app's own sync is off. When
    /// the reading fails, which `read_forward` logs, the next request reads
    /// again.
    async fn read_stored(&self) {
        let stored = self.slots_stored.load(Ordering::SeqCst);
        if self.slots_read.load(Ordering::SeqCst) < stored && self.read_forward().await.is_err() {
            tracing::debug!("the next request reads the stored slot again");
        }
    }
}

/// A store's storage folder while this computer serves it. Dropping it ends
/// the service.
pub struct ComputerServer {
    /// Where the app had it listen, which can leave the port to the system.
    asked: SocketAddr,
    listening: SocketAddr,
    serving: watch::Sender<bool>,
    served: Arc<Served>,
    task: OwnedTask,
    /// The way in through the relay, where the app named one.
    relayed: Option<Relayed>,
}

/// The relay's part of a server.
struct Relayed {
    switch: watch::Sender<Switch>,
    task: OwnedTask,
}

impl Relayed {
    /// Keep the socket of `socket` while the relay is on.
    fn start(mut socket: RelaySocket, switch: Switch, bugs: BugSinkRef) -> Self {
        let (switch, heard) = watch::channel(switch);
        let work = async move { socket.keep(heard).await };
        let task = spawn_owned("serve the store through the relay", bugs, work, |_| async {});
        Self { switch, task }
    }
}

impl ComputerServer {
    /// Listen as `options` says, and serve the folder of `objects`, which is
    /// `store`'s, to the devices that `access` lets in. `keys` is the
    /// computer's pair, whose public half is the store's location. A device that
    /// has the list `known` takes this computer's. While the options have the
    /// relay on, devices also come through `relay`.
    pub async fn start(
        store: StoreId,
        keys: ComputerKeys,
        objects: KeptObjects,
        access: Arc<dyn ComputerAccess>,
        options: ServingOptions,
        known: Option<AddressList>,
        relay: Option<ServedRelay>,
        clock: ClockRef,
        ids: IdSourceRef,
        bugs: BugSinkRef,
    ) -> Result<Self, NotServing> {
        let storage_failed = |error| NotServing::Storage(Arc::new(error));
        options.check(relay.as_ref().map(ServedRelay::relay))?;
        let tls = ComputerTls::new(&keys).map_err(|error| {
            storage_failed(crate::providers::own_computer_error(
                crate::StorageFailure::InvalidConfiguration,
                error,
            ))
        })?;
        let folder = objects.storage();
        let storage =
            OwnComputerStorage::connect(keys.public(), objects, clock.clone(), ids.clone())
                .await
                .map_err(storage_failed)?;
        let agreements =
            Agreements::open(folder.clone(), ids.clone(), access.clone(), clock.clone());
        let agreements = Arc::new(agreements.map_err(storage_failed)?);
        let listener = TcpListener::bind(options.listen).await?;
        let listening = listener.local_addr()?;
        let list = address_file::numbered(&folder, &ids, options.list(listening.port())?, known)
            .await
            .map_err(storage_failed)?;
        let switch = Switch::new(options.relay);
        agreements.turned(switch);
        let served = Arc::new(Served {
            store,
            key: keys.public(),
            location: StorageConfig::kept_by(keys.public()),
            told: watch::channel(list).0,
            numbering: tokio::sync::Mutex::new(()),
            folder,
            ids,
            storage,
            access,
            agreements: agreements.clone(),
            clock: clock.clone(),
            tls,
            bugs: bugs.clone(),
            greetings: Arc::new(Semaphore::new(GREETED_TOGETHER)),
            places: Mutex::new(HashMap::new()),
            slots_stored: AtomicU64::new(0),
            slots_read: AtomicU64::new(0),
        });
        let (serving, stop) = watch::channel(true);
        let (streams, opened) = mpsc::unbounded_channel();
        let work = accept(listener, opened, served.clone(), stop, bugs.clone());
        let task = spawn_owned("serve the store", bugs.clone(), work, |_| async {});
        let relayed = relay.map(|relay| {
            let socket = RelaySocket::new(relay, keys, agreements, streams, clock, bugs.clone());
            Relayed::start(socket, switch, bugs)
        });
        Ok(Self { asked: options.listen, listening, serving, served, task, relayed })
    }

    /// Whether this server runs and listens where the app asked for `listen`.
    pub fn listens(&self, listen: SocketAddr) -> bool {
        !self.task.is_finished() && self.asked == listen
    }

    /// Tell each device the name and the addresses of `options`, on the
    /// connections that are open and on each one from now on, and answer with
    /// the list that they hear. The list with its number is saved first, so that
    /// no later one has the same number. A device that has the list `known` takes
    /// it. Where the options turn the relay off, each device that is connected
    /// through it hears the list there first. The caller checked `options`.
    pub fn tell(
        &self,
        options: &ServingOptions,
        known: Option<AddressList>,
    ) -> impl Future<Output = Result<AddressList, NotServing>> + Send + 'static {
        let given = options.list(self.listening.port());
        let relay = self.relayed.as_ref().map(|relayed| relayed.switch.clone());
        let on = options.relay;
        let served = self.served.clone();
        async move {
            let given = given?;
            let _numbering = served.numbering.lock().await;
            let list = served.number(given, known).await;
            let list = list.map_err(|error| NotServing::Storage(Arc::new(error)))?;
            let turned = relay.and_then(|relay| {
                let switch = relay.borrow().turned(on)?;
                Some((relay, switch))
            });
            if let Some((_, switch)) = &turned {
                served.agreements.turned(*switch);
            }
            served.tell(&list);
            if let Some((relay, switch)) = turned {
                relay.send_replace(switch);
            }
            Ok(list)
        }
    }

    /// How it serves, or `None` once a bug ended its task.
    pub fn serving(&self) -> Option<Serving> {
        let addresses = self.served.told.borrow().clone();
        let listening = self.listening;
        (!self.task.is_finished()).then_some(Serving { listening, addresses })
    }

    /// End the service and each connection.
    pub async fn stop(self) {
        if let Some(relayed) = self.relayed {
            relayed.task.abort();
            relayed.task.ended().await;
        }
        self.serving.send_replace(false);
        self.task.ended().await;
    }
}

/// Accept connections until the server stops, each served by a task of its
/// own, so that one waits for no other.
async fn accept(
    listener: TcpListener,
    mut relayed: mpsc::UnboundedReceiver<RelayedStream>,
    served: Arc<Served>,
    mut stop: watch::Receiver<bool>,
    bugs: BugSinkRef,
) {
    let mut connections = JoinSet::new();
    let places = Arc::new(Semaphore::new(RELAYED_TOGETHER));
    // The server's end, which drops the sender, counts as its stop.
    let stopped = async { drop(stop.wait_for(|serving| !serving).await) };
    let mut stopped = std::pin::pin!(stopped);
    loop {
        tokio::select! {
            biased;
            () = &mut stopped => break,
            Some(ended) = connections.join_next() => {
                if let Ok(Err(bug)) = ended {
                    report(bugs.as_ref(), &bug);
                }
            }
            // Ends with the relay's socket, which the server outlasts.
            Some(stream) = relayed.recv() => match places.clone().try_acquire_owned() {
                Ok(place) => {
                    let served = served.clone();
                    let work = ended_quietly(async move {
                        let _place = place;
                        greet(served, stream, Via::Relay, None).await
                    });
                    connections.spawn(caught("serve a device through the relay", work));
                }
                Err(_) => tracing::warn!("the relay opened more streams than it may"),
            },
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => match served.greetings.clone().try_acquire_owned() {
                    Ok(greeting) => {
                        let served = served.clone();
                        let work = ended_quietly(async move {
                            stream.set_nodelay(true)?;
                            greet(served, stream, Via::Socket, Some(greeting)).await
                        });
                        connections.spawn(caught("serve a device", work));
                    }
                    Err(_) => {
                        tracing::warn!(%peer, "too many peers are connecting; closed one more");
                    }
                },
                Err(error) => {
                    tracing::warn!(%error, "the system refused a connection to the store");
                    served.clock.wait_out(ACCEPT_AGAIN).await;
                }
            },
        }
    }
    connections.shutdown().await;
}

/// Serve one connection until it ends. A peer that connected to this computer
/// has the place `greeting` until it has said who it is.
async fn greet<S: ByteStream>(
    served: Arc<Served>,
    stream: S,
    via: Via,
    greeting: Option<OwnedSemaphorePermit>,
) -> io::Result<()> {
    match Connection::greeted(served, stream, via).await? {
        Some(connection) => {
            drop(greeting);
            connection.serve().await
        }
        None => Ok(()),
    }
}

/// Log how a connection ended that `serving` served.
async fn ended_quietly(serving: impl Future<Output = io::Result<()>>) {
    if let Err(error) = serving.await {
        tracing::debug!(%error, "a device's connection to the store ended");
    }
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
