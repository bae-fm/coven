//! The computer that keeps a store serves its storage folder to the devices
//! of the store's members (§20.2), while the app has it on.

mod connection;

use super::access::{ComputerAccess, HistoryRead};
use super::client::TOGETHER;
use super::tls::ComputerTls;
use super::wire::{Refusal, ToldLocation};
use super::ComputerAddress;
use crate::providers::OwnComputerStorage;
use crate::{StorageConfig, StorageError};
use connection::Connection;
use coven_crypto::{AccessKey, ComputerKey, ComputerKeys};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::{DeviceId, IdSourceRef, InviteId, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::{caught, report, report_carried, spawn_owned, BugSinkRef, OwnedTask};
use coven_kept_objects::KeptObjects;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

/// How many peers may be proving their key and saying who they are at once.
/// Each has the greeting's window for it, so peers that say nothing leave
/// room for a device within seconds.
const GREETED_TOGETHER: usize = 64;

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
    /// The addresses at which the devices reach this computer, which codes
    /// carry and each device hears when it connects. At least one: a device
    /// that heard of none could not connect again.
    pub addresses: Vec<ComputerAddress>,
    /// What the person calls this computer.
    pub name: String,
}

impl ServingOptions {
    /// Refuse a name that shows nothing, and an empty list of addresses.
    pub fn check(&self) -> Result<(), NotServing> {
        if self.addresses.is_empty() {
            return Err(NotServing::NoAddress);
        }
        crate::config::check_computer_name(&self.name)
            .map_err(|error| NotServing::InvalidName(Arc::new(error)))
    }
}

/// How a computer serves a store now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Serving {
    /// The address and port it listens on.
    pub listening: SocketAddr,
    /// The addresses at which devices reach it, as codes carry them.
    pub addresses: Vec<ComputerAddress>,
    /// What the person calls it.
    pub name: String,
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
    told: Mutex<ToldLocation>,
    storage: OwnComputerStorage,
    access: Arc<dyn ComputerAccess>,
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
}

impl ComputerServer {
    /// Listen as `options` says, and serve the folder of `objects`, which is
    /// `store`'s, to the devices that `access` lets in. `keys` is the
    /// computer's pair, whose public half is the store's location.
    pub async fn start(
        store: StoreId,
        keys: ComputerKeys,
        objects: KeptObjects,
        access: Arc<dyn ComputerAccess>,
        options: ServingOptions,
        clock: ClockRef,
        ids: IdSourceRef,
        bugs: BugSinkRef,
    ) -> Result<Self, NotServing> {
        let storage_failed = |error| NotServing::Storage(Arc::new(error));
        options.check()?;
        let tls = ComputerTls::new(&keys).map_err(|error| {
            storage_failed(crate::providers::own_computer_error(
                crate::StorageFailure::InvalidConfiguration,
                error,
            ))
        })?;
        let storage = OwnComputerStorage::connect(keys.public(), objects, clock.clone(), ids)
            .await
            .map_err(storage_failed)?;
        let listener = TcpListener::bind(options.listen).await?;
        let listening = listener.local_addr()?;
        let served = Arc::new(Served {
            store,
            key: keys.public(),
            location: StorageConfig::kept_by(keys.public()),
            told: Mutex::new(ToldLocation { name: options.name, addresses: options.addresses }),
            storage,
            access,
            clock,
            tls,
            bugs: bugs.clone(),
            greetings: Arc::new(Semaphore::new(GREETED_TOGETHER)),
            places: Mutex::new(HashMap::new()),
            slots_stored: AtomicU64::new(0),
            slots_read: AtomicU64::new(0),
        });
        let (serving, stop) = watch::channel(true);
        let work = accept(listener, served.clone(), stop, bugs.clone());
        let task = spawn_owned("serve the store", bugs, work, |_| async {});
        Ok(Self { asked: options.listen, listening, serving, served, task })
    }

    /// Whether this server runs and listens where the app asked for `listen`.
    pub fn listens(&self, listen: SocketAddr) -> bool {
        !self.task.is_finished() && self.asked == listen
    }

    /// Tell each device that connects from now on the name and the addresses
    /// of `options`. Connections that are open stay.
    pub fn tell(&self, options: ServingOptions) -> Result<(), NotServing> {
        options.check()?;
        *lock_unpoisoned(&self.served.told) =
            ToldLocation { name: options.name, addresses: options.addresses };
        Ok(())
    }

    /// How it serves, or `None` once a bug ended its task.
    pub fn serving(&self) -> Option<Serving> {
        let ToldLocation { name, addresses } = lock_unpoisoned(&self.served.told).clone();
        let listening = self.listening;
        (!self.task.is_finished()).then_some(Serving { listening, addresses, name })
    }

    /// End the service and each connection.
    pub async fn stop(self) {
        self.serving.send_replace(false);
        self.task.ended().await;
    }
}

/// Accept connections until the server stops, each served by a task of its
/// own, so that one waits for no other.
async fn accept(
    listener: TcpListener,
    served: Arc<Served>,
    mut stop: watch::Receiver<bool>,
    bugs: BugSinkRef,
) {
    let mut connections = JoinSet::new();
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
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => match served.greetings.clone().try_acquire_owned() {
                    Ok(greeting) => {
                        let work = greet(served.clone(), stream, greeting);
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

/// Serve one connection until it ends.
async fn greet(served: Arc<Served>, stream: TcpStream, greeting: OwnedSemaphorePermit) {
    let served = async {
        stream.set_nodelay(true)?;
        match Connection::greeted(served, stream).await? {
            Some(connection) => {
                drop(greeting);
                connection.serve().await
            }
            None => Ok(()),
        }
    };
    if let Err(error) = served.await {
        tracing::debug!(%error, "a device's connection to the store ended");
    }
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
