//! The provider of a store that another computer keeps (§20.2): each
//! operation goes to that computer over a connection this device opened.

use super::access::Introduction;
use super::dialer::{ByteStream, ComputerDialer, DialError};
use super::link::{frames, read_message, BrokenProtocol, Frame, Incoming, Outgoing};
use super::tls::DeviceTls;
use super::wire::{
    ComputerAnswer, Greeting, Hello, Refusal, Reply, Request, ToldLocation, Upload, DATA_LIMIT,
};
use super::ComputerAddress;
use crate::left_upload::Left;
use crate::providers::own_computer_error;
use crate::session::{SessionState, OWN_COMPUTER_PART_SIZE};
use crate::*;
use bytes::{Buf, BytesMut};
use coven_crypto::{AccessKey, AccessKeys, ComputerKey};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::{DeviceId, IdSourceRef, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};

/// How long the addresses have to answer as the computer. A computer on the
/// same network answers within milliseconds, one across the world within a
/// second or two, and one that sleeps doesn't answer.
const REACH_WINDOW: Duration = Duration::from_secs(15);

/// How long an idle connection is used again. The computer ends one that is
/// idle for longer than that.
const IDLE_WINDOW: Duration = Duration::from_secs(60);

/// The exchanges under way with the computer together, and so the
/// connections to it: what the computer takes of one device.
pub(super) const TOGETHER: usize = 16;

/// This device's end of a store that another computer keeps.
pub(crate) struct ComputerClient {
    key: ComputerKey,
    access: AccessKey,
    tls: DeviceTls,
    dialer: Arc<dyn ComputerDialer>,
    introduction: Arc<dyn Introduction>,
    clock: ClockRef,
    ids: IdSourceRef,
    /// What the computer is called and where it is, as this device last
    /// heard.
    known: Mutex<Known>,
    /// Held while the device records what the computer told, so that what
    /// is recorded is what `known` says.
    hearing: tokio::sync::Mutex<()>,
    /// Connections that wait for the next exchange, each with when its last
    /// one ended.
    idle: Mutex<Vec<(Connection, Duration)>>,
    places: Semaphore,
}

#[derive(Clone)]
struct Known {
    name: Option<String>,
    addresses: Vec<ComputerAddress>,
}

type Stream = tokio_rustls::client::TlsStream<Box<dyn ByteStream>>;

/// An open connection to the computer.
struct Connection {
    incoming: Incoming<Stream>,
    outgoing: Outgoing<Stream>,
}

/// One exchange's connection. Dropping it closes the connection, which an
/// exchange that ended well gives back instead.
struct Lease<'a> {
    client: &'a ComputerClient,
    connection: Connection,
    _place: SemaphorePermit<'a>,
}

impl Lease<'_> {
    /// The exchange is over: the connection waits for the next one.
    fn give_back(self) {
        let now = self.client.clock.elapsed();
        lock_unpoisoned(&self.client.idle).push((self.connection, now));
    }

    /// Send a request and its body, and hear the reply. A reply that comes
    /// while the body goes out is the computer's refusal to take the rest.
    async fn exchange(
        &mut self,
        request: &Request,
        body: &[u8],
        sent: &ByteProgress,
    ) -> io::Result<Reply> {
        let Connection { incoming, outgoing } = &mut self.connection;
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
            let mut early = std::pin::pin!(incoming.message(true));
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
        incoming.message(false).await
    }
}

/// The connection ended, or broke the protocol, within an exchange.
fn cut(error: io::Error) -> StorageError {
    let broken = error
        .get_ref()
        .is_some_and(|source| source.is::<BrokenProtocol>() || source.is::<serde_json::Error>());
    let failure = if broken { StorageFailure::Protocol } else { StorageFailure::Network };
    own_computer_error(failure, error)
}

/// A reply of another request.
fn unexpected() -> StorageError {
    cut(BrokenProtocol("a reply to another request").into())
}

/// No address answered as the computer.
#[derive(Debug, thiserror::Error)]
#[error("no address of the computer that keeps the store answered: {}", .0.join("; "))]
struct NoAnswer(Vec<String>);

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

/// Open a connection to the first address that answers as the computer.
/// One that answers with another key is another computer, which took the
/// address since.
async fn reach(
    addresses: &[ComputerAddress],
    tls: &DeviceTls,
    dialer: &dyn ComputerDialer,
    clock: &ClockRef,
) -> Result<Connection, StorageError> {
    let mut attempts: FuturesUnordered<_> = addresses
        .iter()
        .map(|address| async move {
            let met = async { Ok(tls.meet(dialer.dial(address).await?).await?) };
            met.await.map_err(|error| (address, error))
        })
        .collect();
    let mut failed = Vec::new();
    let mut network = addresses.is_empty();
    let mut late = clock.deadline(REACH_WINDOW);
    loop {
        let met = tokio::select! {
            biased;
            met = attempts.next() => met,
            () = &mut late => {
                network = true;
                failed.push(format!("no answer in {} s", REACH_WINDOW.as_secs()));
                None
            }
        };
        match met {
            Some(Ok(stream)) => {
                let (incoming, outgoing) = frames(stream, clock);
                return Ok(Connection { incoming, outgoing });
            }
            Some(Err((address, error))) => {
                network |= shows_network(&error);
                failed.push(format!("{address}: {error}"));
            }
            None => break,
        }
    }
    let failure =
        if network { StorageFailure::ComputerNotReached } else { StorageFailure::Network };
    Err(own_computer_error(failure, NoAnswer(failed)))
}

impl ComputerClient {
    pub(crate) fn new(
        config: &StorageConfig,
        access: &AccessKeys,
        introduction: Arc<dyn Introduction>,
        dialer: Arc<dyn ComputerDialer>,
        clock: ClockRef,
        ids: IdSourceRef,
    ) -> Result<Self, StorageError> {
        let StorageConfig::OwnComputer { key, name, addresses } = config else {
            return Err(
                StorageFailure::InvalidConfiguration.with_source("the location is no computer's")
            );
        };
        let tls = DeviceTls::new(*key, access)
            .map_err(|error| own_computer_error(StorageFailure::InvalidConfiguration, error))?;
        Ok(Self {
            key: *key,
            access: access.public(),
            tls,
            dialer,
            introduction,
            clock,
            ids,
            known: Mutex::new(Known { name: name.clone(), addresses: addresses.clone() }),
            hearing: tokio::sync::Mutex::new(()),
            idle: Mutex::new(Vec::new()),
            places: Semaphore::new(TOGETHER),
        })
    }

    /// Reach the computer and tell it who connects. A stop that it answers
    /// with is this device's own, for what it says now of itself, and is
    /// recorded before the call returns.
    async fn connect<'a>(&'a self, place: SemaphorePermit<'a>) -> Result<Lease<'a>, StorageError> {
        let addresses = lock_unpoisoned(&self.known).addresses.clone();
        let connection = reach(&addresses, &self.tls, self.dialer.as_ref(), &self.clock).await?;
        let mut lease = Lease { client: self, connection, _place: place };
        let hello = Hello {
            store: self.introduction.store(),
            statements: self.introduction.statements(&self.access).await?,
            code: self.introduction.code(),
        };
        lease.connection.outgoing.message(&hello).await.map_err(cut)?;
        match lease.connection.incoming.message(false).await.map_err(cut)? {
            Greeting::Welcome(told) => {
                self.hear(told).await?;
                Ok(lease)
            }
            Greeting::Refused(refusal) => {
                if let Refusal::Stopped(stop) = refusal {
                    self.introduction.stopped(stop).await?;
                }
                Err(ComputerAnswer::Refused(refusal).into())
            }
        }
    }

    /// Keep the name and the addresses that the computer told.
    async fn hear(&self, told: ToldLocation) -> Result<(), StorageError> {
        crate::config::check_computer_name(&told.name)
            .map_err(|error| own_computer_error(StorageFailure::Protocol, error))?;
        if told.addresses.is_empty() {
            // Kept, an empty list would leave this device no way back.
            return Err(cut(BrokenProtocol("a computer that names no address of its own").into()));
        }
        let _hearing = self.hearing.lock().await;
        let differs = {
            let known = lock_unpoisoned(&self.known);
            known.name.as_ref() != Some(&told.name) || known.addresses != told.addresses
        };
        if differs {
            self.introduction.told(&told.name, &told.addresses).await?;
            *lock_unpoisoned(&self.known) =
                Known { name: Some(told.name), addresses: told.addresses };
        }
        Ok(())
    }

    /// An open connection that is still in use from earlier, or a new one.
    async fn lease(&self) -> Result<Lease<'_>, StorageError> {
        let place = self.places.acquire().await.expect("the places are never closed");
        let now = self.clock.elapsed();
        let kept = {
            let mut idle = lock_unpoisoned(&self.idle);
            idle.retain_mut(|(connection, since)| {
                now.saturating_sub(*since) < IDLE_WINDOW && connection.incoming.quiet()
            });
            idle.pop()
        };
        match kept {
            Some((connection, _)) => Ok(Lease { client: self, connection, _place: place }),
            None => self.connect(place).await,
        }
    }

    /// Ask for one thing, and hear the reply with the connection it came on.
    ///
    /// A refusal says that the computer did nothing for the request. Where it
    /// says that history stopped the device, the connection may be older than
    /// the pair the device now has: the device connects again, and what the
    /// computer answers then counts.
    async fn ask(
        &self,
        request: Request,
        body: &[u8],
        sent: &ByteProgress,
    ) -> Result<(Reply, Lease<'_>), StorageError> {
        let mut again = false;
        loop {
            let mut lease = self.lease().await?;
            match lease.exchange(&request, body, sent).await.map_err(cut)? {
                Reply::Refused(Refusal::Stopped(_)) if !again => {
                    lock_unpoisoned(&self.idle).clear();
                    again = true;
                }
                Reply::Refused(refusal) => return Err(refused(refusal)),
                Reply::Failed(failed) => {
                    lease.give_back();
                    return Err(ComputerAnswer::Failed(failed).into());
                }
                reply => return Ok((reply, lease)),
            }
        }
    }

    /// Ask for something whose reply carries no more than itself.
    async fn answer(&self, request: Request) -> Result<Reply, StorageError> {
        let (reply, lease) = self.ask(request, &[], &ByteProgress::unread()).await?;
        lease.give_back();
        Ok(reply)
    }

    /// Ask for something that only succeeds or fails.
    async fn done(
        &self,
        request: Request,
        body: &[u8],
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        let (reply, lease) = self.ask(request, body, sent).await?;
        let Reply::Done = reply else {
            return Err(unexpected());
        };
        lease.give_back();
        Ok(())
    }
}

/// A refusal within a connection. One that names a stop is no answer about
/// this device yet: a greeting that names it is.
fn refused(refusal: Refusal) -> StorageError {
    ComputerAnswer::Refused(match refusal {
        Refusal::Stopped(_) => Refusal::Unavailable,
        refusal => refusal,
    })
    .into()
}

/// A session as the computer hears of it.
fn told(session: &UploadSession) -> Result<Upload, StorageError> {
    let SessionState::OwnComputer { id } = session.state else {
        return Err(StorageFailure::SessionMismatch.into());
    };
    Ok(Upload {
        path: session.path.clone(),
        id,
        total: session.total,
        confirmed: session.confirmed,
    })
}

/// The bytes of one object as they arrive.
struct ArrivingBody<'a> {
    lease: Option<Lease<'a>>,
    remaining: u64,
    arrived: BytesMut,
}

#[async_trait::async_trait]
impl ObjectBody for ArrivingBody<'_> {
    async fn read(&mut self, output: &mut [u8]) -> Result<usize, StorageError> {
        if self.arrived.is_empty() && self.remaining > 0 {
            let lease = self.lease.as_mut().ok_or_else(unexpected)?;
            match lease.connection.incoming.next().await.map_err(cut)? {
                Frame::Data(bytes) if bytes.len() as u64 <= self.remaining => {
                    self.remaining -= bytes.len() as u64;
                    self.arrived = bytes;
                }
                Frame::Data(_) => return Err(unexpected()),
                Frame::Message(message) => {
                    return Err(match read_message(&message).map_err(cut)? {
                        Reply::Refused(refusal) => refused(refusal),
                        Reply::Failed(failed) => ComputerAnswer::Failed(failed).into(),
                        _ => unexpected(),
                    })
                }
            }
        }
        if self.arrived.is_empty() {
            if let Some(lease) = self.lease.take() {
                lease.give_back();
            }
            return Ok(0);
        }
        let count = self.arrived.len().min(output.len());
        self.arrived.copy_to_slice(&mut output[..count]);
        Ok(count)
    }
}

#[async_trait::async_trait]
impl ProviderOps for ComputerClient {
    fn config(&self) -> StorageConfig {
        let Known { name, addresses } = lock_unpoisoned(&self.known).clone();
        StorageConfig::OwnComputer { key: self.key, name, addresses }
    }

    fn single_request_limit(&self) -> u64 {
        OWN_COMPUTER_PART_SIZE as u64
    }

    async fn create(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        bytes: &[u8],
        sent: &ByteProgress,
        _device: DeviceId,
    ) -> Result<Option<StoredObject>, StorageError> {
        publication.check()?;
        let request = Request::Create { path: path.clone(), length: bytes.len() as u64 };
        let (Reply::Created(object), lease) = self.ask(request, bytes, sent).await? else {
            return Err(unexpected());
        };
        lease.give_back();
        Ok(Some(object))
    }

    async fn replace(
        &self,
        publication: &PublicationRequest,
        previous: &StoredObject,
        bytes: &[u8],
        _device: DeviceId,
    ) -> Result<(), StorageError> {
        publication.check()?;
        let request = Request::Replace { previous: previous.clone(), length: bytes.len() as u64 };
        self.done(request, bytes, &ByteProgress::unread()).await
    }

    async fn status(&self, path: &ObjectPath) -> Result<Option<StoredObject>, StorageError> {
        match self.answer(Request::Status { path: path.clone() }).await? {
            Reply::Status(object) => Ok(object),
            _ => Err(unexpected()),
        }
    }

    async fn stream_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        _received: &ByteProgress,
    ) -> Result<ObjectStream<'_>, StorageError> {
        let request = Request::Read {
            path: path.clone(),
            range: range.map(|range| (range.start(), range.end())),
        };
        let (Reply::Reading(metadata), lease) =
            self.ask(request, &[], &ByteProgress::unread()).await?
        else {
            return Err(unexpected());
        };
        let remaining = metadata.read_length(path, range)?;
        let body = ArrivingBody { lease: Some(lease), remaining, arrived: BytesMut::new() };
        ObjectStream::new(metadata, range, body)
    }

    async fn list(&self, listing: &mut ObjectListing) -> Result<(), StorageError> {
        let request = Request::List { prefix: listing.prefix().clone() };
        let (mut reply, mut lease) = self.ask(request, &[], &ByteProgress::unread()).await?;
        loop {
            let more = match reply {
                Reply::Listed { objects, more } => {
                    for object in objects {
                        listing.insert(object)?;
                    }
                    more
                }
                Reply::Refused(refusal) => return Err(refused(refusal)),
                Reply::Failed(failed) => return Err(ComputerAnswer::Failed(failed).into()),
                _ => return Err(unexpected()),
            };
            if !more {
                lease.give_back();
                return Ok(());
            }
            reply = lease.connection.incoming.message(false).await.map_err(cut)?;
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StorageError> {
        self.done(Request::Delete { path: path.clone() }, &[], &ByteProgress::unread()).await
    }

    /// No provider step lets a member in: the store's history does.
    async fn grant_access(&self, _account: &str) -> Result<AccessGrant, StorageError> {
        crate::providers::no_computer_account()
    }

    async fn revoke_access(&self, _account: &str) -> Result<Vec<RetainedAccess>, StorageError> {
        crate::providers::no_computer_account()
    }

    async fn begin_upload(
        &self,
        _publication: &PublicationRequest,
        path: &ObjectPath,
        total: u64,
        device: DeviceId,
    ) -> Result<UploadSession, StorageError> {
        Ok(UploadSession::planned_on_computer(
            device,
            self.config(),
            path.clone(),
            total,
            self.ids.new_id(),
        ))
    }

    async fn resume_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        publication.check()?;
        match self.answer(Request::ResumeUpload(told(session)?)).await? {
            Reply::Resumed { published } => {
                if published {
                    session.published_on_computer();
                }
                Ok(())
            }
            _ => Err(unexpected()),
        }
    }

    async fn upload_part(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
        bytes: &[u8],
        end: u64,
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        publication.check()?;
        let request = Request::SendPart { upload: told(session)?, length: bytes.len() as u64 };
        self.done(request, bytes, sent).await?;
        session.confirmed = end;
        Ok(())
    }

    async fn finish_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        publication.check()?;
        let request = Request::FinishUpload(told(session)?);
        self.done(request, &[], &ByteProgress::unread()).await?;
        session.published_on_computer();
        Ok(())
    }

    async fn abort_upload(
        &self,
        _publication: &PublicationRequest,
        session: &UploadSession,
    ) -> Result<(), StorageError> {
        let request = Request::EndUpload { device: session.device, id: told(session)?.id };
        self.done(request, &[], &ByteProgress::unread()).await
    }

    async fn device_uploads(
        &self,
        store: StoreId,
        device: DeviceId,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        match self.answer(Request::DeviceUploads { device }).await? {
            Reply::Uploads(ids) => Ok(ids
                .into_iter()
                .map(|id| LeftUpload(Left::OwnComputerSession { store, device, id }))
                .collect()),
            _ => Err(unexpected()),
        }
    }

    /// A claim's session is in its device's reserved folder, not at its slot.
    async fn settled_claim_uploads(
        &self,
        _store: StoreId,
        _through: u64,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        Ok(Vec::new())
    }

    async fn end_left_upload(&self, upload: &LeftUpload) -> Result<(), StorageError> {
        let Left::OwnComputerSession { device, id, .. } = upload.0 else {
            return Err(StorageFailure::SessionMismatch.into());
        };
        let request = Request::EndUpload { device, id };
        self.done(request, &[], &ByteProgress::unread()).await
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
