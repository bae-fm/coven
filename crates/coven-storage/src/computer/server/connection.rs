//! One device's connection: who it is, and each exchange.

use super::{Holder, Places, Served};
use crate::computer::access::ObjectChange;
use crate::computer::dialer::ByteStream;
use crate::computer::link::{frames, BrokenProtocol, Frame, Incoming, Outgoing};
use crate::computer::wire::{Failed, Greeting, Hello, Refusal, Reply, Request, Upload, DATA_LIMIT};
use crate::computer::AddressList;
use crate::left_upload::Left;
use crate::session::OWN_COMPUTER_PART_SIZE;
use crate::*;
use caller::{Caller, CallerStanding, WhileInside};
use coven_foundation::id_source::DeviceId;
use serde::Serialize;
use std::future::Future;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, OwnedSemaphorePermit};

mod caller;

/// How a peer's bytes reach this computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Via {
    /// A connection of the peer's own.
    Socket,
    /// A stream that the relay opened.
    Relay,
}

impl Via {
    /// How long a peer has to prove its key and say who it is, and this
    /// computer to judge it. A computer that hasn't read its history by then
    /// can't tell yet, and a later greeting finds it read. The relay holds a
    /// stream's bytes back at times, so a peer there has longer.
    fn greeting_window(self) -> Duration {
        Duration::from_secs(match self {
            Self::Socket => 10,
            Self::Relay => 30,
        })
    }

    /// How long a connection may wait for the device's next request. Through
    /// the relay, a device's idle passes are five minutes apart.
    fn idle_window(self) -> Duration {
        Duration::from_secs(match self {
            Self::Socket => 300,
            Self::Relay => 900,
        })
    }
}

/// How long the last message to a peer may take to go out and the peer to
/// close, however slowly its bytes move. A peer that closed late hears the
/// same when it connects again.
const CLOSING_WINDOW: Duration = Duration::from_secs(5);

/// Why a connection ends.
enum End {
    /// The device may ask no more, and hears why.
    Refused(Refusal),
    /// The connection failed, or the service is over.
    Closed(io::Error),
}

impl From<io::Error> for End {
    fn from(error: io::Error) -> Self {
        Self::Closed(error)
    }
}

impl From<BrokenProtocol> for End {
    fn from(broken: BrokenProtocol) -> Self {
        Self::Closed(broken.into())
    }
}

/// Why a permitted request got no reply of its own.
enum Halted {
    /// The connection ends.
    Ended(End),
    /// The folder failed the request.
    Failed(StorageError),
}

impl From<StorageError> for Halted {
    fn from(error: StorageError) -> Self {
        Self::Failed(error)
    }
}

impl<E: Into<End>> From<E> for Halted {
    fn from(end: E) -> Self {
        Self::Ended(end.into())
    }
}

/// One more connection of the holder with `places`, if it may have one.
fn take_place(places: &Places) -> io::Result<OwnedSemaphorePermit> {
    let free = places.connections.clone().try_acquire_owned();
    free.map_err(|_full| io::Error::other("the device has too many connections open"))
}

/// One device's connection, once the device was greeted.
pub(super) struct Connection<S> {
    served: Arc<Served>,
    /// What its access key may have at once, and its place there.
    places: Arc<Places>,
    _place: OwnedSemaphorePermit,
    /// The same of the code that let it in. The places count each connection
    /// of a holder while one of them keeps the places.
    _code_place: Option<(Arc<Places>, OwnedSemaphorePermit)>,
    caller: Caller,
    incoming: Incoming<tokio_rustls::server::TlsStream<S>>,
    outgoing: Outgoing<tokio_rustls::server::TlsStream<S>>,
    /// Each address list that this computer has told since the last one that
    /// went out here.
    told: watch::Receiver<AddressList>,
    /// How often history had changed when the caller was last judged.
    judged_at: u64,
    via: Via,
}

impl<S: ByteStream> Connection<S> {
    /// Meet the peer over `stream`, and hear and answer its greeting: none
    /// when the peer was refused.
    pub(super) async fn greeted(
        served: Arc<Served>,
        stream: S,
        via: Via,
    ) -> io::Result<Option<Self>> {
        let mut late = served.clock.deadline(via.greeting_window());
        let greeting = async {
            let (stream, access) = served.tls.meet(stream).await?;
            let (mut incoming, outgoing) = frames(stream, &served.clock);
            let hello: Hello = incoming.message(false).await?;
            Ok::<_, io::Error>((incoming, outgoing, access, hello))
        };
        let (incoming, outgoing, access, hello) = tokio::select! {
            met = greeting => met?,
            () = &mut late => return Err(io::ErrorKind::TimedOut.into()),
        };
        let places = served.places(Holder::Key(access));
        let place = take_place(&places)?;
        let another = hello.store != served.store;
        let known = hello.addresses.clone();
        // Read before the caller is judged, so no change is missed.
        let judged_at = served.access.changes();
        let mut connection = Self {
            caller: Caller::new(&served, hello, &access),
            places,
            _place: place,
            _code_place: None,
            incoming,
            outgoing,
            judged_at,
            told: served.told.subscribe(),
            served,
            via,
        };
        let welcome = if another {
            Err(Refusal::AnotherStore)
        } else {
            tokio::select! {
                met = connection.caller.met(&connection.served) => met,
                () = &mut late => Err(Refusal::Unavailable),
            }
        };
        match welcome {
            Ok(code) => {
                if let Some((device, invite)) = code {
                    let places = connection.served.places(Holder::Code(device, invite));
                    let place = take_place(&places)?;
                    connection._code_place = Some((places, place));
                }
                if let Some(known) = known {
                    connection.served.outnumber(known).await;
                }
                connection.welcome().await?;
                Ok(Some(connection))
            }
            Err(refusal) => {
                connection.end(&Greeting::Refused(refusal)).await?;
                if matches!(refusal, Refusal::Stopped(_)) {
                    let agreements = &connection.served.agreements;
                    agreements.told_stop(connection.caller.devices());
                }
                Ok(None)
            }
        }
    }

    /// Let the peer in, and tell it this computer's address list.
    async fn welcome(&mut self) -> io::Result<()> {
        let welcome = Greeting::Welcome(self.told.borrow_and_update().clone());
        let late = self.served.clock.deadline(CLOSING_WINDOW);
        tokio::select! {
            sent = self.outgoing.message(&welcome) => sent,
            () = late => Err(io::ErrorKind::TimedOut.into()),
        }
    }

    /// Answer each request until the device closes or may ask no more.
    pub(super) async fn serve(mut self) -> io::Result<()> {
        loop {
            match self.exchange().await {
                Ok(()) => {}
                Err(End::Refused(refusal)) => return self.end(&Reply::Refused(refusal)).await,
                Err(End::Closed(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    return Ok(())
                }
                Err(End::Closed(error)) => return Err(error),
            }
        }
    }

    /// Say `last`, and end the connection so that it arrives. The peer may cut the
    /// connection as soon as it has read that.
    async fn end(&mut self, last: &impl Serialize) -> io::Result<()> {
        let late = self.served.clock.deadline(CLOSING_WINDOW);
        let ending = async {
            self.outgoing.message(last).await?;
            let closed = async {
                self.outgoing.close().await?;
                self.incoming.drained().await
            };
            if let Err(error) = closed.await {
                tracing::debug!(%error, "the peer cut the connection that ends");
            }
            Ok(())
        };
        tokio::select! {
            ended = ending => ended,
            () = late => Err(io::ErrorKind::TimedOut.into()),
        }
    }

    /// Hear one request and answer it. While the device asks nothing, it hears
    /// each change of this computer's address list. One that says that the relay
    /// is off ends the connection that came through it.
    async fn exchange(&mut self) -> Result<(), End> {
        let mut idle = self.served.clock.deadline(self.via.idle_window());
        let Self { incoming, outgoing, told, via, .. } = self;
        let via = *via;
        let next = async {
            loop {
                tokio::select! {
                    biased;
                    request = incoming.message::<Request>(true) => return request,
                    () = &mut idle => return Err(io::ErrorKind::UnexpectedEof.into()),
                    // The list's sender lasts as long as the connection.
                    _ = told.changed() => {
                        let list = told.borrow_and_update().clone();
                        let leaves = via == Via::Relay && !list.has_relay();
                        outgoing.message(&Reply::Told(list)).await?;
                        if leaves {
                            outgoing.close().await?;
                            return Err(io::ErrorKind::UnexpectedEof.into());
                        }
                    }
                }
            }
        };
        let request = while_inside(&mut self.judged_at, &self.caller, &self.served, next).await?;
        if !caller::within(&request, self.served.store) {
            return Err(BrokenProtocol("a request for another store's object").into());
        }
        let places = self.places.clone();
        let _exchange = places.exchanges.acquire().await.expect("the places are never closed");
        self.caller.permitted(&self.served, &request).await.map_err(End::Refused)?;
        let body = match request {
            Request::Create { length, .. }
            | Request::Replace { length, .. }
            | Request::SendPart { length, .. } => self.body(length).await?,
            _ => Vec::new(),
        };
        let reply = match self.execute(&request, body).await {
            Ok(Some(reply)) => reply,
            // It replied as it went.
            Ok(None) => return Ok(()),
            Err(Halted::Ended(end)) => return Err(end),
            Err(Halted::Failed(error)) => {
                // The device can have left the store while its request ran.
                self.caller.permitted(&self.served, &request).await.map_err(End::Refused)?;
                let failed = Failed::from(&error);
                if failed == Failed::Unavailable {
                    self.served.failed("do what a device asked", &error);
                }
                Reply::Failed(failed)
            }
        };
        let stored = stored_slot(&request, &reply);
        if stored {
            self.served.slots_stored.fetch_add(1, Ordering::SeqCst);
        }
        let sent = self.outgoing.message(&reply).await;
        if stored {
            // Also when the device is gone before its reply.
            self.served.read_stored().await;
        }
        Ok(sent?)
    }

    /// Take in a request's body, unless the device leaves the store before
    /// it has arrived.
    async fn body(&mut self, length: u64) -> Result<Vec<u8>, End> {
        if length > OWN_COMPUTER_PART_SIZE as u64 {
            return Err(BrokenProtocol("a request's body exceeds its bound").into());
        }
        let mut body = Vec::new();
        while (body.len() as u64) < length {
            let next = self.incoming.next();
            match while_inside(&mut self.judged_at, &self.caller, &self.served, next).await? {
                Frame::Data(bytes) if body.len() as u64 + bytes.len() as u64 <= length => {
                    body.extend_from_slice(&bytes);
                }
                _ => return Err(BrokenProtocol("a request's body is not what it said").into()),
            }
        }
        Ok(body)
    }

    /// The publication of the object at `path`, which goes through while the
    /// caller may still make it.
    fn publication(&self, path: &ObjectPath, change: ObjectChange) -> PublicationRequest {
        let gate =
            WhileInside { access: self.served.access.clone(), caller: self.caller.clone(), change };
        PublicationRequest::new(Arc::new(gate), path.clone())
    }

    /// The device that asks, which can have left the store since it was judged.
    fn device(&self) -> Result<DeviceId, End> {
        match self.caller.standing(self.served.access.as_ref()) {
            CallerStanding::Inside(device) => Ok(device),
            CallerStanding::Stopped(stop) => Err(End::Refused(Refusal::Stopped(stop))),
            CallerStanding::Unknown => {
                Err(BrokenProtocol("a request of a device that is not in the store").into())
            }
        }
    }

    /// The session that a device's request names, in that device's folder.
    fn session(&self, upload: &Upload) -> Result<UploadSession, End> {
        let device = self.device()?;
        let location = self.served.location.clone();
        let mut session = UploadSession::planned_on_computer(
            device,
            location.clone(),
            upload.path.clone(),
            upload.total,
            upload.id,
        );
        session.confirmed = upload.confirmed;
        match session.check(&location) {
            Ok(()) => Ok(session),
            Err(error) => {
                tracing::warn!(%error, "a device named an upload session that none records");
                Err(BrokenProtocol("an upload session that no device records").into())
            }
        }
    }

    /// Do what a permitted request asks. A read and a listing reply as they
    /// go, and leave no reply to send.
    async fn execute(&mut self, request: &Request, body: Vec<u8>) -> Result<Option<Reply>, Halted> {
        let storage = &self.served.storage;
        Ok(Some(match request {
            Request::Create { path, .. } => {
                let publication = self.publication(path, ObjectChange::Create);
                Reply::Created(storage.create_object(&publication, path, &body).await?)
            }
            Request::Replace { previous, .. } => {
                let publication = self.publication(&previous.path, ObjectChange::Replace);
                storage.replace_object(&publication, previous, &body).await?;
                Reply::Done
            }
            Request::Status { path } => Reply::Status(storage.status(path).await?),
            Request::Read { path, range } => {
                let range = range.map(|(start, end)| ByteRange::new(start, end)).transpose()?;
                self.send_object(path, range).await?;
                return Ok(None);
            }
            Request::List { prefix } => {
                self.send_listing(prefix).await?;
                return Ok(None);
            }
            Request::Delete { path } => {
                storage.delete(path).await?;
                Reply::Done
            }
            Request::ResumeUpload(upload) => {
                let mut session = self.session(upload)?;
                let publication = self.publication(&upload.path, ObjectChange::Create);
                storage.resume_upload(&publication, &mut session).await?;
                Reply::Resumed { published: session.is_complete() }
            }
            Request::SendPart { upload, .. } => {
                let mut session = self.session(upload)?;
                let part = session.next_part(body.len())?;
                let publication = self.publication(&upload.path, ObjectChange::Create);
                let unheard = ByteProgress::unread();
                storage.upload_part(&publication, &mut session, &body, part.end, &unheard).await?;
                Reply::Done
            }
            Request::FinishUpload(upload) => {
                let mut session = self.session(upload)?;
                let publication = self.publication(&upload.path, ObjectChange::Create);
                storage.finish_upload(&publication, &mut session).await?;
                Reply::Done
            }
            Request::DeviceUploads { device } => Reply::Uploads(
                storage
                    .device_uploads(self.served.store, *device)
                    .await?
                    .into_iter()
                    .filter_map(|left| match left.0 {
                        Left::OwnComputerSession { id, .. } => Some(id),
                        _ => None,
                    })
                    .collect(),
            ),
            Request::EndUpload { device, id } => {
                let store = self.served.store;
                let left = Left::OwnComputerSession { store, device: *device, id: *id };
                storage.end_left_upload(&LeftUpload(left)).await?;
                Reply::Done
            }
            Request::GivePhone { phone } => {
                let device = self.device()?;
                let agreements = &self.served.agreements;
                agreements.keep(device, *phone).await?;
                // The save above runs to its end. The wait for the relay ends as soon as
                // history stops the caller.
                let listed = async { Ok(agreements.listed(phone).await) };
                let listed =
                    while_inside(&mut self.judged_at, &self.caller, &self.served, listed).await?;
                Reply::PhoneKept { listed }
            }
        }))
    }

    /// Send an object's metadata, then its bytes at the pace the device takes
    /// them, with one step of them in memory at a time.
    async fn send_object(
        &mut self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<(), Halted> {
        let served = self.served.clone();
        let mut object = served.storage.stream_object(path, range, &ByteProgress::unread()).await?;
        self.outgoing.message(&Reply::Reading(object.metadata().clone())).await?;
        let mut step = vec![0; DATA_LIMIT];
        loop {
            let count = object.read(&mut step).await?;
            if count == 0 {
                return Ok(());
            }
            let sending = self.outgoing.data(&step[..count]);
            while_inside(&mut self.judged_at, &self.caller, &served, sending).await?;
        }
    }

    /// Send a listing a page at a time.
    async fn send_listing(&mut self, prefix: &ObjectPrefix) -> Result<(), Halted> {
        let served = self.served.clone();
        let mut names = ObjectListing::new(prefix.clone(), CloudProvider::OwnComputer);
        let mut walk = served.storage.walk(prefix);
        while let Some(objects) = walk.next(&mut names).await? {
            let page = Reply::Listed { objects, more: true };
            let sending = self.outgoing.message(&page);
            while_inside(&mut self.judged_at, &self.caller, &served, sending).await?;
        }
        self.outgoing.message(&Reply::Listed { objects: Vec::new(), more: false }).await?;
        Ok(())
    }
}

/// Whether a request stored a slot, by its reply.
fn stored_slot(request: &Request, reply: &Reply) -> bool {
    match (request, reply) {
        (Request::Create { path, .. }, Reply::Created(_)) => path.slot_number().is_some(),
        (Request::FinishUpload(upload), Reply::Done)
        | (Request::ResumeUpload(upload), Reply::Resumed { published: true }) => {
            upload.path.slot_number().is_some()
        }
        _ => false,
    }
}

/// Run a step of an exchange, which ends as soon as history stops the
/// caller.
async fn while_inside<T>(
    judged_at: &mut u64,
    caller: &Caller,
    served: &Served,
    step: impl Future<Output = io::Result<T>>,
) -> Result<T, End> {
    let mut step = std::pin::pin!(step);
    loop {
        tokio::select! {
            biased;
            () = served.access.changed(*judged_at) => {
                *judged_at = served.access.changes();
                if let CallerStanding::Stopped(stop) = caller.standing(served.access.as_ref()) {
                    return Err(End::Refused(Refusal::Stopped(stop)));
                }
            }
            done = &mut step => return Ok(done?),
        }
    }
}
