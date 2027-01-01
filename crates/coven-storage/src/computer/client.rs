//! The provider of a store that another computer keeps (§20.2): each
//! operation goes to that computer over a connection this device opened.

mod connections;

use super::access::Introduction;
use super::dialer::ComputerDialer;
use super::link::{read_message, BrokenProtocol, Frame};
use super::reach::ComputerReach;
use super::tls::DeviceTls;
use super::wire::{ComputerAnswer, Refusal, Reply, Request, Upload};
use crate::left_upload::Left;
use crate::providers::own_computer_error;
use crate::session::{SessionState, OWN_COMPUTER_PART_SIZE};
use crate::*;
use bytes::{Buf, BytesMut};
use connections::{cut, tend, Lease};
pub(super) use connections::{Connections, Voucher};
use coven_crypto::{AccessKeys, ComputerKey};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::{DeviceId, IdSourceRef, StoreId};
use coven_foundation::task::{spawn_owned, OwnedTask};
use std::sync::Arc;

/// This device's end of a store that another computer keeps.
pub(crate) struct ComputerClient {
    key: ComputerKey,
    connections: Arc<Connections>,
    /// Tends the connections between the requests, until this drops.
    tending: OwnedTask,
    ids: IdSourceRef,
}

impl Drop for ComputerClient {
    fn drop(&mut self) {
        self.tending.abort();
    }
}

/// A reply of another request.
fn unexpected() -> StorageError {
    cut(BrokenProtocol("a reply to another request").into())
}

impl ComputerClient {
    pub(crate) fn new(
        config: &StorageConfig,
        access: &AccessKeys,
        introduction: Arc<dyn Introduction>,
        reach: Arc<ComputerReach>,
        dialer: Arc<dyn ComputerDialer>,
        clock: ClockRef,
        ids: IdSourceRef,
    ) -> Result<Self, StorageError> {
        let StorageConfig::OwnComputer { key, addresses } = config else {
            return Err(
                StorageFailure::InvalidConfiguration.with_source("the location is no computer's")
            );
        };
        let tls = DeviceTls::new(*key, access)
            .map_err(|error| own_computer_error(StorageFailure::InvalidConfiguration, error))?;
        let bugs = reach.bugs().clone();
        let connections = Arc::new(Connections::new(
            *key,
            addresses.clone(),
            access.public(),
            tls,
            introduction,
            reach,
            dialer,
            clock,
        ));
        let tending = tend(connections.clone());
        let tending =
            spawn_owned("tend the connections to the computer", bugs, tending, |_| async {});
        Ok(Self { key: *key, connections, tending, ids })
    }

    /// Ask for something whose reply carries no more than itself.
    async fn answer(&self, request: Request) -> Result<Reply, StorageError> {
        let (reply, lease) = self.connections.ask(request, &[], &ByteProgress::unread()).await?;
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
        let (reply, lease) = self.connections.ask(request, body, sent).await?;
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
            match lease.next().await? {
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
        StorageConfig::OwnComputer { key: self.key, addresses: self.connections.known() }
    }

    fn single_request_limit(&self) -> u64 {
        OWN_COMPUTER_PART_SIZE as u64
    }

    fn through_relay(&self) -> bool {
        self.connections.through_relay()
    }

    async fn relay_changes(&self, seen: bool) {
        self.connections.relay_changes(seen).await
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
        let (Reply::Created(object), lease) = self.connections.ask(request, bytes, sent).await?
        else {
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
            self.connections.ask(request, &[], &ByteProgress::unread()).await?
        else {
            return Err(unexpected());
        };
        let remaining = metadata.read_length(path, range)?;
        let body = ArrivingBody { lease: Some(lease), remaining, arrived: BytesMut::new() };
        ObjectStream::new(metadata, range, body)
    }

    async fn list(&self, listing: &mut ObjectListing) -> Result<(), StorageError> {
        let request = Request::List { prefix: listing.prefix().clone() };
        let (mut reply, mut lease) =
            self.connections.ask(request, &[], &ByteProgress::unread()).await?;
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
            reply = lease.reply().await?;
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
