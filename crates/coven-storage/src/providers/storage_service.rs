//! The provider of a store that a storage service keeps (§20.11, format.md
//! D16): each operation is a signed request to the service, and a large object
//! goes straight to and from the service's storage supplier, by links that the
//! service signs.

mod answer;
mod download;
mod upload;

use crate::left_upload::Left;
use crate::providers::http::{checked, transport};
use crate::providers::http_client::HttpClient;
use crate::*;
pub(crate) use answer::{provider_error, ServiceAnswer, SupplierAnswer};
use coven_crypto::{AccessKeys, Keeper};
use coven_foundation::clock::ClockRef;
use coven_foundation::id_source::{DeviceId, IdSourceRef, StoreId};
use coven_foundation::locks::lock_unpoisoned;
use coven_service::protocol::{
    read_answer, signed_request, Failed, Message, RateLimit, Refusal, Reply, Request,
    ServiceObject, SMALL_OBJECT_LIMIT,
};
use reqwest::{header, Method};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};
use uuid::Uuid;

const PROVIDER: CloudProvider = CloudProvider::StorageService;

/// This device's end of a store that a storage service keeps.
pub(crate) struct StorageServiceClient {
    address: ServiceAddress,
    access: AccessKeys,
    introduction: Arc<dyn Introduction>,
    http: HttpClient,
    clock: ClockRef,
    ids: IdSourceRef,
    /// The seconds that the service's clock is ahead of this device's own, as
    /// the service's latest refusal of a request's time told.
    ahead: AtomicI64,
    /// The moment of this clock before which the service signs no download.
    downloads_from: Mutex<Option<Duration>>,
}

impl StorageServiceClient {
    pub(crate) fn new(
        address: ServiceAddress,
        access: AccessKeys,
        introduction: Arc<dyn Introduction>,
        http: HttpClient,
        clock: ClockRef,
        ids: IdSourceRef,
    ) -> Self {
        Self {
            address,
            access,
            introduction,
            http,
            clock,
            ids,
            ahead: AtomicI64::new(0),
            downloads_from: Mutex::new(None),
        }
    }

    /// This device's own Unix second.
    fn now(&self) -> Result<u64, StorageError> {
        let now = self
            .clock
            .now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| StorageFailure::ClockSkew.with_source(error))?;
        Ok(now.as_secs())
    }

    /// Ask the service, sending an object's `bytes` after the request. Returns
    /// its reply, when that is neither a refusal nor a failure, with the bytes
    /// after the reply. `ready` is asked before each sending.
    ///
    /// The service did nothing for a request that it refused. Two refusals can
    /// come from what the device said of itself, which is then said again: the
    /// time of a wrong clock, and a stop, which can be one of the pair that the
    /// device had as it made the request. What the service answers then counts.
    async fn ask(
        &self,
        request: Request,
        bytes: &[u8],
        ready: impl Fn() -> Result<(), StorageError> + Send,
        sent: &ByteProgress,
    ) -> Result<(Reply, Vec<u8>), StorageError> {
        let (mut corrected, mut said_again) = (false, false);
        loop {
            let own = self.now()?;
            let message = Message {
                time: own.saturating_add_signed(self.ahead.load(Ordering::Acquire)),
                statements: self
                    .introduction
                    .statements(Keeper::Service(self.address.as_str()), &self.access.public())
                    .await?,
                code: self.introduction.code(),
                request: request.clone(),
            };
            ready()?;
            let answer = self.exchange(&message, bytes, sent).await?;
            let (reply, bytes) = read_answer(&answer)
                .map_err(|error| provider_error(StorageFailure::Protocol, error))?;
            let answer = match reply {
                Reply::Refused(Refusal::ClockSkew { now }) if !corrected => {
                    // Requests that go out together correct it alike.
                    let ahead = i128::from(now) - i128::from(own);
                    let ahead = i64::try_from(ahead)
                        .map_err(|error| StorageFailure::ClockSkew.with_source(error))?;
                    self.ahead.store(ahead, Ordering::Release);
                    corrected = true;
                    continue;
                }
                Reply::Refused(Refusal::Stopped(_)) if !said_again => {
                    said_again = true;
                    continue;
                }
                Reply::Refused(refusal) => ServiceAnswer::Refused(refusal),
                Reply::Failed(failed) => ServiceAnswer::Failed(failed),
                reply => return Ok((reply, bytes.to_vec())),
            };
            return Err(self.told(answer).await);
        }
    }

    async fn exchange(
        &self,
        message: &Message,
        bytes: &[u8],
        sent: &ByteProgress,
    ) -> Result<Vec<u8>, StorageError> {
        let (address, store) = (self.address.as_str(), self.introduction.store());
        let body = signed_request(&self.access, address, store, message, bytes)
            .map_err(|error| StorageFailure::Encoding.with_source(error))?;
        let request = self
            .http
            .request(Method::POST, format!("{address}/stores/{store}"))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body(body)
            .build()
            .map_err(|error| transport(PROVIDER, error))?;
        let response = self
            .http
            .execute(request, &ByteProgress::unread())
            .await
            .map_err(|error| error.into_storage(PROVIDER))?;
        // The service answers each request that reached it with one status. Any
        // other is from what stands before it.
        let response = checked(PROVIDER, response).await?;
        sent.moved(bytes.len() as u64);
        let answer = response.bytes().await.map_err(|error| transport(PROVIDER, error))?;
        Ok(answer.to_vec())
    }

    /// The error of what the service answered in place of what was asked. What
    /// it says of this device and of the downloads is recorded first.
    async fn told(&self, answer: ServiceAnswer) -> StorageError {
        match answer {
            ServiceAnswer::Refused(Refusal::Stopped(stop)) => {
                if let Err(error) = self.introduction.stopped(stop).await {
                    return error;
                }
            }
            ServiceAnswer::Failed(Failed::Limited { limit: RateLimit::Downloads, seconds }) => {
                let from = self.clock.elapsed() + Duration::from_secs(u64::from(seconds));
                *lock_unpoisoned(&self.downloads_from) = Some(from);
            }
            _ => {}
        }
        answer.into()
    }

    /// Ask for something that says no bytes and stores none.
    async fn answer(&self, request: Request) -> Result<Reply, StorageError> {
        let (reply, _) = self.ask(request, &[], || Ok(()), &ByteProgress::unread()).await?;
        Ok(reply)
    }

    /// Ask for something that only succeeds or fails.
    async fn done(
        &self,
        request: Request,
        ready: impl Fn() -> Result<(), StorageError> + Send,
    ) -> Result<(), StorageError> {
        match self.ask(request, &[], ready, &ByteProgress::unread()).await?.0 {
            Reply::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    /// Refuse a read of a range that needs a signed download while the service
    /// signs none. Each other request goes on, and so does a read of a whole
    /// object, which may be small: the service alone knows its size.
    fn downloads(&self, range: Option<ByteRange>) -> Result<(), StorageError> {
        let Some(from) = *lock_unpoisoned(&self.downloads_from) else { return Ok(()) };
        let remaining = from.saturating_sub(self.clock.elapsed());
        let large = range.is_some_and(|range| range.byte_count() > SMALL_OBJECT_LIMIT as u64);
        if large && !remaining.is_zero() {
            return Err(StorageFailure::RateLimited.with_source(CoolingDown { remaining }));
        }
        Ok(())
    }
}

/// A reply of another request.
fn unexpected() -> StorageError {
    provider_error(StorageFailure::Protocol, "a reply to another request")
}

/// What the service says is at a path.
fn stored(object: ServiceObject) -> StoredObject {
    let ServiceObject { path, size, stored_at, id, revision } = object;
    StoredObject {
        path,
        size,
        stored_at,
        time_resolution: Duration::from_nanos(1),
        object_id: id.to_string(),
        revision: revision.to_string(),
        replace_token: revision.to_string(),
        checksum: None,
    }
}

/// The refusal of a request about a provider account.
fn no_account<T>() -> Result<T, StorageError> {
    Err(StorageFailure::InvalidConfiguration
        .with_source("a storage service has no accounts to share a store with"))
}

#[async_trait::async_trait]
impl ProviderOps for StorageServiceClient {
    fn config(&self) -> StorageConfig {
        StorageConfig::StorageService { address: self.address.clone() }
    }

    fn single_request_limit(&self) -> u64 {
        SMALL_OBJECT_LIMIT as u64
    }

    async fn make_store(&self, permit: &str) -> Result<(), StorageError> {
        self.done(Request::Make { permit: permit.to_owned() }, || Ok(())).await
    }

    async fn present_permit(&self, permit: &str) -> Result<(), StorageError> {
        self.done(Request::Present { permit: permit.to_owned() }, || Ok(())).await
    }

    async fn storage_amount(&self) -> Result<StorageAmount, StorageError> {
        match self.answer(Request::Amount).await? {
            Reply::Amount(amount) => Ok(amount),
            _ => Err(unexpected()),
        }
    }

    async fn create(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        bytes: &[u8],
        sent: &ByteProgress,
        _device: DeviceId,
    ) -> Result<Option<StoredObject>, StorageError> {
        let request = Request::Create { path: path.clone(), note: publication.note().clone() };
        match self.ask(request, bytes, || publication.check(), sent).await?.0 {
            Reply::Created(object) => Ok(Some(stored(object))),
            _ => Err(unexpected()),
        }
    }

    async fn replace(
        &self,
        publication: &PublicationRequest,
        previous: &StoredObject,
        bytes: &[u8],
        _device: DeviceId,
    ) -> Result<(), StorageError> {
        let revision = coven_foundation::id_source::canonical_uuid(&previous.revision)
            .map_err(|error| provider_error(StorageFailure::Protocol, error))?;
        let request = Request::Replace { path: previous.path.clone(), revision };
        let unheard = ByteProgress::unread();
        match self.ask(request, bytes, || publication.check(), &unheard).await?.0 {
            Reply::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    async fn status(&self, path: &ObjectPath) -> Result<Option<StoredObject>, StorageError> {
        match self.answer(Request::Status { path: path.clone() }).await? {
            Reply::Status(object) => Ok(object.map(stored)),
            _ => Err(unexpected()),
        }
    }

    async fn stream_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        _received: &ByteProgress,
    ) -> Result<ObjectStream<'_>, StorageError> {
        self.downloads(range)?;
        let request = Request::Read {
            path: path.clone(),
            range: range.map(|range| (range.start(), range.end())),
        };
        match self.ask(request, &[], || Ok(()), &ByteProgress::unread()).await? {
            (Reply::Reading(object), bytes) => {
                ObjectStream::new(stored(object), range, std::io::Cursor::new(bytes))
            }
            (Reply::ReadAt { object, url, range: signed }, _) => {
                let object = stored(object);
                // The link reads what the service judged, so the request for
                // another path's object ends here.
                object.check(path)?;
                self.download(object, range, &url, signed).await
            }
            _ => Err(unexpected()),
        }
    }

    async fn list(&self, listing: &mut ObjectListing) -> Result<(), StorageError> {
        let mut after = None;
        loop {
            let request = Request::List { prefix: listing.prefix().clone(), after };
            let Reply::Listed { objects, more } = self.answer(request).await? else {
                return Err(unexpected());
            };
            let last = objects.last().map(|object| object.path.clone());
            for object in objects {
                listing.insert(stored(object))?;
            }
            match (more, last) {
                (false, _) => return Ok(()),
                (true, Some(last)) => after = Some(last),
                (true, None) => return Err(unexpected()),
            }
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StorageError> {
        self.done(Request::Delete { path: path.clone() }, || Ok(())).await
    }

    /// No provider step lets a member in: the store's history does.
    async fn grant_access(&self, _account: &str) -> Result<AccessGrant, StorageError> {
        no_account()
    }

    async fn revoke_access(&self, _account: &str) -> Result<Vec<RetainedAccess>, StorageError> {
        no_account()
    }

    /// Name the upload. The service begins it once the caller recorded the
    /// name, so an answer that is lost leaves no upload that nobody knows.
    async fn begin_upload(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        total: u64,
        device: DeviceId,
    ) -> Result<UploadSession, StorageError> {
        let (id, note) = (self.ids.new_id(), publication.note().clone());
        UploadSession::planned_at_service(device, self.config(), path.clone(), total, id, note)
    }

    async fn resume_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        self.resume(publication, session).await
    }

    async fn upload_part(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
        bytes: &[u8],
        end: u64,
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        self.begin(publication, session).await?;
        let offset = end - bytes.len() as u64;
        let part = self.send_part(publication, session, offset, bytes, sent).await?;
        session.confirm(part)
    }

    async fn send_independent_part(
        &self,
        publication: &PublicationRequest,
        session: &UploadSession,
        offset: u64,
        bytes: &[u8],
        sent: &ByteProgress,
    ) -> Result<ConfirmedPart, StorageError> {
        self.send_part(publication, session, offset, bytes, sent).await
    }

    async fn finish_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        self.finish(publication, session).await
    }

    async fn abort_upload(
        &self,
        _publication: &PublicationRequest,
        session: &UploadSession,
    ) -> Result<(), StorageError> {
        let request = Request::EndUpload { device: session.device, id: upload::named(session)?.id };
        self.done(request, || Ok(())).await
    }

    async fn device_uploads(
        &self,
        _store: StoreId,
        device: DeviceId,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        match self.answer(Request::DeviceUploads { device }).await? {
            Reply::Uploads(ids) => {
                let left = |id: Uuid| LeftUpload(Left::ServiceUpload { device, id });
                Ok(ids.into_iter().map(left).collect())
            }
            _ => Err(unexpected()),
        }
    }

    /// The service keeps a claim's upload by its device, not by its slot.
    async fn settled_claim_uploads(
        &self,
        _store: StoreId,
        _through: u64,
    ) -> Result<Vec<LeftUpload>, StorageError> {
        Ok(Vec::new())
    }

    async fn end_left_upload(&self, upload: &LeftUpload) -> Result<(), StorageError> {
        let Left::ServiceUpload { device, id } = upload.0 else {
            return Err(StorageFailure::SessionMismatch.into());
        };
        self.done(Request::EndUpload { device, id }, || Ok(())).await
    }
}

#[cfg(test)]
#[path = "storage_service_tests.rs"]
mod tests;
