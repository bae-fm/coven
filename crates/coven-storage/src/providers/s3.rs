use super::pagination::Pagination;
use crate::providers::http_client::HttpClient;
use crate::session::{PlanStart, S3Part, SessionState, StartSent};
use crate::*;
use async_trait::async_trait;
use coven_crypto::SecretText;
use coven_foundation::{clock::ClockRef, id_source::IdSourceRef};

#[path = "s3_body.rs"]
mod body;
#[path = "s3_client.rs"]
mod client;
#[path = "s3_clock.rs"]
mod clock;
#[path = "s3_destination.rs"]
mod destination;
#[path = "s3_endpoint.rs"]
mod endpoint;
#[path = "s3_error.rs"]
mod error;
#[path = "s3_location_marker.rs"]
mod location_marker;
#[path = "s3_object_headers.rs"]
mod object_headers;
#[path = "s3_objects.rs"]
mod objects;
#[path = "s3_reply.rs"]
mod reply;
#[path = "s3_request.rs"]
mod request;
#[path = "s3_uploads.rs"]
mod uploads;
use client::S3Client;
use destination::Destination;
use endpoint::Endpoint;
use error::native_code;
pub(crate) use error::{response_retry_after, response_status};
use object_headers::ObjectHeaders;
use objects::{CopyObject, DeleteObject, GetObject, HeadObject, Markers, PutObject};
use uploads::{
    AbortMultipartUpload, CompleteMultipartUpload, CreateMultipartUpload, ListMultipartUploads,
    ListParts, UploadPart,
};
#[path = "s3_profile.rs"]
mod profile;
#[path = "s3_versioning.rs"]
mod versioning;
pub(crate) use profile::settings as s3_settings;
pub(crate) use versioning::check as check_s3_versioning;
#[path = "s3_copy_upload.rs"]
mod copy_upload;
#[path = "s3_detect.rs"]
mod detect;
#[path = "s3_left_uploads.rs"]
mod left_uploads;
#[path = "s3_listing.rs"]
mod listing;
#[path = "s3_metadata.rs"]
mod metadata;
#[path = "s3_parts.rs"]
mod parts;
#[path = "s3_planned_upload.rs"]
mod planned_upload;
#[path = "s3_read.rs"]
mod read;
#[path = "s3_restart.rs"]
mod restart;
pub(crate) use detect::detect;
#[path = "s3_member_policy.rs"]
mod member_policy;
pub(crate) use member_policy::member_policy;
#[cfg(any(test, feature = "dev-tools"))]
#[path = "s3_empty.rs"]
mod empty;
#[path = "s3_own_bucket.rs"]
mod own_bucket;
#[cfg(feature = "dev-tools")]
pub(crate) use empty::empty_bucket;
#[cfg(any(test, feature = "dev-tools"))]
pub use empty::EmptiedS3Bucket;
#[cfg(feature = "dev-tools")]
pub use empty::EmptyS3BucketError;
pub(crate) use own_bucket::check_new_store;

/// Refuse a profile or plain-http endpoint that contradicts the endpoint
/// (Appendix E.3).
pub(crate) fn check_s3_profile(
    endpoint: Option<&url::Url>,
    profile: Option<&crate::S3Profile>,
) -> Result<(), StorageError> {
    profile::select(endpoint, profile).map(drop)
}

/// S3 and compatible endpoints, using owner-provisioned buckets and manually supplied keys.
pub(crate) struct S3Storage {
    client: S3Client,
    config: StorageConfig,
    bucket: String,
    ids: IdSourceRef,
    #[cfg(test)]
    single_request_limit: u64,
}

impl S3Storage {
    /// Construct at a composition root. No credential discovery, IAM calls, key
    /// creation or revocation occurs.
    /// Every request, a clock retry included, waits for `cooldown` (§6.7, §20.7).
    pub(crate) fn new(
        config: StorageConfig,
        credentials: S3Credentials,
        clock: ClockRef,
        ids: IdSourceRef,
        cooldown: std::sync::Arc<dyn Cooldown>,
        http: HttpClient,
    ) -> Result<Self, StorageError> {
        let StorageConfig::S3 { endpoint, profile, .. } = &config else {
            return Err(
                StorageFailure::InvalidConfiguration.with_source("expected S3 configuration")
            );
        };
        let settings = profile::settings(endpoint.as_ref(), profile.as_ref())?.ok_or(
            StorageFailure::InvalidConfiguration
                .with_source("an uncatalogued S3 endpoint needs settings detected at setup"),
        )?;
        Self::with_settings(config, credentials, clock, ids, cooldown, settings, http)
    }
    /// Connect with explicit settings; detection probes candidates this way.
    fn with_settings(
        config: StorageConfig,
        credentials: S3Credentials,
        clock: ClockRef,
        ids: IdSourceRef,
        cooldown: std::sync::Arc<dyn Cooldown>,
        settings: S3Settings,
        http: HttpClient,
    ) -> Result<Self, StorageError> {
        let StorageConfig::S3 { bucket, region, endpoint, .. } = &config else {
            return Err(
                StorageFailure::InvalidConfiguration.with_source("expected S3 configuration")
            );
        };
        credentials.validate()?;
        let client = S3Client::new(
            http,
            Endpoint::new(endpoint.as_ref(), region, bucket)?,
            region.clone(),
            settings,
            credentials,
            clock,
            cooldown,
        );
        Ok(Self {
            client,
            bucket: bucket.clone(),
            config,
            ids,
            #[cfg(test)]
            single_request_limit: crate::session::S3_REQUEST_LIMIT,
        })
    }
    async fn put(
        &self,
        publication: Option<&PublicationRequest>,
        path: Destination<'_>,
        bytes: &[u8],
        expected: Option<&str>,
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        let revision = (path.is_replaceable()
            && self.client.settings().revision == S3Revision::ETag)
            .then(|| self.ids.new_id().to_string());
        let put = PutObject {
            key: path.as_str(),
            bytes,
            markers: Markers { upload: None, revision: revision.as_deref() },
            condition: Some(match expected {
                None => self.client.settings().single_put.header(),
                Some(token) => (self.client.settings().revision.match_header(), token),
            }),
            sent,
        };
        self.client.send(&put, publication).await
    }
    async fn create_at(
        &self,
        publication: Option<&PublicationRequest>,
        path: Destination<'_>,
        bytes: &[u8],
        sent: &ByteProgress,
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<(), StorageError> {
        match self.client.settings().copy_publication.single_request() {
            Some(condition) => {
                self.create_by_copy(publication, path, bytes, condition, sent, device).await
            }
            None => self.put(publication, path, bytes, None, sent).await,
        }
    }
    fn upload_id<'a>(&self, session: &'a UploadSession) -> Result<&'a str, StorageError> {
        match &session.state {
            SessionState::S3 { id, .. } | SessionState::S3Restart { id, .. } => Ok(id.as_str()),
            _ => Err(StorageFailure::SessionMismatch.into()),
        }
    }
    async fn completed(&self, session: &mut UploadSession) -> Result<(), StorageError> {
        self.confirm_published(session).await?;
        session.confirmed = session.total;
        session.state = SessionState::Complete;
        Ok(())
    }
    async fn confirm_published(&self, session: &UploadSession) -> Result<(), StorageError> {
        let (SessionState::S3 { token, .. } | SessionState::S3Planned { token, .. }) =
            &session.state
        else {
            return Err(StorageFailure::SessionMismatch.into());
        };
        self.confirm_marker(Destination::Object(session.path()), session.total, token).await
    }
    /// Whether `path` holds the object this publication's marker names: its
    /// `coven-upload` token and size. Another object is `AlreadyExists`; an
    /// absent one `SessionExpired`.
    async fn confirm_marker(
        &self,
        path: Destination<'_>,
        total: u64,
        token: &SecretText,
    ) -> Result<(), StorageError> {
        let head = HeadObject { key: path.as_str(), checksums: false };
        let object = match self.client.send(&head, None).await {
            Ok(object) => object,
            Err(error) if error.failure() == StorageFailure::NotFound => {
                return Err(StorageFailure::SessionExpired.with_source(error))
            }
            Err(error) => return Err(error),
        };
        if object.length != total || object.upload_marker.as_deref() != Some(token.as_str()) {
            return Err(StorageFailure::AlreadyExists.into());
        }
        Ok(())
    }
    async fn delete_key(&self, key: &str) -> Result<(), StorageError> {
        match self.client.send(&DeleteObject { key }, None).await {
            Ok(()) => Ok(()),
            Err(error) if matches!(native_code(&error), Some("NoSuchKey" | "NotFound")) => {
                tracing::debug!("S3 object already absent");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl ProviderOps for S3Storage {
    async fn create_location_marker(
        &self,
        store: coven_foundation::id_source::StoreId,
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<(), StorageError> {
        self.create_at(
            None,
            Destination::LocationMarker(store),
            store.to_string().as_bytes(),
            &ByteProgress::unread(),
            device,
        )
        .await
    }
    async fn read_location_marker(&self) -> Result<Vec<u8>, StorageError> {
        self.location_marker_bytes().await
    }
    async fn s3_access_key_id(&self) -> Option<String> {
        Some(self.client.access_key_id())
    }
    async fn set_s3_credentials(&self, credentials: S3Credentials) -> Result<(), StorageError> {
        credentials.validate()?;
        self.client.set_credentials(credentials);
        Ok(())
    }
    fn config(&self) -> StorageConfig {
        self.config.clone()
    }
    fn single_request_limit(&self) -> u64 {
        #[cfg(test)]
        {
            self.single_request_limit
        }
        #[cfg(not(test))]
        {
            crate::session::S3_REQUEST_LIMIT
        }
    }
    async fn create(
        &self,
        publication: &PublicationRequest,
        path: &ObjectPath,
        bytes: &[u8],
        sent: &ByteProgress,
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<Option<StoredObject>, StorageError> {
        // Exact status supplies the object. A PUT reply carries no
        // publication time. A copy reply's `LastModified` equals HEAD's at
        // whole seconds on every certified copy profile, but the rest of the
        // reply differs from HEAD's: SeaweedFS sends its ETag unquoted, GCS no
        // checksum (suite 6, spec/storage-certification.md, Appendix E.11).
        self.create_at(Some(publication), Destination::Object(path), bytes, sent, device).await?;
        Ok(None)
    }
    async fn replace(
        &self,
        publication: &PublicationRequest,
        previous: &StoredObject,
        bytes: &[u8],
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<(), StorageError> {
        let path = &previous.path;
        if let Some(condition) = self.client.settings().copy_publication.single_request() {
            return self
                .publish_by_copy(
                    Some(publication),
                    Destination::Object(path),
                    bytes,
                    condition,
                    Some(&previous.replace_token),
                    &ByteProgress::unread(),
                    device,
                )
                .await
                .map_err(StorageError::replacement);
        }
        self.put(
            Some(publication),
            Destination::Object(path),
            bytes,
            Some(&previous.replace_token),
            &ByteProgress::unread(),
        )
        .await
        .map_err(StorageError::replacement)
    }
    async fn status(&self, path: &ObjectPath) -> Result<Option<StoredObject>, StorageError> {
        let head =
            HeadObject { key: path.as_str(), checksums: self.client.settings().request_checksums };
        match self.client.send(&head, None).await {
            Ok(object) => {
                let size = object.length;
                Ok(Some(metadata::observation(&self.client.settings(), path, object, size)?))
            }
            Err(error) if error.failure() == StorageFailure::NotFound => {
                // HEAD's 404 has no body: distinguish the object from its bucket.
                // The zero-entry listing checks the bucket, as detection's
                // `BucketList` probe showed the service answers it. Object
                // absence comes from the exact HEAD, never from the listing.
                self.list_page(self.client.settings().listing, path.as_str(), None, None, Some(0))
                    .await
                    .map_err(super::http::container_error)?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
    async fn stream_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        // The response body yields bytes as they arrive; the connection
        // hears its reads.
        _received: &ByteProgress,
    ) -> Result<ObjectStream<'_>, StorageError> {
        self.get(path, range).await
    }
    async fn list(&self, listing: &mut ObjectListing) -> Result<(), StorageError> {
        let prefix = listing.prefix().clone();
        let mut marker = None;
        let mut seen = Pagination::new();
        loop {
            let response = self
                .list_page(
                    self.client.settings().listing,
                    prefix.as_str(),
                    None,
                    marker.as_deref(),
                    None,
                )
                .await?;
            if !response.folders.is_empty() {
                return Err(
                    StorageFailure::Protocol.with_source("S3 returned folders without a delimiter")
                );
            }
            for object in response.contents {
                // Upload temporaries and detection probes are outside D10 too.
                let Some(path) = listing.object_path(&object.key)? else {
                    continue;
                };
                if path.is_replaceable()
                    || self.client.settings().revision == S3Revision::Generation
                {
                    // ListObjectsV2 has neither native versions nor user metadata.
                    // Exact status supplies the replacement revision; an intervening
                    // deletion is absence, while a failed lookup fails the listing.
                    if let Some(current) = self.status(&path).await? {
                        listing.insert(current)?;
                    } else {
                        tracing::debug!(
                            path = path.as_str(),
                            "S3 listed object was deleted before exact status"
                        );
                    }
                } else {
                    listing.insert(StoredObject {
                        object_id: object.key,
                        revision: object.etag.clone(),
                        replace_token: object.etag,
                        path,
                        size: object.size,
                        stored_at: object.stored_at,
                        time_resolution: std::time::Duration::from_secs(1),
                        checksum: None,
                    })?;
                }
            }
            let Some(next) = response.next else {
                break;
            };
            seen.check(&next)?;
            marker = Some(next);
        }
        Ok(())
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StorageError> {
        self.delete_key(path.as_str()).await
    }
    async fn grant_access(&self, _account: &str) -> Result<AccessGrant, StorageError> {
        Ok(AccessGrant::CreateAccessKey)
    }
    async fn revoke_access(&self, _account: &str) -> Result<Vec<RetainedAccess>, StorageError> {
        Err(StorageFailure::InvalidConfiguration.with_source("S3 has no account sharing"))
    }
    async fn begin_upload(
        &self,
        _publication: &PublicationRequest,
        path: &ObjectPath,
        total: u64,
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<UploadSession, StorageError> {
        // A copy above the single-copy limit cannot publish atomically (§20.6).
        if let Some(condition) = self.client.settings().copy_publication.multipart() {
            if let Some(limit) = condition.single_copy_limit().filter(|limit| total > *limit) {
                return Err(StorageFailure::CopyTooLarge { size: total, limit }.into());
            }
        }
        let part_size = crate::session::s3_part_size(total)?;
        // The upload is named before any request: the caller records the
        // session, and the first part initiates the native upload (Appendix E.10).
        let token = SecretText::new(self.ids.new_id().to_string());
        Ok(UploadSession {
            device,
            location: self.config(),
            path: path.clone(),
            total,
            confirmed: 0,
            part_size,
            state: SessionState::S3Planned { token, started: PlanStart::Unstarted },
        })
    }
    async fn resume_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if matches!(session.state, SessionState::S3Restart { .. }) {
            return self
                .require_restart(publication, session, StorageFailure::SessionExpired.into())
                .await;
        }
        if let SessionState::S3Planned { started, .. } = session.state {
            // Nothing is at an unmarked plan's name, nor yet at a marked one
            // whose first part this process has not sent (Appendix E.10).
            if started != PlanStart::MayHaveStarted {
                return Ok(());
            }
            if self.owns_session_key(session) {
                // Every upload at this name is this plan's: one whose start's
                // reply was lost, or one started before the device stopped.
                self.abort_initiated(publication, session).await?;
                self.recover_completed_upload(publication, session).await?;
                if let SessionState::S3Planned { started, .. } = &mut session.state {
                    *started = PlanStart::Unstarted;
                }
                return Ok(());
            }
            return self.restart_shared_plan(session).await;
        }
        let id = SecretText::new(self.upload_id(session)?.to_owned());
        let key = self.session_key(session)?;
        let mut marker = None;
        let mut seen = Pagination::new();
        let mut parts = Vec::new();
        let mut confirmed = 0u64;
        loop {
            let list = ListParts { key: &key, upload: id.as_str(), marker: marker.as_deref() };
            let page = match self.client.send(&list, Some(publication)).await {
                Ok(page) => page,
                Err(error) if native_code(&error) == Some("NoSuchUpload") => {
                    return self.recover_completed_upload(publication, session).await
                }
                Err(error) => return Err(error),
            };
            // The parts the upload holds, whichever arrived first, which S3
            // lists by number, each once.
            for part in page.parts {
                if !part.fits(session.total, session.part_size)
                    || parts.last().is_some_and(|last: &S3Part| last.number >= part.number)
                {
                    return Err(StorageFailure::Protocol.with_source("S3 upload has invalid parts"));
                }
                confirmed += part.size;
                parts.push(part);
            }
            let Some(next) = page.next else {
                break;
            };
            seen.check(&next)?;
            marker = Some(next);
        }
        // Every part the session records stays listed: a part the upload
        // holds that the session doesn't record is one whose reply was lost.
        if let SessionState::S3 { parts: recorded, .. } = &mut session.state {
            if recorded.iter().any(|kept| parts.iter().all(|part| part.number != kept.number)) {
                return Err(StorageFailure::Protocol.with_source("S3 lost confirmed parts"));
            }
            *recorded = parts;
        }
        session.confirmed = confirmed;
        Ok(())
    }
    async fn upload_part(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
        bytes: &[u8],
        end: u64,
        sent: &ByteProgress,
    ) -> Result<(), StorageError> {
        if matches!(session.state, SessionState::S3Restart { .. }) {
            return Err(StorageFailure::SessionExpired.into());
        }
        if let SessionState::S3Planned { token, started } = &mut session.state {
            // A restored marked plan resumes first, and one whose start this
            // process sent may have started an upload already.
            if *started == PlanStart::MayHaveStarted {
                return Err(StorageFailure::SessionMismatch.into());
            }
            // Until it settles, the start may go out at any moment.
            *started = PlanStart::MayHaveStarted;
            let token = token.clone();
            let start = StartSent::default();
            let begun = match self.session_key(session) {
                Ok(key) => self.initiate(publication, &key, &token, &start).await,
                Err(error) => Err(error),
            };
            match begun {
                Ok(id) => session.state = SessionState::S3 { id, token, parts: Vec::new() },
                Err(error) => {
                    session.start_failed(&start);
                    return Err(error);
                }
            }
        }
        let part =
            self.send_part(publication, session, end - bytes.len() as u64, bytes, sent).await?;
        session.confirm(part)
    }
    async fn send_independent_part(
        &self,
        publication: &PublicationRequest,
        session: &UploadSession,
        offset: u64,
        bytes: &[u8],
        sent: &ByteProgress,
    ) -> Result<crate::ConfirmedPart, StorageError> {
        self.send_part(publication, session, offset, bytes, sent).await
    }
    async fn finish_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if matches!(session.state, SessionState::S3Restart { .. }) {
            return self
                .require_restart(publication, session, StorageFailure::SessionExpired.into())
                .await;
        }
        if session.confirmed != session.total {
            return Err(StorageFailure::InvalidPart.into());
        }
        let create_once = self.client.settings().copy_publication == S3CopyPublication::Never;
        match self.complete(session, create_once, Some(publication)).await {
            Ok(()) => {
                if self.client.settings().copy_publication.multipart().is_some() {
                    return self.publish_copy(publication, session).await;
                }
                session.state = SessionState::Complete;
                Ok(())
            }
            Err(error)
                if matches!(native_code(&error), Some("NoSuchUpload" | "PreconditionFailed")) =>
            {
                self.recover_completed_upload(publication, session).await
            }
            // A concurrent mutation, under any service's code (Appendix E.10).
            Err(error) if error.failure() == StorageFailure::Conflict => {
                self.require_restart(
                    publication,
                    session,
                    StorageFailure::SessionExpired.with_source(error),
                )
                .await
            }
            Err(error) => Err(error),
        }
    }
    async fn device_uploads(
        &self,
        store: coven_foundation::id_source::StoreId,
        device: coven_foundation::id_source::DeviceId,
    ) -> Result<Vec<crate::LeftUpload>, StorageError> {
        self.left_uploads(store, device).await
    }
    async fn settled_claim_uploads(
        &self,
        store: coven_foundation::id_source::StoreId,
        through: u64,
    ) -> Result<Vec<crate::LeftUpload>, StorageError> {
        self.settled_claims(store, through).await
    }
    async fn detection_leftovers(
        &self,
        store: coven_foundation::id_source::StoreId,
        run: uuid::Uuid,
    ) -> Result<Vec<crate::LeftUpload>, StorageError> {
        self.detection_leftovers(store, run).await
    }
    async fn end_left_upload(&self, upload: &crate::LeftUpload) -> Result<(), StorageError> {
        self.end_left(upload).await
    }
    async fn abort_upload(
        &self,
        publication: &PublicationRequest,
        session: &UploadSession,
    ) -> Result<(), StorageError> {
        if let SessionState::S3Planned { started, .. } = session.state {
            // Nothing is at the name of a plan whose first part was never sent.
            if started != PlanStart::MayHaveStarted {
                return Ok(());
            }
            // At a shared name nothing tells a stray from another device's
            // upload: the plan ends nothing and is forgotten (Appendix E.10).
            if !self.owns_session_key(session) {
                return Ok(());
            }
            let aborted = self.abort_initiated(publication, session).await;
            // Without a copy the upload's name is the destination itself.
            if self.client.settings().copy_publication.multipart().is_none() {
                return aborted;
            }
            return crate::transfer::with_cleanup(aborted, self.delete_temporary(session).await);
        }
        let result = self
            .abort_multipart(
                &self.session_key(session)?,
                self.upload_id(session)?,
                Some(publication),
            )
            .await;
        if self.client.settings().copy_publication.multipart().is_some() {
            crate::transfer::with_cleanup(result, self.delete_temporary(session).await)
        } else {
            result
        }
    }
}

#[cfg(test)]
#[path = "s3_tests.rs"]
mod tests;
