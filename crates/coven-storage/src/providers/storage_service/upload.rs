//! An upload of a storage service: the service begins it, the parts go to the
//! storage supplier by links that the service signs, and the service puts the
//! object at its path.

use super::{
    provider_error, transport, unexpected, StorageServiceClient, SupplierAnswer, PROVIDER,
};
use crate::session::{confirmed_by_service, Confirmation, SessionState};
use crate::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use coven_service::protocol::{Progress, Reply, Request, Upload};
use reqwest::{header, Method};

/// The upload of `session` as the service knows it.
pub(super) fn named(session: &UploadSession) -> Result<Upload, StorageError> {
    let SessionState::StorageService { id, .. } = session.state else {
        return Err(StorageFailure::SessionMismatch.into());
    };
    Ok(Upload { path: session.path.clone(), id, size: session.total })
}

impl StorageServiceClient {
    /// Have the service begin the session's upload, unless it did.
    pub(super) async fn begin(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        let upload = named(session)?;
        let SessionState::StorageService { begun, note, .. } = &mut session.state else {
            return Err(StorageFailure::SessionMismatch.into());
        };
        if !*begun {
            let request = Request::BeginUpload { upload, note: note.clone() };
            self.done(request, || publication.check()).await?;
            *begun = true;
        }
        Ok(())
    }

    /// Begin the session's upload, or learn how far it is.
    pub(super) async fn resume(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if session.needs_initiation() {
            return self.begin(publication, session).await;
        }
        let request = Request::ResumeUpload(named(session)?);
        let unheard = ByteProgress::unread();
        match self.ask(request, &[], || publication.check(), &unheard).await?.0 {
            Reply::Resumed(Progress::Published) => session.published(),
            Reply::Resumed(Progress::Parts(arrived)) => {
                let confirmed = confirmed_by_service(session.total, session.part_size, &arrived)
                    .map_err(|error| provider_error(StorageFailure::Protocol, error))?;
                if let SessionState::StorageService { parts, .. } = &mut session.state {
                    *parts = arrived;
                }
                session.confirmed = confirmed;
            }
            _ => return Err(unexpected()),
        }
        Ok(())
    }

    /// Send the part that starts at `offset` to the supplier.
    pub(super) async fn send_part(
        &self,
        publication: &PublicationRequest,
        session: &UploadSession,
        offset: u64,
        bytes: &[u8],
        sent: &ByteProgress,
    ) -> Result<ConfirmedPart, StorageError> {
        let number = u32::try_from(offset / session.part_size as u64 + 1)
            .map_err(|error| StorageFailure::InvalidPart.with_source(error))?;
        let mut sum = coven_crypto::ObjectHasher::new();
        sum.update(bytes);
        let sha256 = *sum.finish().as_bytes();
        let request = Request::SignPart { upload: named(session)?, number, sha256 };
        let Reply::SendPartTo { url } = self.answer(request).await? else {
            return Err(unexpected());
        };
        publication.check()?;
        let request = self
            .http
            .request(Method::PUT, url)
            .header(header::CONTENT_LENGTH, bytes.len())
            .header("x-amz-checksum-sha256", STANDARD.encode(sha256))
            .body(bytes.to_vec())
            .build()
            .map_err(|error| transport(PROVIDER, error))?;
        let response =
            self.http.execute(request, sent).await.map_err(|error| error.into_storage(PROVIDER))?;
        if response.status().is_success() {
            return Ok(ConfirmedPart(Confirmation::StorageService { number }));
        }
        let answer = SupplierAnswer::of(response).await?;
        // The upload ended, or an earlier request completed it: resuming the
        // session tells which.
        let failure = match answer.code() {
            "NoSuchUpload" => StorageFailure::SessionExpired,
            _ => StorageFailure::Network,
        };
        Err(answer.error(failure))
    }

    /// Have the service put the object at its path.
    pub(super) async fn finish(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if session.confirmed != session.total {
            return Err(StorageFailure::InvalidPart.into());
        }
        let request = Request::FinishUpload(named(session)?);
        self.done(request, || publication.check()).await?;
        session.published();
        Ok(())
    }
}
