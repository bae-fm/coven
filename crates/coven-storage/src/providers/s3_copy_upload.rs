use super::*;
use crate::transfer::with_cleanup;
use coven_foundation::id_source::DeviceId;

impl S3Storage {
    /// Assemble a session's uploaded parts; `create_once` refuses a
    /// destination that already has an object.
    pub(super) async fn complete(
        &self,
        session: &UploadSession,
        create_once: bool,
        publication: Option<&PublicationRequest>,
    ) -> Result<(), StorageError> {
        let SessionState::S3 { id, parts, .. } = &session.state else {
            return Err(StorageFailure::SessionMismatch.into());
        };
        let complete = CompleteMultipartUpload {
            key: &self.session_key(session)?,
            upload: id.as_str(),
            parts,
            create_once,
        };
        self.client.send(&complete, publication).await
    }

    /// The reserved temporary named by `token` in `device`'s folder of
    /// `store`, outside every object path (D10).
    fn temporary_key(
        &self,
        store: coven_foundation::id_source::StoreId,
        device: DeviceId,
        token: &SecretText,
    ) -> Result<String, StorageError> {
        let id = coven_foundation::id_source::canonical_uuid(token.as_str())
            .map_err(|source| StorageFailure::SessionMismatch.with_source(source))?;
        Ok(format!("{}{id}", self.uploads_folder(store, device)))
    }

    /// The key prefix of `device`'s reserved folder, which holds the
    /// temporaries of its copy uploads (D10).
    pub(super) fn uploads_folder(
        &self,
        store: coven_foundation::id_source::StoreId,
        device: DeviceId,
    ) -> String {
        format!("{}/", coven_format::path::device_uploads(store, device))
    }

    /// Where a session's native upload lives: its destination, or on a copy
    /// profile its temporary in the folder of the device that began it.
    pub(super) fn session_key(&self, session: &UploadSession) -> Result<String, StorageError> {
        let token = match &session.state {
            SessionState::S3 { token, .. }
            | SessionState::S3Restart { token, .. }
            | SessionState::S3Planned { token, .. } => token,
            _ => return Err(StorageFailure::SessionMismatch.into()),
        };
        match self.client.settings().copy_publication.multipart() {
            None => Ok(session.path().as_str().to_owned()),
            Some(_) => self.temporary_key(session.path().store(), session.device, token),
        }
    }

    /// The temporary a single-request create stages, named by the create
    /// itself: its destination and bytes. Every attempt of one create, a
    /// retry after a crash or a failed deletion included, stages and deletes
    /// this same name, so the caller's record of the create, which it keeps
    /// until the create settles, records the temporary too (Appendix E.10).
    pub(super) fn create_temporary_key<'a>(
        &self,
        path: impl Into<Destination<'a>>,
        bytes: &[u8],
        device: DeviceId,
    ) -> Result<String, StorageError> {
        self.publication_temporary_key(path.into(), bytes, None, device)
    }

    fn publication_temporary_key(
        &self,
        path: Destination<'_>,
        bytes: &[u8],
        expected: Option<&str>,
        device: DeviceId,
    ) -> Result<String, StorageError> {
        let mut hasher = coven_crypto::ObjectHasher::new();
        match expected {
            None => hasher.update(b"coven/copy-temporary/v1"),
            Some(revision) => {
                hasher.update(b"coven/replace-temporary/v1");
                hasher.update(&(revision.len() as u64).to_be_bytes());
                hasher.update(revision.as_bytes());
            }
        }
        hasher.update(&(path.as_str().len() as u64).to_be_bytes());
        hasher.update(path.as_str().as_bytes());
        hasher.update(bytes);
        let digest = hasher.finish();
        let mut id = [0; 16];
        id.copy_from_slice(&digest.as_bytes()[..16]);
        let token = SecretText::new(uuid::Uuid::from_bytes(id).to_string());
        self.temporary_key(path.store(), device, &token)
    }

    /// Initiate a native multipart upload at `key`, carrying `token` as its
    /// marker; `start` hears each attempt that goes out.
    pub(super) async fn initiate(
        &self,
        publication: &PublicationRequest,
        key: &str,
        token: &SecretText,
        start: &StartSent,
    ) -> Result<SecretText, StorageError> {
        let markers = Markers { upload: Some(token.as_str()), revision: Some(token.as_str()) };
        let create = CreateMultipartUpload { key, markers };
        self.client.start(&create, publication, start).await.map(SecretText::new)
    }

    /// Abort the multipart upload `id` of `key`, counted under `publication`
    /// when one is given. An upload already gone, completed or aborted after
    /// it was named, leaves nothing to abort.
    pub(super) async fn abort_multipart(
        &self,
        key: &str,
        id: &str,
        publication: Option<&PublicationRequest>,
    ) -> Result<(), StorageError> {
        let abort = AbortMultipartUpload { key, upload: id };
        match self.client.send(&abort, publication).await {
            Err(error) if native_code(&error) == Some("NoSuchUpload") => {
                tracing::debug!("S3 upload already absent");
                Ok(())
            }
            result => result,
        }
    }

    /// Abort every unfinished multipart upload of exactly `key`, a name whose
    /// uploads are all the caller's, an initiation whose reply never arrived
    /// included. Probes have no sequence publication; ordinary uploads retain
    /// their gate.
    pub(super) async fn abort_private_uploads(
        &self,
        key: &str,
        publication: Option<&PublicationRequest>,
    ) -> Result<(), StorageError> {
        let mut result = Ok(());
        for (listed, id) in self.unfinished_uploads(key, publication).await? {
            if listed == key {
                result = with_cleanup(result, self.abort_multipart(key, &id, publication).await);
            }
        }
        result
    }

    pub(super) async fn recover_completed_upload(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if self.client.settings().copy_publication.multipart().is_none() {
            return match (self.completed(session).await, &session.state) {
                // A planned session that never published starts over.
                (Err(error), SessionState::S3Planned { .. })
                    if error.failure() == StorageFailure::SessionExpired =>
                {
                    Ok(())
                }
                (result, _) => result,
            };
        }
        // NoSuchUpload leaves exactly one unknown: did assembly create the
        // temporary? If not, only this session's already-published object counts.
        let head = HeadObject { key: &self.session_key(session)?, checksums: false };
        match self.client.send(&head, Some(publication)).await {
            Ok(object) => {
                let (SessionState::S3 { token, .. } | SessionState::S3Planned { token, .. }) =
                    &session.state
                else {
                    return Err(StorageFailure::SessionMismatch.into());
                };
                if object.length != session.total
                    || object.upload_marker.as_deref() != Some(token.as_str())
                {
                    return Err(StorageFailure::Protocol
                        .with_source("S3 upload temporary disagrees with session"));
                }
                self.publish_copy(publication, session).await
            }
            Err(error) if error.failure() == StorageFailure::NotFound => {
                match (self.completed(session).await, &session.state) {
                    // A planned session that never assembled starts over.
                    (Err(error), SessionState::S3Planned { .. })
                        if error.failure() == StorageFailure::SessionExpired =>
                    {
                        Ok(())
                    }
                    (result, _) => result,
                }
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn publish_copy(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        let Some(condition) = self.client.settings().copy_publication.multipart() else {
            return Err(
                StorageFailure::Protocol.with_source("copy publication requires a copy profile")
            );
        };
        let result = self
            .copy(
                Some(publication),
                &self.session_key(session)?,
                Destination::Object(session.path()),
                condition,
                None,
            )
            .await;
        let result = match result {
            // A concurrent mutation, under any service's code (Appendix E.10).
            Err(error) if error.failure() == StorageFailure::Conflict => {
                return self
                    .require_restart(
                        publication,
                        session,
                        StorageFailure::SessionExpired.with_source(error),
                    )
                    .await;
            }
            result => result,
        };
        let result = match result {
            Ok(_) => Ok(()),
            Err(error) if error.failure() == StorageFailure::AlreadyExists => {
                match self.confirm_published(session).await {
                    Ok(()) => Ok(()),
                    Err(confirmation)
                        if confirmation.failure() == StorageFailure::AlreadyExists =>
                    {
                        Err(error)
                    }
                    Err(confirmation) => Err(confirmation),
                }
            }
            // A lost reply or retryable failure leaves the temporary available
            // to the recorded session. A definitive refusal releases it.
            Err(error) if error.retryable() => return Err(error),
            Err(error) => Err(error),
        };
        with_cleanup(result, self.delete_temporary(session).await)?;
        session.confirmed = session.total;
        session.state = SessionState::Complete;
        Ok(())
    }

    /// One server-side copy of `temporary` to `path`, carrying the profile's
    /// destination condition.
    pub(super) async fn copy(
        &self,
        publication: Option<&PublicationRequest>,
        temporary: &str,
        path: Destination<'_>,
        condition: S3CopyCondition,
        expected: Option<&str>,
    ) -> Result<(), StorageError> {
        let copy = CopyObject {
            bucket: &self.bucket,
            source: temporary,
            key: path.as_str(),
            condition: match expected {
                None => condition.header(),
                Some(revision) => (condition.match_header(), revision),
            },
        };
        self.client.send(&copy, publication).await
    }

    /// A single-request create on a profile publishing every object by copy
    /// (Appendix E.10): stage the bytes at the create's temporary carrying this
    /// attempt's fresh marker, then copy it with the destination condition.
    /// A refused copy, or one whose reply was lost, settles as stored when
    /// the destination carries its marker (this attempt's staged bytes, which
    /// another attempt's copy may have carried); otherwise the copy's own
    /// answer stands. A copy whose temporary another attempt
    /// of the same create already deleted is settled by the destination too:
    /// another object is an occupied path, an empty one a retryable conflict.
    /// The temporary is deleted whatever the outcome, and a failed deletion
    /// is reported with it; the caller's retry of the same create stages and
    /// deletes the same temporary, and finds its own bytes at the destination
    /// as an occupied path.
    pub(super) async fn create_by_copy(
        &self,
        publication: Option<&PublicationRequest>,
        path: Destination<'_>,
        bytes: &[u8],
        condition: S3CopyCondition,
        sent: &ByteProgress,
        device: DeviceId,
    ) -> Result<(), StorageError> {
        self.publish_by_copy(publication, path, bytes, condition, None, sent, device).await
    }

    pub(super) async fn publish_by_copy(
        &self,
        publication: Option<&PublicationRequest>,
        path: Destination<'_>,
        bytes: &[u8],
        condition: S3CopyCondition,
        expected: Option<&str>,
        sent: &ByteProgress,
        device: DeviceId,
    ) -> Result<(), StorageError> {
        let token = SecretText::new(self.ids.new_id().to_string());
        let temporary = match expected {
            None => self.create_temporary_key(path, bytes, device)?,
            Some(_) => self.publication_temporary_key(path, bytes, expected, device)?,
        };
        let published = async {
            // The temporary carries the object's bytes; the copy sends none.
            let put = PutObject {
                key: &temporary,
                bytes,
                markers: Markers {
                    upload: Some(token.as_str()),
                    revision: path.is_replaceable().then(|| token.as_str()),
                },
                condition: None,
                sent,
            };
            self.client.send(&put, publication).await?;
            match self.copy(publication, &temporary, path, condition, expected).await {
                Ok(_) => Ok(()),
                // Floor recovery authenticates the current floor after an
                // uncertain result. A shared temporary's marker cannot turn a
                // different attempt's refused revision into success.
                Err(error) if expected.is_some() => {
                    Err(if error.failure() == StorageFailure::NotFound {
                        StorageFailure::Conflict.with_source(error)
                    } else {
                        error
                    })
                }
                Err(error)
                    if matches!(
                        error.failure(),
                        StorageFailure::AlreadyExists | StorageFailure::Conflict
                    ) || error.retryable() =>
                {
                    match self.confirm_marker(path, bytes.len() as u64, &token).await {
                        Ok(()) => Ok(()),
                        // The destination answered: another object holds it,
                        // or none does. The copy's own answer stands.
                        Err(found)
                            if matches!(
                                found.failure(),
                                StorageFailure::AlreadyExists | StorageFailure::SessionExpired
                            ) =>
                        {
                            Err(error)
                        }
                        // The check itself failed: nothing is known of the
                        // destination, so the copy's answer is not the verdict.
                        Err(failed) => Err(failed),
                    }
                }
                // No source: another attempt of this create, staging under
                // the same name, deleted it between this attempt's staging
                // and copy. The destination settles this one; an empty one
                // is retryable, the create still recorded by its caller.
                Err(error) if error.failure() == StorageFailure::NotFound => {
                    match self.confirm_marker(path, bytes.len() as u64, &token).await {
                        Ok(()) => Ok(()),
                        Err(empty) if empty.failure() == StorageFailure::SessionExpired => {
                            Err(StorageFailure::Conflict.with_source(error))
                        }
                        Err(confirmation) => Err(confirmation),
                    }
                }
                Err(error) => Err(error),
            }
        }
        .await;
        with_cleanup(published, self.delete_key(&temporary).await)
    }

    pub(super) async fn delete_temporary(
        &self,
        session: &UploadSession,
    ) -> Result<(), StorageError> {
        self.delete_key(&self.session_key(session)?).await
    }
}
