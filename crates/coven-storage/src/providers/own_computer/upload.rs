//! Upload sessions of a store that this computer keeps (Appendix E.13): one
//! file in the device's reserved folder collects a session's parts, behind
//! room for the object's record, and publication renames that file.

use super::OwnComputerStorage;
use crate::session::SessionState;
use crate::transfer::with_cleanup;
use crate::*;
use coven_foundation::files::{KeptFiles, Publication};
use coven_foundation::id_source::{DeviceId, StoreId};
use coven_kept_objects::{KeptObject, ObjectRecord, RECORD_LEN};
use uuid::Uuid;

/// The id of the session's file, which the published object keeps.
fn session_id(session: &UploadSession) -> Result<Uuid, StorageError> {
    match session.state {
        SessionState::OwnComputer { id } => Ok(id),
        _ => Err(StorageFailure::SessionMismatch.into()),
    }
}

/// The name of the file that collects the session's parts.
pub(super) fn session_file(session: &UploadSession) -> Result<String, StorageError> {
    Ok(named_session(session.path.store(), session.device, session_id(session)?))
}

/// The name of the file of the session `id` that `device` began.
pub(super) fn named_session(store: StoreId, device: DeviceId, id: Uuid) -> String {
    format!("{}/{id}", coven_format::path::device_uploads(store, device))
}

/// What the folder says of a session whose file is not there.
enum Settled {
    /// The session's own object is at its destination.
    Published,
    /// Nothing is at the destination, and the session has no part.
    Unstarted,
}

/// Settle a session whose file is not there. A publication that a failure
/// cut after its rename left the object, with the session's id.
fn settle(files: &KeptFiles<'_>, session: &UploadSession) -> Result<Settled, StorageError> {
    match KeptObject::open(files, &session.path)? {
        Some(object) => {
            if object.record().object == session_id(session)? {
                Ok(Settled::Published)
            } else {
                Err(StorageFailure::AlreadyExists.into())
            }
        }
        None if session.confirmed == 0 => Ok(Settled::Unstarted),
        None => Err(StorageFailure::SessionExpired.into()),
    }
}

impl OwnComputerStorage {
    /// Check that the session's file has each byte its recording confirms. A
    /// part is confirmed once its bytes are flushed, so the recording alone
    /// says where to go on: bytes past it are written again.
    pub(super) async fn resume(&self, session: &mut UploadSession) -> Result<(), StorageError> {
        let (name, recorded) = (session_file(session)?, session.clone());
        let settled = self
            .run("resume an upload session", move |storage| {
                storage.with_files(|files| {
                    let Some(file) = files.reopen(&name)? else {
                        return settle(files, &recorded);
                    };
                    let length = file.size()?;
                    if recorded.confirmed > 0 && length < RECORD_LEN + recorded.confirmed {
                        // Flushed bytes are gone. The session that replaces
                        // this one makes a file of its own, so this one is
                        // aborted here.
                        drop(file);
                        files.remove(&name)?;
                        return Err(StorageFailure::SessionExpired.into());
                    }
                    Ok(Settled::Unstarted)
                })
            })
            .await?;
        match settled {
            Settled::Published => session.published_on_computer(),
            Settled::Unstarted => {}
        }
        Ok(())
    }

    /// Write the part after the confirmed bytes, and flush it.
    pub(super) async fn write_part(
        &self,
        publication: &PublicationRequest,
        session: &UploadSession,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        let (name, confirmed) = (session_file(session)?, session.confirmed);
        let (publication, bytes) = (publication.clone(), bytes.to_vec());
        self.run("write a part of an upload", move |storage| {
            publication.check()?;
            let file = storage.with_files(|files| match files.reopen(&name)? {
                Some(file) => Ok(file),
                None if confirmed == 0 => Ok(files.create(&name)?),
                None => Err(StorageError::from(StorageFailure::SessionExpired)),
            })?;
            let end = RECORD_LEN + confirmed;
            let written =
                storage.write_at(&file, end, &bytes).and_then(|()| storage.flush_file(&file));
            match written {
                Ok(()) => Ok(()),
                // On a full disk the part's bytes would leave no room for the
                // store's own records of the failure.
                Err(error) => with_cleanup(
                    Err(error.into()),
                    storage.cut(&file, end).map_err(StorageError::from),
                ),
            }
        })
        .await
    }

    /// Write the object's record in front of the parts, then give the
    /// session's file the object's name.
    pub(super) async fn finish(
        &self,
        publication: &PublicationRequest,
        session: &mut UploadSession,
    ) -> Result<(), StorageError> {
        if session.confirmed != session.total {
            return Err(StorageFailure::InvalidPart.into());
        }
        let (name, recorded) = (session_file(session)?, session.clone());
        let (object, revision) = (session_id(session)?, self.ids.new_id());
        let (publication, clock) = (publication.clone(), self.clock.clone());
        self.run("publish an uploaded object", move |storage| {
            let file = storage.with_files(|files| match files.reopen(&name)? {
                Some(file) => Ok(Some(file)),
                None => match settle(files, &recorded)? {
                    Settled::Published => Ok(None),
                    Settled::Unstarted => Err(StorageError::from(StorageFailure::SessionExpired)),
                },
            })?;
            let Some(file) = file else {
                return Ok(());
            };
            if file.size()? != RECORD_LEN + recorded.total {
                return Err(StorageFailure::SessionExpired.into());
            }
            ObjectRecord::write(storage, &file, &clock, object, revision)?;
            let published = storage.with_files(|files| {
                publication.check()?;
                Ok::<_, StorageError>(files.publish_new(file, recorded.path.as_str())?)
            })?;
            match published {
                Publication::Published => Ok(()),
                Publication::Occupied => Err(StorageFailure::AlreadyExists.into()),
            }
        })
        .await?;
        session.published_on_computer();
        Ok(())
    }
}
