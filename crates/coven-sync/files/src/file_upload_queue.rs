//! The upload queue as the app observes it (E7): the committed queue, with
//! the uploads this process is sending now, and what each upload is doing.

pub use coven_database::UploadProgress;
use coven_database::{DbError, QueueFacts};
use coven_foundation::id_source::FileId;
use coven_sync_base::upload_phase::upload_record;
use coven_sync_base::PendingRecord;
use coven_sync_base::UploadPhase;
use std::time::SystemTime;

/// Observable upload queue state (E7): one committed snapshot of the queue,
/// with the uploads this process is sending as it is read.
#[derive(Clone, Debug, PartialEq)]
pub struct UploadQueue {
    /// Whether transfer work is paused; persisted across reopening.
    pub paused: bool,
    /// Waiting files, oldest first. Files sharing one upload share its
    /// place, progress and phase.
    pub files: Vec<QueuedUpload>,
}
/// One queued upload: what it is doing, and its committed progress.
#[derive(Clone, Debug, PartialEq)]
pub struct QueuedUpload {
    /// The file its upload switches to the cloud.
    pub file: FileId,
    /// What the upload is doing (§17.9). App SQL reads the same phase from
    /// `coven_upload_phases` (E4).
    pub phase: UploadPhase,
    /// Progress the provider confirmed and this device persisted in the
    /// file's resumable session; `None` while it has no session, as a file
    /// sent in one request never does.
    pub progress: Option<UploadProgress>,
    /// Enqueue time.
    pub queued_at: SystemTime,
}

impl UploadQueue {
    /// The queue as one committed snapshot read it: each upload's phase from
    /// the facts the sync state reads, what holds trailing uploads, the
    /// upload's retry wait and what coven records about it. A move's record
    /// names an original, and shows as the record of the upload that uploads
    /// that original, as the upload's own record does for its bytes.
    pub fn from_facts(facts: QueueFacts<PendingRecord>) -> Result<Self, DbError> {
        let QueueFacts { sync, holds, queue, recorded } = facts;
        let (state, _) = coven_sync_base::sync_status::Facts::read(sync)?;
        let mut files = Vec::new();
        for upload in queue.uploads {
            let recorded = recorded.iter().find(|recorded| recorded.upload == upload.id);
            let record = recorded
                .and_then(|recorded| {
                    upload_record(
                        recorded.own.as_ref(),
                        recorded.moving.as_ref(),
                        recorded.original.as_deref(),
                        |record| record,
                    )
                })
                .cloned();
            let sending = upload.files.iter().any(|file| queue.sending.contains(file));
            let phase = state.upload_phase(
                &holds,
                &coven_sync_base::sync_status::Upload {
                    progress: if sending {
                        coven_sync_base::sync_status::Progress::Moving
                    } else if upload.stored {
                        coven_sync_base::sync_status::Progress::Stored
                    } else {
                        coven_sync_base::sync_status::Progress::Queued
                    },
                    bound: upload.holds.is_some(),
                    retry_at: upload.retry.map(|retry| retry.not_before),
                    record,
                },
            );
            files.extend(upload.files.iter().map(|file| QueuedUpload {
                phase: phase.clone(),
                file: *file,
                progress: upload.progress,
                queued_at: upload.queued_at,
            }));
        }
        Ok(Self { paused: queue.paused, files })
    }
}
