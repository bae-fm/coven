//! The records and computations a test gives sync's facts: what sync keeps
//! of uploads and moves, and the states and phases it shows.

use coven_database_base::{BuildId, DownloadId, PendingValue};
use coven_foundation::id_source::{DeviceId, FileId, ObjectId};
use serde::{Deserialize, Serialize};

/// A pending record about an upload's stored bytes, a move or a download.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Record {
    Upload(DeviceId, ObjectId),
    Move(coven_database_base::MoveId),
    Download(DownloadId),
}

impl PendingValue for Record {
    fn writes_refused(
        _: coven_database_base::Slot,
        _: coven_database_base::Slot,
        _: coven_database_base::WriteCutoff,
    ) -> Self {
        unreachable!("no slot in this test")
    }
    fn reload(_: coven_merge::Audience) -> Self {
        unreachable!("no audience in this test")
    }
    fn provider_access(_: coven_database_base::OperationId, _: String, _: bool) -> Self {
        unreachable!("no operation in this test")
    }
    type Subject = Record;
    fn subject(&self) -> &Self::Subject {
        self
    }
    fn operation(&self) -> Option<coven_database_base::OperationId> {
        None
    }
    fn object(&self) -> Option<(DeviceId, ObjectId)> {
        match self {
            Self::Upload(device, object) => Some((*device, *object)),
            Self::Move(_) | Self::Download(_) => None,
        }
    }
    fn download_of(&self) -> Option<DownloadId> {
        match self {
            Self::Download(id) => Some(*id),
            Self::Upload(..) | Self::Move(_) => None,
        }
    }
    fn move_of(&self) -> Option<coven_database_base::MoveId> {
        match self {
            Self::Move(id) => Some(*id),
            Self::Upload(..) | Self::Download(_) => None,
        }
    }
    fn pin_of(&self) -> Option<FileId> {
        None
    }
    fn slot(&self) -> Option<coven_database_base::Slot> {
        None
    }
    fn ends_when_covered(&self) -> bool {
        false
    }
    fn can_retry(&self, _: BuildId, _: BuildId, _: u32) -> bool {
        false
    }
    fn cause(&self) -> Option<&str> {
        None
    }
    fn with_cause(self, _: Option<String>) -> Self {
        self
    }
}

/// Computations that decode the facts the views pass and show every state
/// as synced and every transfer as queued: sync's own computations are in
/// coven-sync, which this crate can't reach.
pub fn sync_functions() -> crate::SyncFunctions {
    crate::SyncFunctions::new::<Record>(
        |_facts| {
            Ok(crate::SyncStateRow {
                state: "synced",
                pending: None,
                detail: serde_json::json!({}),
            })
        },
        |_facts| Ok(crate::UploadPhaseRow::Waiting("queued")),
        |_facts| Ok(crate::DownloadPhaseRow::Waiting("queued")),
    )
}
