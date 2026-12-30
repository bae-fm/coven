//! What the journal keeps of an operation: its request, the step it reached
//! and its progress.

use crate::operations_facet::{
    key_preparation::KeyPreparation,
    snapshot_announcing::AfterGivingUp,
    snapshot_capture::{Capture, SnapshotArtifact, SnapshotRequest},
};
use crate::sequence_copies::{change, route, ApprovedAdmission};
use coven_database::{operation_kind, Journal, NewOperation, OperationId};
use coven_format::{admin::StoreChange, sealed_key::KeyCopyPrefix, sequence::Purpose};
use coven_merge::Slot;
use coven_sync_base::{OperationRejection, SyncError};
use coven_sync_history::OperationState;
use serde::{Deserialize, Serialize};

/// What an operation asks the engine to do.
#[derive(Clone, Serialize, Deserialize)]
pub enum Request {
    /// An administrative change.
    Change(#[serde(with = "change")] StoreChange),
    /// An approved join request's admission, with the member's own copy.
    Admission(ApprovedAdmission),
    /// A snapshot of an audience.
    Snapshot(SnapshotRequest),
    /// The preparation of a key.
    Key(KeyPreparation),
    /// One key copy this device's member owes a current member (§12.1).
    Copy(#[serde(with = "route")] KeyCopyPrefix),
}

impl Request {
    /// Whether this journaled request is the work `asked` asks for, so a
    /// call asking for it again runs this one (§11.4). An installation
    /// registers once, so every registration is the same work, whatever
    /// name it carries.
    pub fn carries(&self, asked: &Request) -> bool {
        match (self, asked) {
            (
                Self::Change(StoreChange::AddDevice { .. }),
                Self::Change(StoreChange::AddDevice { .. }),
            ) => true,
            (Self::Change(journaled), Self::Change(asked)) => journaled == asked,
            (Self::Snapshot(journaled), Self::Snapshot(asked)) => {
                journaled.audience == asked.audience && journaled.purpose == asked.purpose
            }
            _ => false,
        }
    }

    pub(crate) fn kind(&self) -> coven_sync_base::OperationKind {
        match self {
            Self::Key(target) => target.kind(),
            Self::Copy(_) => coven_sync_base::OperationKind::SendKeyCopy,
            Self::Change(change) => coven_sync_base::OperationKind::of(change),
            Self::Admission(admission) => coven_sync_base::OperationKind::of(&admission.change),
            Self::Snapshot(request) => match request.purpose {
                Purpose::Ordinary => coven_sync_base::OperationKind::WriteSnapshot,
                Purpose::Raise(_) => coven_sync_base::OperationKind::SchemaChange,
                Purpose::Reset => coven_sync_base::OperationKind::Reset,
            },
        }
    }
}

/// The step an operation has reached.
#[derive(Serialize, Deserialize)]
pub enum OperationStep {
    /// Before the first step: copies and keys are prepared.
    Preparing,
    /// Sending the key copy to a member.
    Copy(#[serde(with = "route")] KeyCopyPrefix),
    /// Claiming the slot.
    Claiming,
    /// Capturing a snapshot.
    Capturing(Capture),
    /// Uploading the snapshot body.
    Uploading(SnapshotArtifact),
    /// Announcing the uploaded snapshot.
    Announcing(SnapshotArtifact),
    /// Activating the announced snapshot.
    Activating {
        /// The captured snapshot.
        artifact: SnapshotArtifact,
        /// The announcement slot.
        #[serde(with = "coven_database::slot_json")]
        announcement: Slot,
    },
    /// Deleting an uploaded snapshot file that the operation doesn't announce.
    /// It is journaled before the deletion, so an operation that starts again
    /// after a restart deletes the file, whatever other devices announced in
    /// between (§11.3).
    GivingUp {
        /// The captured snapshot.
        artifact: SnapshotArtifact,
        /// What follows the deletion.
        then: AfterGivingUp,
    },
    /// The operation's slot applied.
    Applied(#[serde(with = "coven_database::slot_json")] Slot),
    /// The snapshot's announcement applied.
    SnapshotApplied {
        /// The captured snapshot.
        artifact: SnapshotArtifact,
        /// The slot that applied.
        #[serde(with = "coven_database::slot_json")]
        slot: Slot,
    },
    /// The operation needs nothing more.
    Satisfied,
}
/// How far an operation has got.
#[derive(Serialize, Deserialize)]
pub enum OperationProgress {
    /// Running at a step.
    Running(OperationStep),
    /// Undoing the step that was refused.
    Undo {
        /// The step that was refused.
        step: OperationStep,
        /// Why it was refused.
        reason: OperationRejection,
    },
}
/// An operation the engine runs: its request and its progress.
#[derive(Serialize, Deserialize)]
pub struct SequenceOperation {
    /// What the operation does.
    pub request: Request,
    /// How far it has got.
    pub progress: OperationProgress,
}
impl OperationState for SequenceOperation {}

impl SequenceOperation {
    /// The journal row that starts this operation, before its first step.
    pub fn journaled(&self, started_by: &str) -> Result<NewOperation, SyncError> {
        Ok(NewOperation {
            kind: operation_kind::SEQUENCE.into(),
            data: serde_json::to_vec(self)?,
            started_by: started_by.into(),
            pauses_writes: false,
        })
    }

    /// Journal the operation as one the app's write asked for.
    pub fn start(self, journal: &Journal<'_>, started_by: &str) -> Result<OperationId, SyncError> {
        let kind = self.request.kind().listed();
        Ok(journal.start_app_operation(&self.journaled(started_by)?, &kind)?)
    }

    /// An administrative change, before its first step.
    pub(crate) fn change(change: StoreChange) -> Self {
        Self {
            request: Request::Change(change),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }

    /// An admission, before its first step.
    pub fn admission(admission: ApprovedAdmission) -> Self {
        Self {
            request: Request::Admission(admission),
            progress: OperationProgress::Running(OperationStep::Preparing),
        }
    }
}

/// The journal row of `change` as the app's write journals it, and the kind
/// `coven_operations` lists it under, for a test that journals it outside a
/// store (api.md E4).
#[cfg(any(test, feature = "test-utils"))]
pub fn change_operation(change: StoreChange) -> Result<(NewOperation, String), SyncError> {
    let operation = SequenceOperation::change(change);
    Ok((operation.journaled("record_change")?, operation.request.kind().listed()))
}
