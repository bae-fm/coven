//! A store's slot 1 as the operation that sends it (§10.3).

use crate::sequence_operations::{OperationProgress, OperationStep, Request, SequenceOperation};
use coven_database::{NewOperation, StoreDatabase};
use coven_format::admin::StoreChange;
use coven_sync_base::SyncError;
use coven_sync_history::Creation;

/// The operation row that sends the slot 1 `change` carries.
pub(crate) fn creation_operation(change: &StoreChange) -> Result<NewOperation, SyncError> {
    SequenceOperation {
        request: Request::Change(change.clone()),
        progress: OperationProgress::Running(OperationStep::Claiming),
    }
    .journaled("creation")
}

/// Seal slot 1, journal its exact bytes as this device's attempt at it with
/// the operation that sends it, and apply it, all in `database`
/// ([`coven_sync_history::decide_creation`]).
pub async fn decide_creation(
    database: &StoreDatabase,
    creation: Creation<'_>,
) -> Result<(), SyncError> {
    coven_sync_history::decide_creation(database, creation, creation_operation).await
}
