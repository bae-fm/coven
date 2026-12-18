//! A store's slot 1 as the operation that sends it (§10.3).

use crate::operations_facet::sequence_operations::{
    OperationProgress, OperationStep, Request, SequenceOperation,
};
use coven_database::NewOperation;
use coven_format::admin::StoreChange;
use coven_sync_base::SyncError;

/// The operation row that sends the slot 1 `change` carries: what
/// `coven_sync_history::decide_creation` journals when a store is created.
pub fn creation_operation(change: &StoreChange) -> Result<NewOperation, SyncError> {
    SequenceOperation {
        request: Request::Change(change.clone()),
        progress: OperationProgress::Running(OperationStep::Claiming),
    }
    .journaled("creation")
}
