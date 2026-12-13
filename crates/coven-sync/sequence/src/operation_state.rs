//! What an operation's journal row holds between its steps.

use coven_database::{OperationRecord, OperationUpdate};
use coven_sync_base::SyncError;

/// The state an operation records after each step it completes. Every
/// operation advances the same way: one step past the row it read, guarded by
/// that row's step against a stale caller, carrying the state it reached.
pub(crate) trait OperationState: serde::Serialize {
    /// The transition from `record` to the next step, recording `self`.
    fn update(&self, record: &OperationRecord) -> Result<OperationUpdate, SyncError> {
        Ok(record.next_step(serde_json::to_vec(self)?)?)
    }
}

#[cfg(test)]
#[path = "operation_state_tests.rs"]
mod tests;
