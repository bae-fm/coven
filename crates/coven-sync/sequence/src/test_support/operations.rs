//! The operations part's test support.

use super::Parts;
use crate::sequence_sync::Operations;
use coven_sync_base::{SequenceStatus, SyncError};

impl Operations {
    /// The steps of `SequenceSync::pass` that this part and the parts below
    /// it run, in the pass's order.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        Parts {
            history: &self.history,
            sequence: Some(&self.sequence),
            operations: Some(self),
            keys: None,
            invites: None,
            retention: None,
        }
        .pass()
        .await
    }
}
