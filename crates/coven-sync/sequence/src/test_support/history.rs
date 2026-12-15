//! The history's test support.

#[cfg(test)]
use super::Parts;
#[cfg(test)]
use crate::sequence_sync::SequenceHistory;
#[cfg(test)]
use coven_database::OperationId;
#[cfg(test)]
use coven_sync_base::{SequenceStatus, SyncError};

#[cfg(test)]
impl SequenceHistory {
    /// The steps of `SequenceSync::pass` that this part and the parts below
    /// it run, in the pass's order.
    pub(crate) async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        Parts {
            history: self,
            sequence: None,
            operations: None,
            keys: None,
            invites: None,
            retention: None,
        }
        .pass()
        .await
    }

    /// Retry an operation and run a pass, as the app's retry does through a
    /// write.
    pub(crate) async fn retry_pending_operation(
        &self,
        id: OperationId,
    ) -> Result<coven_sync_base::SequenceStatus, SyncError> {
        self.retry_operation(id).await?;
        self.pass().await
    }
}
