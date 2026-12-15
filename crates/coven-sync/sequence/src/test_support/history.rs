//! The history's test support.

#[cfg(test)]
use crate::sequence_sync::PassReach;
#[cfg(test)]
use crate::sequence_sync::SequenceHistory;
#[cfg(test)]
use coven_database::OperationId;
#[cfg(test)]
use coven_sync_base::{SequenceStatus, SyncError};

#[cfg(test)]
impl SequenceHistory {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub(crate) async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::History(self).pass().await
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
