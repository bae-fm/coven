//! The operations part's test support.

use crate::sequence_sync::Operations;
use crate::sequence_sync::PassReach;
use coven_sync_base::{SequenceStatus, SyncError};

impl Operations {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Operations(self).pass().await
    }
}
