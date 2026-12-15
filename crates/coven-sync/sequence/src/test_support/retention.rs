//! The retention part's test support.

use crate::sequence_sync::PassReach;
use crate::sequence_sync::Retention;
use coven_sync_base::{SequenceStatus, SyncError};

impl Retention {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Retention(self).pass().await
    }
}
