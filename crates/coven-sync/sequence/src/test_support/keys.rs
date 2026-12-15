//! The keys part's test support.

use crate::sequence_sync::Keys;
use crate::sequence_sync::PassReach;
use coven_sync_base::{SequenceStatus, SyncError};

impl Keys {
    /// `SequenceSync::pass` through this part and the parts below it.
    pub async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        PassReach::Keys(self).pass().await
    }
}
