//! Snapshot requests and schema raises, the floor's capture and upload, and the retention of slots, snapshots and files for one installation.

use coven_sync_base::SyncError;
use coven_sync_history::{Session, SequenceHistory};
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;

/// Snapshot requests and schema raises, the floor's capture and upload, and the retention of slots, snapshots and files for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Retention {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
    pub(crate) operations: Operations,
}

impl Retention {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory, sequence: Sequence, operations: Operations) -> Self {
        Self { history, sequence, operations }
    }

    /// The pass's steps through the retention part and the parts below it:
    /// the operations part's, then `retain`. The full pass runs `retain`
    /// after the invites part's steps as well, which this part does not
    /// sit above; see `SequenceSync::pass`.
    pub async fn pass_steps(&self, session: &mut Session) -> Result<(), SyncError> {
        if let Some((mut ring, member)) = self.operations.pass_steps(session).await? {
            self.retain(session, &mut ring, &member).await?;
        }
        Ok(())
    }
}
