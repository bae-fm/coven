//! The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies.

use coven_sync_history::SequenceHistory;
use coven_sync_sequence::Sequence;

/// The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Operations {
    /// The handles and the session of this installation.
    pub history: SequenceHistory,
    /// Reading forward and claims.
    pub sequence: Sequence,
}

impl Operations {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory, sequence: Sequence) -> Self {
        Self { history, sequence }
    }
}
