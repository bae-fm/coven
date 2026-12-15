//! Snapshot requests and schema raises, the floor's capture and upload, and the retention of slots, snapshots and files for one installation.

use super::{Operations, Sequence, SequenceHistory};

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
    pub(crate) fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
    ) -> Self {
        Self { history, sequence, operations }
    }
}
