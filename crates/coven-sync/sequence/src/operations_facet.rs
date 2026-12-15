//! The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies.

use super::{Sequence, SequenceHistory};

/// The operation journal of one installation and the steps of each kind of operation: changes, admissions with their copies, key preparation, snapshot capture and upload, and owed copies. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Operations {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
}

impl Operations {
    /// The facet over the owner's parts it keeps.
    pub(crate) fn new(history: SequenceHistory, sequence: Sequence) -> Self {
        Self { history, sequence }
    }
}
