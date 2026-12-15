//! Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation.

use coven_sync_history::SequenceHistory;
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;

/// Circle key rotation, member key replacement, provider access and access keys, a cut-off device's accounts, new storage credentials and the credentials' installation for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Keys {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
    pub(crate) operations: Operations,
}

impl Keys {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory, sequence: Sequence, operations: Operations) -> Self {
        Self { history, sequence, operations }
    }
}
