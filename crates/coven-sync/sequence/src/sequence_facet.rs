//! Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence.

use super::SequenceHistory;

/// Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Sequence {
    pub(crate) history: SequenceHistory,
}

impl Sequence {
    /// The facet over the owner's parts it keeps.
    pub(crate) fn new(history: SequenceHistory) -> Self {
        Self { history }
    }
}
