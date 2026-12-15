//! Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence.

use coven_sync_history::SequenceHistory;

/// Reading forward, claims and the queue's sends, unlocking and the key bootstrap, and the retained reload of one installation's sequence. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Sequence {
    /// The handles and the session of this installation.
    pub history: SequenceHistory,
}

impl Sequence {
    /// The facet over the owner's parts it keeps.
    pub fn new(history: SequenceHistory) -> Self {
        Self { history }
    }
}
