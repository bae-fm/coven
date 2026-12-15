//! Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation.

use coven_sync_history::SequenceHistory;
use coven_sync_keys::Keys;
use coven_sync_operations::Operations;
use coven_sync_sequence::Sequence;

/// Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation. A facet of `SequenceSync`: it keeps the parts of its owner that it
/// calls and no state of its own.
#[derive(Clone)]
pub struct Invites {
    pub(crate) history: SequenceHistory,
    pub(crate) sequence: Sequence,
    pub(crate) operations: Operations,
    pub(crate) keys: Keys,
}

impl Invites {
    /// The facet over the owner's parts it keeps.
    pub fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        keys: Keys,
    ) -> Self {
        Self { history, sequence, operations, keys }
    }
}
