//! Invites, requests, approvals and shares, invite expiry and resets, pairings, the joining device's side and the gone devices' requests for one installation.

use super::{Keys, Operations, Sequence, SequenceHistory};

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
    pub(crate) fn new(
        history: SequenceHistory,
        sequence: Sequence,
        operations: Operations,
        keys: Keys,
    ) -> Self {
        Self { history, sequence, operations, keys }
    }
}
