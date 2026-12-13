//! This device's own removal as a history holds it.

use crate::{chunk_reader::PartPlaintext, history::History};
use coven_database::{IncomingSlot, SlotContent};
use coven_merge::Slot;

/// This device's own removal, or its member's, that a reload to a target
/// past it finds in history. The reload stops there, and the device keeps
/// its copy, with the state reading the removal's slot leaves it (§14.1).
pub struct OwnRemoval {
    /// Which was removed: the member or the device.
    pub removal: coven_database::Removal,
    /// What the device keeps at the removal: history's state, with every
    /// circle as it was before the slot when the removal is its member's
    /// (`History::take_admin`).
    pub state: coven_database::StoreState,
}

impl OwnRemoval {
    /// The removal of `device`, or of its member, that the slot `incoming`
    /// is, once `history` has consumed it, when history removed neither at
    /// an earlier slot.
    pub fn of(
        history: &History,
        device: coven_foundation::id_source::DeviceId,
        incoming: &IncomingSlot<coven_database::DownloadedWriteStream<PartPlaintext>>,
    ) -> Option<Self> {
        let SlotContent::Admin { effect: Some(effect), .. } = &incoming.content else {
            return None;
        };
        Self::at(history, device, incoming.slot, effect)
    }

    /// The removal of `device`, or of its member, that the admin `effect` at
    /// `slot` is, once `history` has taken it, when history removed neither
    /// at an earlier slot. A replacement of the member's keys before it
    /// doesn't count: the reload stops at the removal.
    pub fn at(
        history: &History,
        device: coven_foundation::id_source::DeviceId,
        slot: Slot,
        effect: &coven_database::AdminEffect,
    ) -> Option<Self> {
        let (removed, removal) = history.removal(device)?;
        (removed == slot).then(|| Self { removal, state: effect.state.clone() })
    }
}

#[cfg(test)]
#[path = "own_removal_tests.rs"]
mod tests;
