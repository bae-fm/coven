//! What a circle's own entries do once `checked_change` has admitted them, and
//! what a member's removal from the store, or a recovery of their keys, does
//! to the circles it was in (§13.3, §15.5, §15.8, §15.9). A circle left empty
//! is deleted at that slot, whether its last member left it, was removed from
//! the store or was recovered with new keys. The removed member's own devices
//! keep their circles instead (§14.1).

use crate::{EntryTarget, OperationRejection};
use coven_database::{StoreCircle, StoreState};
use coven_format::admin::StoreChange;
use coven_foundation::id_source::{CircleId, MemberId};
use coven_merge::{Audience, Slot};
use std::collections::BTreeMap;

/// Make `circle` with `author` its first member. An id the state already
/// holds, deleted or not, is gone: a deleted circle is never made again.
///
/// Its base is the later of `recorded`, the breaking version its creation
/// recorded, and the store's version here (§15.5; Lean
/// `CircleLifecycle.made_at_store_version`). A circle made below the store
/// would have to be rebuilt from the store's history at its version, which
/// retention may have deleted while no circle was at that version.
pub(crate) fn create(
    next: &mut StoreState,
    circle: CircleId,
    name: &str,
    author: MemberId,
    recorded: u32,
) -> Result<(), OperationRejection> {
    if next.circles.contains_key(&circle) {
        return Err(OperationRejection::TargetGone(EntryTarget::Circle(circle)));
    }
    let base = recorded.max(next.reached(&Audience::Store));
    next.circles.insert(circle, StoreCircle { name: name.into(), members: [author].into(), base });
    Ok(())
}

/// Whether live `circle` is the one an earlier application of the same
/// admission made for `member`: it holds the member, under that name.
pub fn made_for(state: &StoreState, circle: CircleId, member: &MemberId, name: &str) -> bool {
    !state.circle_deletions.contains_key(&circle)
        && state
            .circles
            .get(&circle)
            .is_some_and(|record| record.members.contains(member) && record.name == name)
}

/// Rename live `circle`; false when it already has that name.
pub(crate) fn rename(next: &mut StoreState, circle: CircleId, name: &str) -> bool {
    let record = next.circles.get_mut(&circle).expect("a live circle");
    if record.name == name {
        return false;
    }
    record.name = name.into();
    true
}

/// Delete live `circle` at `slot`; it keeps its name and loses its members.
pub(crate) fn delete(next: &mut StoreState, circle: CircleId, slot: Slot) {
    next.circles.get_mut(&circle).expect("a live circle").members.clear();
    next.circle_deletions.insert(circle, slot);
}

/// Add `member`, who must still be in the store, to live `circle`; false when
/// it is already there.
pub(crate) fn add(
    next: &mut StoreState,
    circle: CircleId,
    member: MemberId,
) -> Result<bool, OperationRejection> {
    if next.active_member(&member).is_none() {
        return Err(OperationRejection::TargetGone(EntryTarget::Member(member)));
    }
    Ok(next.circles.get_mut(&circle).expect("a live circle").members.insert(member))
}

/// Take `member` out of live `circle` at `slot`, as `author`'s entry; false
/// when it isn't there. The entry introduces the circle's replacement key,
/// which its author makes, so an author removing themselves while others stay
/// would know the key meant to shut them out: that is refused (§15.8).
pub(crate) fn remove(
    next: &mut StoreState,
    circle: CircleId,
    member: &MemberId,
    author: &MemberId,
    slot: Slot,
) -> Result<bool, OperationRejection> {
    let members = &next.circles[&circle].members;
    if !members.contains(member) {
        return Ok(false);
    }
    if member == author && members.len() > 1 {
        return Err(OperationRejection::NotAllowed);
    }
    leave(next, circle, member, slot);
    Ok(true)
}

/// The store's removal of `member` at `slot` takes it out of every live circle.
pub(crate) fn leave_all(next: &mut StoreState, member: &MemberId, slot: Slot) {
    let live: Vec<CircleId> = next
        .circles
        .keys()
        .filter(|circle| !next.circle_deletions.contains_key(circle))
        .copied()
        .collect();
    for circle in live {
        leave(next, circle, member, slot);
    }
}

/// A recovery replaces `member`'s keys, and nobody else holds the keys of a
/// live circle `member` alone is in, so no device could open it again: the
/// member leaves each such circle at `slot`, which deletes it (§13.3).
pub(crate) fn leave_lone(next: &mut StoreState, member: &MemberId, slot: Slot) {
    let lone: Vec<CircleId> = next
        .readable_circles(member)
        .into_iter()
        .filter(|circle| next.circles[circle].members.len() == 1)
        .collect();
    for circle in lone {
        leave(next, circle, member, slot);
    }
}

/// The circles a device of a member keeps through the store's removal of that
/// member: every circle as history held it before the removal, with the member
/// in each and none deleted at the removal (Lean `CircleLifecycle.keep`).
pub struct KeptCircles {
    circles: BTreeMap<CircleId, StoreCircle>,
    deletions: BTreeMap<CircleId, Slot>,
}

impl KeptCircles {
    /// What a device of `own` keeps through `change`, which `before`
    /// precedes: nothing of its own unless `change` is the store's removal of
    /// `own`. That removal stops the device for good, so its circles are its
    /// own copy: it keeps their rows and keeps taking `own`'s writes into them,
    /// which it never sends. Every other device takes `own` out of each circle
    /// and deletes the ones left empty (`leave_all`) (§14.1, §15.8).
    pub fn through(own: &MemberId, change: &StoreChange, before: &StoreState) -> Option<Self> {
        matches!(change, StoreChange::RemoveMember { member } if member == own).then(|| Self {
            circles: before.circles.clone(),
            deletions: before.circle_deletions.clone(),
        })
    }

    /// Put the kept circles in `next`, history's state after the removal, to
    /// give the state the device installs: `own` removed with their devices,
    /// as on every device, and the circles as they were.
    pub fn install(self, next: &mut StoreState) {
        next.circles = self.circles;
        next.circle_deletions = self.deletions;
    }
}

/// `member` leaves live `circle` at `slot`; a circle it leaves empty is deleted
/// there.
fn leave(next: &mut StoreState, circle: CircleId, member: &MemberId, slot: Slot) {
    let record = next.circles.get_mut(&circle).expect("a live circle");
    record.members.remove(member);
    if record.members.is_empty() {
        next.circle_deletions.insert(circle, slot);
    }
}
