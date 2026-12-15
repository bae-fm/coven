//! What the app's administrative write steps share: building a change from the
//! applied state, checking it there and journaling it in the write (§4, §11.1).

use crate::sequence_sync::next_slot;
use crate::sequence_sync::sequence_operations::SequenceOperation;
use coven_crypto::MemberIdentity;
use coven_database::{Journal, OperationId, SqlContext, StoreState};
use coven_format::{admin::StoreChange, sequence::SlotHeader};
use coven_foundation::id_source::{DeviceId, MemberId};
use coven_sync_base::{effects, OperationRejection, SequenceState, SyncError};
use std::sync::Arc;

/// This device's member, while the applied state has both active and binds
/// the member to the pair this installation holds, or its kept candidate:
/// only then does it author admin entries (§10, §12.3). A replaced binding
/// fails with `MemberKeysReplaced`, as the pass that applied it reported.
pub(crate) fn registered(
    applied: &StoreState,
    device: DeviceId,
    held: &MemberIdentity,
) -> Result<MemberId, SyncError> {
    let member = applied.devices.get(&device).filter(|registered| registered.active()).and_then(
        |registered| applied.active_member(&registered.member).map(|m| (registered.member, m)),
    );
    let Some((id, member)) = member else {
        return Err(SyncError::Rejected(OperationRejection::NotAllowed));
    };
    if member.keys != held.keys().public_keys()
        && held.candidate().map(|keys| keys.public_keys()) != Some(member.keys)
    {
        return Err(SyncError::keys_replaced(applied, id));
    }
    Ok(id)
}

/// Build the change from the applied state and this device's member, check
/// it there, and journal it in the write.
pub(crate) fn journal_change(
    sql: &SqlContext<'_, '_>,
    device: DeviceId,
    held: &MemberIdentity,
    state: Arc<SequenceState>,
    change: impl FnOnce(&StoreState, MemberId) -> Result<StoreChange, SyncError>,
) -> Result<Option<OperationId>, SyncError> {
    let journaled = sql.journal_step(|journal| {
        let applied = journal.store_state()?;
        let author = registered(&applied, device, held)?;
        let change = change(&applied, author)?;
        if !changes(journal, &applied, device, author, &change)? {
            return Ok(None);
        }
        SequenceOperation::change(change).start(journal, "operation").map(Some)
    })?;
    if journaled.is_some() {
        sql.after_commit(move || state.request_pass());
    }
    Ok(journaled)
}

/// Whether the change would still change the applied state, as its next
/// slot's entry by this device's member: what that state refuses fails
/// with `Rejected`. Only the slots this device has applied are read; the
/// pass validates again after catching up (§11.1). A target those slots
/// don't name yet, such as a device registered since, isn't gone: the
/// change is journaled, and the pass decides once it has read on. One they
/// name as removed or deleted is refused at once.
pub(crate) fn changes(
    journal: &Journal<'_>,
    applied: &StoreState,
    device: DeviceId,
    author: MemberId,
    change: &StoreChange,
) -> Result<bool, SyncError> {
    let through = journal.applied_slot()?;
    let header = SlotHeader { device, claim: 1, author, after: through };
    let next = next_slot(through)?;
    match effects::checked_change(applied, &header, next, change, &Default::default(), &[]) {
        Err(OperationRejection::TargetGone(target)) if unseen(applied, &target) => Ok(true),
        checked => Ok(checked?.is_some()),
    }
}

/// Whether the applied state has never named `target`: not even as removed
/// or deleted.
fn unseen(applied: &StoreState, target: &coven_sync_base::EntryTarget) -> bool {
    match target {
        coven_sync_base::EntryTarget::Member(member) => !applied.members.contains_key(member),
        coven_sync_base::EntryTarget::Device(device) => !applied.devices.contains_key(device),
        coven_sync_base::EntryTarget::Circle(circle) => {
            !applied.circles.contains_key(circle) && !applied.circle_deletions.contains_key(circle)
        }
    }
}
