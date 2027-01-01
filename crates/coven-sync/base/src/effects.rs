//! Administrative authority and effects at one preceding sequence prefix (§10).

use crate::{circle_effects, EntryTarget, OperationRejection};
use coven_database::{
    AdminEffect, Boundary, DeviceState, Joined, StoreDevice, StoreIdentity, StoreMember,
    StoreState, StoreVersion,
};
use coven_format::{
    admin::{MemberRole, StoreChange},
    sequence::{Purpose, SlotHeader, SnapshotAnnouncement},
};
use coven_foundation::id_source::MemberId;
use coven_merge::{Audience, Slot};
use std::collections::BTreeMap;

/// Whether this member's removal has applied: the person left the store (§14.1).
pub fn left(state: &StoreState, id: &MemberId) -> bool {
    state.members.get(id).is_some_and(|member| member.removed)
}

/// Whether `id` names an active member who reads `audience`.
pub fn belongs(state: &StoreState, audience: &Audience, id: &MemberId) -> bool {
    state.active_member(id).is_some()
        && match audience {
            Audience::Store => true,
            Audience::Circle(id_circle) => state.reads_circle(*id_circle, id),
        }
}

/// Whether history has bound neither key of `keys` to a member, current or
/// past (§12.3).
pub fn fresh(state: &StoreState, keys: &coven_crypto::MemberPublicKeys) -> bool {
    state
        .bound_keys
        .iter()
        .all(|bound| bound.signing != keys.signing && bound.sealing != keys.sealing)
}

/// Whether `device` is registered for `member`, whatever its state since.
fn registered_for(
    state: &StoreState,
    device: &coven_foundation::id_source::DeviceId,
    member: &MemberId,
) -> bool {
    state.devices.get(device).is_some_and(|registered| registered.member == *member)
}

/// Resolve an activation through its earlier authenticated announcement.
fn boundary(
    change: &StoreChange,
    slot: Slot,
    announcements: &BTreeMap<Slot, SnapshotAnnouncement>,
) -> Result<Option<Boundary>, OperationRejection> {
    let (at, purpose) = match change {
        StoreChange::RaiseSchema { version, announcement } => {
            (*announcement, Purpose::Raise(*version))
        }
        StoreChange::Reset { announcement } => (*announcement, Purpose::Reset),
        _ => return Ok(None),
    };
    let snapshot = announcements
        .get(&at)
        .filter(|a| at < slot && a.purpose() == purpose)
        .and_then(SnapshotAnnouncement::prepared_id)
        .ok_or(OperationRejection::NotAllowed)?;
    Ok(Some(match purpose {
        Purpose::Raise(number) => {
            Boundary::SchemaChange(StoreVersion { number, snapshot, entry: slot })
        }
        Purpose::Reset => Boundary::Reset { entry: slot, snapshot },
        Purpose::Ordinary => unreachable!("activation selected a preparation"),
    }))
}

/// Validate once and produce the state that commits with the slot. A satisfied
/// request has no effect; an unauthorized object never supplies an effect.
pub fn checked_change(
    state: &StoreState,
    header: &SlotHeader,
    slot: Slot,
    change: &StoreChange,
    announcements: &BTreeMap<Slot, SnapshotAnnouncement>,
    boundaries: &[coven_database::BoundaryCoverage],
) -> Result<Option<AdminEffect>, OperationRejection> {
    let effect = change_effect(state, header, slot, change, announcements)?;
    if let (
        Some(AdminEffect { boundary: Some(boundary), .. }),
        StoreChange::RaiseSchema { announcement, .. } | StoreChange::Reset { announcement },
    ) = (&effect, change)
    {
        let (audience, covers) =
            (&boundary.snapshot().audience, announcements[announcement].covers);
        if announcements.values().any(|prior| prior.audience == *audience && prior.covers > covers)
            || boundaries.iter().any(|prior| {
                prior.boundary.snapshot().audience == *audience
                    && prior.boundary.entry().get() > covers
            })
        {
            return Err(OperationRejection::NotAllowed);
        }
    }
    Ok(effect)
}

/// What `change` does where it applies. `checked_change` also compares a raise's
/// or a reset's announcement with the others of its audience. A device that
/// takes the stored answer of one doesn't compare them, since it may have
/// forgotten the announcements that decided it.
pub fn change_effect(
    state: &StoreState,
    header: &SlotHeader,
    slot: Slot,
    change: &StoreChange,
    announcements: &BTreeMap<Slot, SnapshotAnnouncement>,
) -> Result<Option<AdminEffect>, OperationRejection> {
    use OperationRejection::{NotAllowed, TargetGone};
    use StoreChange::*;
    let author = &header.author;
    let writer = header.device;
    let boundary = boundary(change, slot, announcements)?;
    let active = state.active_member(author).is_some();
    let is_admin = state.active_admin(author);
    let permitted = match change {
        CreateStore { .. } => slot == Slot::FIRST && state.store.is_none(),
        AddDevice { .. } => active,
        _ => active && state.device_acts_for(&writer, author),
    };
    if !permitted {
        return Err(NotAllowed);
    }
    if let DeleteCircle { circle } = change {
        if state.circle_deletions.contains_key(circle) {
            return Ok(None);
        }
    }
    // A target the state doesn't hold, or a circle it deleted, refuses the
    // change whoever asks: its authority rule names the target's owner or
    // members, which a gone target doesn't have, and the app shows the true
    // reason (§15.5).
    let absent = match change {
        RemoveDevice { device } if !state.devices.contains_key(device) => {
            Some(EntryTarget::Device(*device))
        }
        RenameCircle { circle, .. }
        | DeleteCircle { circle }
        | AddCircleMember { circle, .. }
        | RemoveCircleMember { circle, .. }
        | RotateKey { audience: Audience::Circle(circle), .. }
            if state.gone_circle(circle) =>
        {
            Some(EntryTarget::Circle(*circle))
        }
        RaiseSchema { .. } | Reset { .. } => {
            match &boundary.as_ref().expect("resolved boundary").snapshot().audience {
                Audience::Circle(circle) if state.gone_circle(circle) => {
                    Some(EntryTarget::Circle(*circle))
                }
                _ => None,
            }
        }
        _ => None,
    };
    if let Some(target) = absent {
        return Err(TargetGone(target));
    }
    let authorized = match change {
        CreateStore { .. } | AddDevice { .. } | CreateCircle { .. } => true,
        RenameStore { .. }
        | AdmitMember { .. }
        | RecoverMember { .. }
        | RemoveMember { .. }
        | ChangeRole { .. }
        | SetUpStorage { .. }
        | AddInviteShare { .. } => is_admin,
        // Only the device that recorded the share ends it (`History::validate`).
        EndInviteShare { .. } => true,
        SetAccess { member, access } => {
            member == author
                || (is_admin && matches!(access, coven_format::MemberAccess::S3AccessKey { .. }))
        }
        ReplaceMemberKeys { member, .. } => member == author || is_admin,
        RemoveDevice { device } => {
            state.devices.get(device).is_some_and(|d| d.member == *author || is_admin)
        }
        RenameCircle { circle, .. }
        | DeleteCircle { circle }
        | AddCircleMember { circle, .. }
        | RemoveCircleMember { circle, .. } => state.reads_circle(*circle, author),
        RotateKey { audience, .. } => belongs(state, audience, author),
        RaiseSchema { .. } => {
            belongs(state, &boundary.as_ref().expect("resolved raise").snapshot().audience, author)
        }
        Reset { .. } => match &boundary.as_ref().expect("resolved reset").snapshot().audience {
            Audience::Store => is_admin,
            audience => belongs(state, audience, author),
        },
    };
    if !authorized {
        return Err(NotAllowed);
    }
    let mut next = state.clone();
    match change {
        CreateStore { store, name, admin, device_name, person, circle, .. } => {
            next.store = Some(StoreIdentity { id: *store, name: name.clone(), named_at: slot });
            // Slot 1 records the creator's facts as an admission records a
            // joiner's, so each device of hers runs the joining write (§13.2).
            let joined = Joined { person: Some(person.clone()), circle: circle.circle };
            next.members.insert(
                *author,
                StoreMember {
                    keys: *admin,
                    keys_by: writer,
                    access: None,
                    role: MemberRole::Admin,
                    removed: false,
                    joined,
                },
            );
            next.bound_keys.insert(*admin);
            next.devices.insert(
                writer,
                StoreDevice {
                    member: *author,
                    name: device_name.clone(),
                    state: DeviceState::Active,
                },
            );
            for circle in change.created_circles() {
                circle_effects::create(
                    &mut next,
                    circle.circle,
                    &circle.name,
                    *author,
                    circle.breaking_version,
                )?;
            }
        }
        // The store's storage is set up once. History satisfies a repeat of
        // the first before it gets here (`History::validate`).
        SetUpStorage { access } => {
            if state.members.values().any(|member| member.access.is_some()) {
                return Err(NotAllowed);
            }
            next.members.get_mut(author).expect("active author").access = Some(access.clone());
            if let coven_format::MemberAccess::KeepingComputer { .. } = access {
                next.keeper = Some(writer);
            }
        }
        RenameStore { name } => {
            let store = next.store.as_mut().expect("authorized store");
            if store.name == *name {
                return Ok(None);
            }
            store.name = name.clone();
            store.named_at = slot;
        }
        AdmitMember { member: id, keys, role, access, device, device_name, person, circle } => {
            let joined = Joined { person: Some(person.clone()), circle: circle.circle };
            if let Some(existing) = state.members.get(id) {
                // Done already: the member, their device and the circle the
                // admission made for them are all there (§13.2).
                if !existing.removed
                    && existing.keys == *keys
                    && existing.role == *role
                    && existing.access.as_ref() == Some(access)
                    && registered_for(state, device, id)
                    && circle_effects::made_for(state, circle.circle, id, &circle.name)
                {
                    return Ok(None);
                }
                return Err(TargetGone(EntryTarget::Member(*id)));
            }
            if !fresh(state, keys) {
                return Err(OperationRejection::KeysAlreadyUsed);
            }
            if state.devices.contains_key(device) {
                return Err(TargetGone(EntryTarget::Device(*device)));
            }
            next.members.insert(
                *id,
                StoreMember {
                    keys: *keys,
                    keys_by: writer,
                    access: Some(access.clone()),
                    role: *role,
                    removed: false,
                    joined,
                },
            );
            next.bound_keys.insert(*keys);
            next.devices.insert(
                *device,
                StoreDevice { member: *id, name: device_name.clone(), state: DeviceState::Active },
            );
            circle_effects::create(
                &mut next,
                circle.circle,
                &circle.name,
                *id,
                circle.breaking_version,
            )?;
        }
        RecoverMember { member: id, expected, keys, access, device, device_name, circle } => {
            let target = state.active_member(id).ok_or(TargetGone(EntryTarget::Member(*id)))?;
            if target.keys == *keys
                && registered_for(state, device, id)
                && circle_effects::made_for(state, circle.circle, id, &circle.name)
                && access.as_ref().is_none_or(|access| {
                    target.access.as_ref().is_some_and(|held| held.same_credential(access))
                })
            {
                return Ok(None);
            }
            if target.keys != *expected {
                return Err(OperationRejection::MemberKeysChanged(*id));
            }
            if !fresh(state, keys) {
                return Err(OperationRejection::KeysAlreadyUsed);
            }
            if state.devices.contains_key(device) {
                return Err(TargetGone(EntryTarget::Device(*device)));
            }
            let recovered = next.members.get_mut(id).expect("checked target");
            recovered.keys = *keys;
            recovered.keys_by = writer;
            recovered.joined = Joined { person: None, circle: circle.circle };
            if let Some(access) = access {
                recovered.access = Some(access.clone());
            }
            next.bound_keys.insert(*keys);
            next.devices.insert(
                *device,
                StoreDevice { member: *id, name: device_name.clone(), state: DeviceState::Active },
            );
            circle_effects::leave_lone(&mut next, id, slot);
            circle_effects::create(
                &mut next,
                circle.circle,
                &circle.name,
                *id,
                circle.breaking_version,
            )?;
        }
        RemoveMember { member: id } => {
            let target = next.members.get_mut(id).ok_or(TargetGone(EntryTarget::Member(*id)))?;
            if target.removed {
                return Ok(None);
            }
            target.removed = true;
            for device in next.devices.values_mut().filter(|device| device.member == *id) {
                device.state = DeviceState::Removed;
            }
            circle_effects::leave_all(&mut next, id, slot);
        }
        ChangeRole { member: id, role } => {
            let target = next
                .members
                .get_mut(id)
                .filter(|m| !m.removed)
                .ok_or(TargetGone(EntryTarget::Member(*id)))?;
            if target.role == *role {
                return Ok(None);
            }
            target.role = *role;
        }
        SetAccess { member: id, access } => {
            let target = next
                .members
                .get_mut(id)
                .filter(|m| !m.removed)
                .ok_or(TargetGone(EntryTarget::Member(*id)))?;
            if target.access.as_ref().is_some_and(|held| held.same_credential(access)) {
                return Ok(None);
            }
            target.access = Some(access.clone());
        }
        ReplaceMemberKeys { member: id, expected, keys } => {
            let target = state.active_member(id).ok_or(TargetGone(EntryTarget::Member(*id)))?;
            if target.keys != *expected {
                return Err(OperationRejection::MemberKeysChanged(*id));
            }
            if !fresh(state, keys) {
                return Err(OperationRejection::KeysAlreadyUsed);
            }
            let replaced = next.members.get_mut(id).expect("checked target");
            replaced.keys = *keys;
            replaced.keys_by = writer;
            next.bound_keys.insert(*keys);
        }
        AddDevice { name, replaces, keeps } => {
            if state.devices.contains_key(&writer) {
                return Err(TargetGone(EntryTarget::Device(writer)));
            }
            if let Some(old) = replaces {
                let previous =
                    next.devices.get_mut(old).ok_or(TargetGone(EntryTarget::Device(*old)))?;
                if previous.member != *author || *old == writer {
                    return Err(NotAllowed);
                }
                if previous.active() {
                    previous.state = DeviceState::Replaced;
                }
            }
            next.devices.insert(
                writer,
                StoreDevice { member: *author, name: name.clone(), state: DeviceState::Active },
            );
            // `History::validate` checked the proof.
            if keeps.is_some() {
                next.keeper = Some(writer);
            }
        }
        RemoveDevice { device } => {
            let target =
                next.devices.get_mut(device).ok_or(TargetGone(EntryTarget::Device(*device)))?;
            if target.removed() {
                return Ok(None);
            }
            target.state = DeviceState::Removed;
        }
        CreateCircle { circle, name, breaking_version, .. } => {
            circle_effects::create(&mut next, *circle, name, *author, *breaking_version)?;
        }
        RenameCircle { circle, name } => {
            if !circle_effects::rename(&mut next, *circle, name) {
                return Ok(None);
            }
        }
        DeleteCircle { circle } => circle_effects::delete(&mut next, *circle, slot),
        AddCircleMember { circle, member } => {
            if !circle_effects::add(&mut next, *circle, *member)? {
                return Ok(None);
            }
        }
        RemoveCircleMember { circle, member, .. } => {
            if !circle_effects::remove(&mut next, *circle, member, author, slot)? {
                return Ok(None);
            }
        }
        // An invite's share lives in history, not in the membership state
        // (`History::invite_shares`).
        RotateKey { .. } | AddInviteShare { .. } | EndInviteShare { .. } => {}
        RaiseSchema { .. } | Reset { .. } => {
            let boundary = boundary.as_ref().expect("resolved activation");
            if boundary.already_in_place(state) {
                return Ok(None);
            }
            boundary.apply(&mut next);
        }
    }
    if !next.members.values().any(|m| !m.removed && m.role == MemberRole::Admin) {
        return Err(OperationRejection::NoAdminLeft);
    }
    Ok(Some(AdminEffect {
        change: change.clone(),
        state: next,
        boundary,
        reload: None,
        provider_access: Vec::new(),
    }))
}

#[cfg(test)]
#[path = "effects_tests.rs"]
pub(crate) mod tests;
