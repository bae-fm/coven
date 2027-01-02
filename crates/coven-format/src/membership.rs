//! The part of an entry of the store's sequence by which a storage service
//! learns whom to let in (§14.2).

use crate::admin::{MemberRole, StoreChange};
use coven_crypto::SigningKey;
use coven_foundation::id_source::{DeviceId, MemberId};
use serde::{Deserialize, Serialize};

/// A change of who belongs to a store, told in the request that creates the
/// slot whose entry makes it. It names ids and public keys, and nothing that an
/// entry seals besides.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MembershipChange {
    /// An admission: a new member with their pair, and their device.
    AdmitMember {
        /// The new member.
        member: MemberId,
        /// Their public signing key.
        signing: SigningKey,
        /// Whether they are an admin.
        admin: bool,
        /// Their device.
        device: DeviceId,
    },
    /// A member's recovery: another pair, and a new device of theirs.
    RecoverMember {
        /// The member.
        member: MemberId,
        /// Their new public signing key.
        signing: SigningKey,
        /// Their new device.
        device: DeviceId,
    },
    /// A member's removal.
    RemoveMember {
        /// The member.
        member: MemberId,
    },
    /// A member's role.
    ChangeRole {
        /// The member.
        member: MemberId,
        /// Whether they are an admin from now on.
        admin: bool,
    },
    /// The device that creates the slot registers itself.
    AddDevice {
        /// The member's device whose place it takes.
        replaces: Option<DeviceId>,
    },
    /// A device's removal.
    RemoveDevice {
        /// The device.
        device: DeviceId,
    },
    /// The replacement of a member's pair.
    ReplaceMemberKeys {
        /// The member.
        member: MemberId,
        /// Their new public signing key.
        signing: SigningKey,
    },
}

impl MembershipChange {
    /// What `change` says of who belongs to the store, if it says anything.
    /// The store's creation doesn't: the service knows the founder from the
    /// request that made the library.
    pub fn of(change: &StoreChange) -> Option<Self> {
        let admin = |role: &MemberRole| *role == MemberRole::Admin;
        Some(match change {
            StoreChange::AdmitMember { member, keys, role, device, .. } => Self::AdmitMember {
                member: *member,
                signing: keys.signing,
                admin: admin(role),
                device: *device,
            },
            StoreChange::RecoverMember { member, keys, device, .. } => {
                Self::RecoverMember { member: *member, signing: keys.signing, device: *device }
            }
            StoreChange::RemoveMember { member } => Self::RemoveMember { member: *member },
            StoreChange::ChangeRole { member, role } => {
                Self::ChangeRole { member: *member, admin: admin(role) }
            }
            StoreChange::AddDevice { replaces, .. } => Self::AddDevice { replaces: *replaces },
            StoreChange::RemoveDevice { device } => Self::RemoveDevice { device: *device },
            StoreChange::ReplaceMemberKeys { member, keys, .. } => {
                Self::ReplaceMemberKeys { member: *member, signing: keys.signing }
            }
            StoreChange::CreateStore { .. }
            | StoreChange::SetUpStorage { .. }
            | StoreChange::RenameStore { .. }
            | StoreChange::SetAccess { .. }
            | StoreChange::CreateCircle { .. }
            | StoreChange::RenameCircle { .. }
            | StoreChange::DeleteCircle { .. }
            | StoreChange::AddCircleMember { .. }
            | StoreChange::RemoveCircleMember { .. }
            | StoreChange::RotateKey { .. }
            | StoreChange::RaiseSchema { .. }
            | StoreChange::Reset { .. }
            | StoreChange::AddInviteShare { .. }
            | StoreChange::EndInviteShare { .. } => return None,
        })
    }
}
