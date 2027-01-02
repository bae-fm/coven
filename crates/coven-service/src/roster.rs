//! Who belongs to a store, as the service that keeps it knows (§14.2): it reads
//! no entry of the store's sequence, and applies what the device that creates a
//! slot tells it of the slot's entry (`ServiceAccess.lean`).

use crate::access::{CodeStanding, KeeperStop, KeeperStopKind, ObjectChange, Standing};
use coven_crypto::{AccessStatement, CodeStatement, Keeper, SigningKey};
use coven_format::membership::MembershipChange;
use coven_format::path::ObjectPath;
use coven_foundation::id_source::{DeviceId, MemberId, StoreId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// The members and the devices of one store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Roster {
    members: BTreeMap<MemberId, Member>,
    devices: BTreeMap<DeviceId, Device>,
}

/// A member, kept also after their removal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    admin: bool,
    /// The slot that removed them.
    removed: Option<NonZeroU64>,
    /// Each pair that a slot bound to them, oldest first.
    pairs: Vec<Pair>,
}

/// A public signing key, and the slot that bound it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    slot: NonZeroU64,
    signing: SigningKey,
}

/// A registered device, kept also after it is gone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Device {
    member: MemberId,
    /// The first entry that stopped it.
    stop: Option<KeeperStop>,
}

impl Member {
    fn active(&self) -> bool {
        self.removed.is_none()
    }
}

/// The change is not the writing device's to make.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NotTheirs;

impl Roster {
    /// The store's founder, and the device that makes the library, which slot 1
    /// registers.
    pub(crate) fn founded(member: MemberId, signing: SigningKey, device: DeviceId) -> Self {
        let pairs = vec![Pair { slot: NonZeroU64::MIN, signing }];
        Self {
            members: BTreeMap::from([(member, Member { admin: true, removed: None, pairs })]),
            devices: BTreeMap::from([(device, Device { member, stop: None })]),
        }
    }

    /// Judge the device that `statement` names, whose signature holds. A device
    /// with a member's current pair is in before it registers: a restored one
    /// reads the store first.
    pub(crate) fn standing(&self, statement: &AccessStatement) -> Standing {
        let Some(member) = self.members.get(&statement.member) else {
            return Standing::Unknown;
        };
        let device = self.devices.get(&statement.device);
        if device.is_some_and(|device| device.member != statement.member) {
            return Standing::Unknown;
        }
        let signs = |pair: &Pair| pair.signing == statement.signing;
        let Some(signed) = member.pairs.iter().position(signs) else {
            return Standing::Unknown;
        };
        if let Some(stop) = device.and_then(|device| device.stop) {
            return Standing::Stopped(stop);
        }
        let stopped = |kind, slot| Standing::Stopped(KeeperStop { kind, slot });
        if let Some(slot) = member.removed {
            return stopped(KeeperStopKind::MemberRemoved, slot);
        }
        match member.pairs.get(signed + 1) {
            Some(next) => {
                stopped(KeeperStopKind::MemberKeysReplaced { member: statement.member }, next.slot)
            }
            None => Standing::Inside,
        }
    }

    /// Judge the statement of an invite's or a pairing's code, which one of its
    /// maker's pairs signed for the service at `address`.
    pub(crate) fn code(
        &self,
        statement: &CodeStatement,
        store: StoreId,
        address: &str,
    ) -> CodeStanding {
        let Some(device) = self.devices.get(&statement.device) else {
            return CodeStanding::Unknown;
        };
        let signed = device.member == statement.member
            && self.members.get(&statement.member).is_some_and(|member| {
                member.pairs.iter().any(|pair| {
                    statement.verify(&pair.signing, store, Keeper::Service(address)).is_ok()
                })
            });
        match (signed, device.stop) {
            (false, _) => CodeStanding::Unknown,
            (true, Some(_)) => CodeStanding::MakerGone,
            (true, None) => CodeStanding::Made,
        }
    }

    /// Whether `device`, which is in the store, may make `change` to the object
    /// at `path`. A device that no slot registered yet, as a restored one is,
    /// creates the slot that registers it and changes nothing else.
    ///
    /// Each device writes its own files, snapshots, floor bodies and join
    /// requests' folder. Each writes slots and the floor's pointer, and deletes
    /// slots: the service can't read the floor, so it doesn't know which slots
    /// are below it. What a gone device left, [`Self::ends_uploads`] says who
    /// deletes. Each admin's device ends a gone device's join requests, and so
    /// does another device of the gone device's member (§13.2).
    pub(crate) fn allows(&self, device: DeviceId, change: ObjectChange, path: &ObjectPath) -> bool {
        let Some(own) = self.devices.get(&device) else {
            return change == ObjectChange::Create && path.slot_number().is_some();
        };
        if let Some((inviting, gone_marker)) = path.join_request_device() {
            let ends = || {
                self.devices.get(&inviting).is_some_and(|maker| {
                    maker.stop.is_some()
                        && (maker.member == own.member || self.active_admin(own.member))
                })
            };
            return inviting == device
                || match change {
                    ObjectChange::Create => ends(),
                    ObjectChange::Delete => !gone_marker && ends(),
                    ObjectChange::Replace => false,
                };
        }
        if let Some(wrote) = path.device() {
            return wrote == device
                || (change == ObjectChange::Delete && self.ends_uploads(device, wrote));
        }
        match (path.slot_number(), change) {
            (Some(_), ObjectChange::Create | ObjectChange::Delete) => true,
            (Some(_), ObjectChange::Replace) | (None, ObjectChange::Delete) => false,
            (None, ObjectChange::Create | ObjectChange::Replace) => path.is_replaceable(),
        }
    }

    /// Whether `device` may end the uploads that `uploader` left, and delete
    /// what it stored (§17.10): its own, a gone device's of its member, and a
    /// gone device's whose member has no device left, for an admin.
    pub(crate) fn ends_uploads(&self, device: DeviceId, uploader: DeviceId) -> bool {
        if device == uploader {
            return true;
        }
        let (Some(own), Some(gone)) = (self.devices.get(&device), self.devices.get(&uploader))
        else {
            return false;
        };
        let member_left = || {
            self.devices.values().any(|other| other.member == gone.member && other.stop.is_none())
        };
        gone.stop.is_some()
            && (gone.member == own.member || (!member_left() && self.active_admin(own.member)))
    }

    /// Whether a slot registered `device`, gone or not.
    pub(crate) fn registered(&self, device: DeviceId) -> bool {
        self.devices.contains_key(&device)
    }

    /// Whether a slot registered `device` and none stopped it.
    pub(crate) fn is_active(&self, device: DeviceId) -> bool {
        self.devices.get(&device).is_some_and(|device| device.stop.is_none())
    }

    fn active_admin(&self, member: MemberId) -> bool {
        self.members.get(&member).is_some_and(|member| member.admin && member.active())
    }

    /// Apply `change`, which `device` makes with the entry of slot `slot`. An
    /// entry whose change is made already, or whose target is gone, changes
    /// nothing, as it changes nothing in the store's history (§10.2). Returns
    /// the devices that the change stopped.
    pub(crate) fn apply(
        &mut self,
        author: &AccessStatement,
        slot: NonZeroU64,
        change: &MembershipChange,
    ) -> Result<Vec<DeviceId>, NotTheirs> {
        if !self.may_change(author, change) {
            return Err(NotTheirs);
        }
        let before = self.clone();
        self.effect(author, slot, change);
        let stopped = self
            .devices
            .iter()
            .filter(|(id, device)| {
                device.stop.is_some() && before.devices.get(id).is_none_or(|was| was.stop.is_none())
            })
            .map(|(id, _)| *id);
        Ok(stopped.collect())
    }

    /// Whether the author's role lets their device make `change` (§10.2).
    fn may_change(&self, author: &AccessStatement, change: &MembershipChange) -> bool {
        if matches!(change, MembershipChange::AddDevice { .. }) {
            return true;
        }
        let admin = self.active_admin(author.member);
        self.registered(author.device)
            && match change {
                MembershipChange::AddDevice { .. } => true,
                MembershipChange::AdmitMember { .. }
                | MembershipChange::RecoverMember { .. }
                | MembershipChange::RemoveMember { .. }
                | MembershipChange::ChangeRole { .. } => admin,
                MembershipChange::ReplaceMemberKeys { member, .. } => {
                    admin || *member == author.member
                }
                MembershipChange::RemoveDevice { device } => {
                    admin
                        || self
                            .devices
                            .get(device)
                            .is_some_and(|device| device.member == author.member)
                }
            }
    }

    fn effect(&mut self, author: &AccessStatement, slot: NonZeroU64, change: &MembershipChange) {
        match change {
            MembershipChange::AdmitMember { member, signing, admin, device } => {
                if self.members.contains_key(member) || self.devices.contains_key(device) {
                    return;
                }
                let pairs = vec![Pair { slot, signing: *signing }];
                self.members.insert(*member, Member { admin: *admin, removed: None, pairs });
                self.devices.insert(*device, Device { member: *member, stop: None });
            }
            MembershipChange::RecoverMember { member, signing, device } => {
                if self.devices.contains_key(device) || !self.bind(*member, *signing, slot) {
                    return;
                }
                let replaced = KeeperStopKind::MemberKeysReplaced { member: *member };
                self.stop_devices(*member, Some(author.device), replaced, slot);
                self.devices.insert(*device, Device { member: *member, stop: None });
            }
            MembershipChange::ReplaceMemberKeys { member, signing } => {
                if self.bind(*member, *signing, slot) {
                    let replaced = KeeperStopKind::MemberKeysReplaced { member: *member };
                    self.stop_devices(*member, Some(author.device), replaced, slot);
                }
            }
            MembershipChange::RemoveMember { member } => {
                let Some(removed) = self.members.get_mut(member).filter(|member| member.active())
                else {
                    return;
                };
                removed.removed = Some(slot);
                self.stop_devices(*member, None, KeeperStopKind::MemberRemoved, slot);
            }
            MembershipChange::ChangeRole { member, admin } => {
                if let Some(member) = self.members.get_mut(member) {
                    member.admin = *admin;
                }
            }
            MembershipChange::AddDevice { replaces } => {
                if self.devices.contains_key(&author.device) {
                    return;
                }
                if let Some(replaced) = replaces.and_then(|id| self.devices.get_mut(&id)) {
                    if replaced.member == author.member {
                        replaced.stopped_by(KeeperStopKind::DeviceReplaced, slot);
                    }
                }
                self.devices.insert(author.device, Device { member: author.member, stop: None });
            }
            MembershipChange::RemoveDevice { device } => {
                if let Some(device) = self.devices.get_mut(device) {
                    device.stopped_by(KeeperStopKind::DeviceRemoved, slot);
                }
            }
        }
    }

    /// Bind another pair to an active member, unless they have or had it.
    fn bind(&mut self, member: MemberId, signing: SigningKey, slot: NonZeroU64) -> bool {
        let Some(member) = self.members.get_mut(&member).filter(|member| member.active()) else {
            return false;
        };
        let new = member.pairs.iter().all(|pair| pair.signing != signing);
        if new {
            member.pairs.push(Pair { slot, signing });
        }
        new
    }

    fn stop_devices(
        &mut self,
        member: MemberId,
        except: Option<DeviceId>,
        kind: KeeperStopKind,
        slot: NonZeroU64,
    ) {
        for (id, device) in &mut self.devices {
            if device.member == member && Some(*id) != except {
                device.stopped_by(kind, slot);
            }
        }
    }
}

impl Device {
    /// The first stop stays.
    fn stopped_by(&mut self, kind: KeeperStopKind, slot: NonZeroU64) {
        self.stop.get_or_insert(KeeperStop { kind, slot });
    }
}

#[cfg(test)]
#[path = "roster_tests.rs"]
mod tests;
