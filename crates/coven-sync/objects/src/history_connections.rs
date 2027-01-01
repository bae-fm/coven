//! Whom the computer that keeps the store lets in, and what each device
//! changes in its storage (§14.2, §16.6, §17.10).

use super::History;
use coven_crypto::{AccessStatement, CodeStatement};
use coven_database::{DeviceStop, Removal};
use coven_format::{admin::StoreChange, path::ObjectPath, MemberAccess};
use coven_foundation::id_source::{DeviceId, MemberId};
use coven_merge::Slot;
#[cfg(test)]
#[path = "history_connections_tests.rs"]
mod tests;

use coven_storage::{CodeStanding, ComputerStop, ComputerStopKind, ObjectChange, Standing};

/// How the computer that keeps a store names `stop`, which its history shows,
/// to the device of `member` that it stopped.
fn told(stop: DeviceStop, member: MemberId) -> ComputerStopKind {
    match stop {
        DeviceStop::Removed(Removal::Device) => ComputerStopKind::DeviceRemoved,
        DeviceStop::Removed(Removal::Member | Removal::NeverAdmitted) => {
            ComputerStopKind::MemberRemoved
        }
        DeviceStop::Replaced | DeviceStop::Copied => ComputerStopKind::DeviceReplaced,
        DeviceStop::MemberKeysReplaced => ComputerStopKind::MemberKeysReplaced { member },
    }
}

impl History {
    /// Judge the device that `statement` names, whose signature holds
    /// (`ComputerAccess.verdict`). A device with a member's current pair is
    /// in before it registers: a restored one reads the store first.
    pub fn standing(&self, statement: &AccessStatement) -> Standing {
        let Some(bound) = self.members.get(&statement.member) else { return Standing::Unknown };
        let device = self.state.devices.get(&statement.device);
        if device.is_some_and(|device| device.member != statement.member) {
            return Standing::Unknown;
        }
        let signs = |slot: &u64| bound[slot].keys.signing == statement.signing;
        let Some(signed) = bound.keys().rev().copied().find(signs) else {
            return Standing::Unknown;
        };
        let stopped = |kind, slot| Standing::Stopped(ComputerStop { kind, slot });
        if let Some((slot, stop)) = self.gone_for_good(statement.device) {
            return stopped(told(stop, statement.member), slot.into());
        }
        let first = |mut entries: std::collections::btree_map::Range<'_, u64, _>,
                     is: &dyn Fn(&coven_database::StoreMember) -> bool| {
            entries
                .find(|(_, member)| is(member))
                .map(|(slot, _)| Slot::new(*slot).expect("an entry has a slot").into())
        };
        if let Some(slot) = first(bound.range(..), &|member| member.removed) {
            return stopped(ComputerStopKind::MemberRemoved, slot);
        }
        // The entry after the last one with this pair replaced it.
        let replaced =
            |member: &coven_database::StoreMember| member.keys.signing != statement.signing;
        match first(bound.range(signed..), &replaced) {
            Some(slot) => {
                stopped(ComputerStopKind::MemberKeysReplaced { member: statement.member }, slot)
            }
            None => Standing::Inside,
        }
    }

    /// Judge the statement of an invite's or a pairing's code: whether one of
    /// its maker's pairs signed it, and whether the maker is still there.
    pub fn code_standing(&self, statement: &CodeStatement) -> CodeStanding {
        let (Some(store), Some(MemberAccess::KeepingComputer { key })) =
            (&self.state.store, self.store_access())
        else {
            return CodeStanding::Unknown;
        };
        let made_by = self.state.devices.get(&statement.device).map(|device| device.member);
        let signed = made_by == Some(statement.member)
            && self
                .bindings
                .iter()
                .filter(|binding| binding.member == statement.member)
                .any(|binding| statement.verify(&binding.keys.signing, store.id, key).is_ok());
        if !signed {
            CodeStanding::Unknown
        } else if self.gone_for_good(statement.device).is_some() {
            CodeStanding::MakerGone
        } else {
            CodeStanding::Made
        }
    }

    /// Whether `device`, which is in the store, may make `change` to the
    /// object at `path`, where slot `first` is the first that the floor keeps.
    ///
    /// Each device writes its own files, snapshots, floor bodies and join
    /// requests' folder. Each writes slots and the floor's pointer, which
    /// storage lets land once and replace one at a time (§5.1, §16.4), and
    /// deletes slots below the floor. What a gone device left, `deletes_for`
    /// says who deletes (§17.10). Each admin's device ends its join requests,
    /// and so does the installation that a reset put in its place (§13.2,
    /// §19.3).
    pub fn device_changes(
        &self,
        device: DeviceId,
        change: ObjectChange,
        path: &ObjectPath,
        first: u64,
    ) -> bool {
        let member = self.member_of(device);
        if let Some((inviting, gone_marker)) = path.join_request_device() {
            let ends = || {
                self.gone_for_good(inviting).is_some()
                    && member.is_some_and(|member| {
                        self.state.active_admin(&member) || self.member_of(inviting) == Some(member)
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
            // A restored device registers itself in a slot.
            (Some(_), ObjectChange::Create) => true,
            (Some(slot), ObjectChange::Delete) => member.is_some() && slot.get() < first,
            (Some(_), ObjectChange::Replace) => false,
            (None, ObjectChange::Create | ObjectChange::Replace) => {
                member.is_some() && path.is_replaceable()
            }
            (None, ObjectChange::Delete) => false,
        }
    }

    /// Whether `device` is registered and not gone for good, or a device that
    /// was registered in its place keeps it so (`RelayAgreement.In`). Each
    /// registration takes a new id, so the devices form a tree.
    pub fn keeps_place(&self, device: DeviceId) -> bool {
        let mut places = vec![device];
        while let Some(place) = places.pop() {
            if self.state.devices.contains_key(&place) && self.gone_for_good(place).is_none() {
                return true;
            }
            places.extend(self.cutoffs.iter().filter_map(|cutoff| match cutoff.change {
                StoreChange::AddDevice { replaces: Some(replaced), .. } if replaced == place => {
                    Some(cutoff.author)
                }
                _ => None,
            }));
        }
        false
    }

    /// Whether `device` may end the uploads that `uploader` left, and delete
    /// what it stored (§17.10).
    pub fn ends_uploads(&self, device: DeviceId, uploader: DeviceId) -> bool {
        device == uploader
            || self
                .member_of(device)
                .is_some_and(|member| self.deletes_for(device, member, uploader))
    }

    fn member_of(&self, device: DeviceId) -> Option<MemberId> {
        self.state.devices.get(&device).map(|device| device.member)
    }
}
