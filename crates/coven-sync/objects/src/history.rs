//! Authenticated administrative history, indexed by its counted slots.

use crate::snapshot_object::RoutedKey;
use coven_crypto::{MemberIdentity, SigningKey, StoreKeyring};
use coven_database::{
    AdminEffect, DeviceStop, Removal, StoreCircle, StoreDevice, StoreMember, StoreState,
};
use coven_format::{
    admin::{SnapshotId, StoreChange},
    sealed_key::{CopyBox, KeyCopyPrefix},
    sealed_slot::{BoxPlace, SlotObjectPrefix},
    sequence::{Purpose, SlotFrame, SlotHeader, SnapshotAnnouncement},
    MemberAccess,
};
use coven_foundation::id_source::{CircleId, DeviceId, InviteId, KeyId, MemberId};
use coven_merge::{Audience, Slot};
use coven_sync_base::{
    effects, CutOffRefusal, KeyHolder, NamedDevice, OperationRejection, Refusal, SyncError,
};
use std::collections::{BTreeMap, BTreeSet};

/// One key box in a signed slot's clear prefix, with what its context binds:
/// the slot's path, format and sealing key, and the box's place in the slot
/// (D9, D11). A key-copy slot carries one; an admission carries its member's.
#[derive(Clone)]
pub struct KeyCopy {
    /// The path of the slot that carries the box.
    pub path: coven_format::path::ObjectPath,
    /// The format of that slot.
    pub format: coven_format::FormatVersion,
    /// The key the slot is sealed with.
    pub key: KeyId,
    /// The box's place in the slot.
    pub place: BoxPlace,
    /// The box and its routing.
    pub copy: CopyBox,
}

impl KeyCopy {
    /// Every box `prefix`, the clear prefix of the slot at `path`, carries.
    pub(crate) fn all<'a>(
        path: &'a coven_format::path::ObjectPath,
        prefix: &'a SlotObjectPrefix,
    ) -> impl Iterator<Item = Self> + 'a {
        prefix.kind.boxes().map(move |(place, copy)| Self {
            path: path.clone(),
            format: prefix.format,
            key: prefix.key,
            place,
            copy: copy.clone(),
        })
    }

    /// The copy's routing.
    pub fn route(&self) -> &KeyCopyPrefix {
        &self.copy.routing
    }
}

/// One accepted introduction's place in the sequence and key commitment.
#[derive(Clone)]
pub struct Introduction {
    /// The slot that introduced the key.
    pub slot: Slot,
    /// The audience the key is for.
    pub audience: Audience,
    /// The key's id.
    pub key: KeyId,
    /// The hash the introduction commits the key to.
    pub hash: [u8; 32],
}

/// A member id bound to a key pair by a counted entry, with its authoring
/// device: a joiner is admitted only by its approving device's binding (§13.2).
#[derive(Clone)]
pub struct Binding {
    /// The member id the entry bound.
    pub member: MemberId,
    /// The key pair the entry bound it to.
    pub keys: coven_crypto::MemberPublicKeys,
    /// The device that wrote the entry.
    pub device: DeviceId,
}

/// A counted entry that cut a device or member off (§14.1): a removal, a
/// reset's registration in a device's place, or a member-key replacement,
/// with the device that wrote it.
#[derive(Clone)]
pub struct Cutoff {
    /// The entry's slot.
    pub slot: Slot,
    /// The device that wrote the entry.
    pub(crate) author: DeviceId,
    /// What the entry changed.
    pub change: StoreChange,
}

/// The share an invite grants, as the inviting device recorded it before
/// granting it (§13.2): the account stays shared while the share is open,
/// and the owner's devices take it back once it isn't.
#[derive(Clone)]
pub struct InviteShare {
    /// The device that made the invite, and alone ends its share.
    pub device: DeviceId,
    pub(crate) account: String,
    /// Its device recorded the share's end.
    pub ended: bool,
}

/// Changes to existing domain values, rather than a copy of the entire state
/// at every prefix. Writes resolve their original credentials by `read_through`.
#[derive(Clone, Default)]
pub struct History {
    /// The store's state after every counted entry.
    pub state: StoreState,
    /// Every accepted key introduction, in sequence order.
    pub introductions: Vec<Introduction>,
    /// Every key box the consumed slots carried.
    pub copies: Vec<KeyCopy>,
    /// The accepted snapshot announcements, by slot.
    pub announcements: BTreeMap<Slot, SnapshotAnnouncement>,
    /// The coverage boundaries the applied raises and resets set.
    pub boundaries: Vec<coven_database::BoundaryCoverage>,
    /// The slot of each announcement an applied raise or reset named: it
    /// stays as long as its entry does (§16.8).
    activated: BTreeSet<Slot>,
    /// The counted entries that cut a device or member off.
    pub cutoffs: Vec<Cutoff>,
    /// The key pairs counted entries bound to member ids.
    pub bindings: Vec<Binding>,
    /// Every invite share a counted entry recorded, ended or not.
    pub invite_shares: BTreeMap<InviteId, InviteShare>,
    /// The member who set up the store's storage and the access they
    /// recorded, once a counted Set up storage applied (§10.3).
    pub(crate) storage: Option<(MemberId, MemberAccess)>,
    members: BTreeMap<MemberId, BTreeMap<u64, StoreMember>>,
    devices: BTreeMap<DeviceId, BTreeMap<u64, StoreDevice>>,
    circles: BTreeMap<CircleId, BTreeMap<u64, StoreCircle>>,
}

/// The value `id` had at slot number `through`, if it had one by then.
fn at<'a, K: Ord, V>(
    history: &'a BTreeMap<K, BTreeMap<u64, V>>,
    id: &K,
    through: u64,
) -> Option<&'a V> {
    history.get(id)?.range(..=through).next_back().map(|(_, value)| value)
}

fn changed<K: Ord + Clone, V: PartialEq + Clone>(
    before: &BTreeMap<K, V>,
    after: &BTreeMap<K, V>,
    slot: Slot,
    history: &mut BTreeMap<K, BTreeMap<u64, V>>,
) {
    for (id, value) in after {
        if before.get(id) != Some(value) {
            history.entry(id.clone()).or_default().insert(slot.get(), value.clone());
        }
    }
}

impl History {
    /// Every access a member's state held, with the slot that recorded it.
    pub(crate) fn recorded_access(&self) -> impl Iterator<Item = (MemberId, u64, &MemberAccess)> {
        self.members.iter().flat_map(|(id, changes)| {
            changes.iter().filter_map(move |(at, value)| {
                value.access.as_ref().map(|access| (*id, *at, access))
            })
        })
    }

    /// The key that must have signed a slot with `header` and `frame`.
    pub(crate) fn signer(
        &self,
        header: &SlotHeader,
        frame: Option<&SlotFrame>,
    ) -> Result<SigningKey, Refusal> {
        if let Some(SlotFrame::Admin(StoreChange::CreateStore { admin, .. })) = frame {
            return Ok(admin.signing);
        }
        at(&self.members, &header.author, header.after)
            .map(|member| member.keys.signing)
            .ok_or(Refusal::Signature { cause: None })
    }

    /// Owner and active credential in the original signed prefix, retained after removal.
    pub fn owner(&self, device: DeviceId, through: u64) -> Result<(MemberId, SigningKey), Refusal> {
        let device = at(&self.devices, &device, through).ok_or(Refusal::NotAuthorized)?;
        let member = at(&self.members, &device.member, through).ok_or(Refusal::NotAuthorized)?;
        if !device.active() || member.removed {
            return Err(Refusal::NotAuthorized);
        }
        Ok((device.member, member.keys.signing))
    }

    /// The slot whose entry added `device`. Each of its writes is checked
    /// against a state that has it (`owner`), so each read through that
    /// slot.
    pub fn added(&self, device: DeviceId) -> Option<u64> {
        self.devices.get(&device)?.keys().next().copied()
    }

    /// The other devices that can still write: every device besides `me`
    /// not gone for good, each with the slot that added it. Deleting stored
    /// files (§17.10) and forgetting kept records (§16.7) wait for each to
    /// write past what they free.
    pub fn writers(&self, me: DeviceId) -> coven_database::Writers {
        coven_database::Writers::new(
            self.state
                .devices
                .keys()
                .filter(|device| **device != me && self.gone_for_good(**device).is_none())
                .map(|device| (*device, self.added(*device)))
                .collect(),
        )
    }

    /// The first counted entry that stopped `device` for good, and how
    /// (§14.1): its removal or its member's, a reset registering another
    /// installation in its place, or its member's keys replaced or the
    /// member recovered, after it was added, by another of the member's
    /// devices or an admin's. The pair
    /// that replacement binds is one the device doesn't hold; the device
    /// that wrote it does. Another copy of an installation using its device
    /// id is never here: only that installation sees it (§19.3).
    pub fn gone_for_good(&self, device: DeviceId) -> Option<(Slot, DeviceStop)> {
        self.stops(device).next()
    }

    /// The first counted entry that removed `device` or its member, if one
    /// did: its slot, and how it removed the device.
    pub fn removal(&self, device: DeviceId) -> Option<(Slot, Removal)> {
        self.stops(device).find_map(|(slot, stop)| match stop {
            DeviceStop::Removed(removal) => Some((slot, removal)),
            DeviceStop::Replaced | DeviceStop::Copied | DeviceStop::MemberKeysReplaced => None,
        })
    }

    /// Every counted entry that stops `device` for good, oldest first: the
    /// first is where it went (`gone_for_good`), and each later one stops it
    /// again, as its member's removal after its own does.
    pub(crate) fn stops(
        &self,
        device: DeviceId,
    ) -> impl DoubleEndedIterator<Item = (Slot, DeviceStop)> + '_ {
        let registered =
            self.state.devices.get(&device).map(|value| value.member).zip(self.added(device));
        self.cutoffs.iter().filter_map(move |cutoff| {
            let (member, added) = registered?;
            let stop = match &cutoff.change {
                StoreChange::RemoveDevice { device: removed } if *removed == device => {
                    DeviceStop::Removed(Removal::Device)
                }
                StoreChange::RemoveMember { member: removed } if *removed == member => {
                    DeviceStop::Removed(Removal::Member)
                }
                StoreChange::AddDevice { replaces: Some(replaced), .. } if *replaced == device => {
                    DeviceStop::Replaced
                }
                StoreChange::ReplaceMemberKeys { member: replaced, .. }
                | StoreChange::RecoverMember { member: replaced, .. }
                    if *replaced == member
                        && cutoff.slot.get() > added
                        && cutoff.author != device =>
                {
                    DeviceStop::MemberKeysReplaced
                }
                _ => return None,
            };
            Some((cutoff.slot, stop))
        })
    }

    /// The invite shares that still hold their accounts: not ended, and
    /// made by a device not gone for good (§13.2, §14.2).
    pub(crate) fn open_invite_shares(&self) -> impl Iterator<Item = &InviteShare> {
        self.invite_shares
            .values()
            .filter(|share| !share.ended && self.gone_for_good(share.device).is_none())
    }

    /// The provider work that takes back what a lost owner device's shares
    /// may have granted after this device's own revocations: every account
    /// those shares named that nothing intends now (§20.9). Refused when
    /// `member`'s devices don't change sharing here (S3, or another account
    /// holds the store) or the device isn't gone for good, each as its own
    /// `CutOffRefusal`.
    pub fn cut_off_retakes(
        &self,
        member: MemberId,
        device: DeviceId,
    ) -> Result<Vec<coven_database::ProviderAccessChange>, SyncError> {
        let provider_account =
            matches!(self.store_access(), Some(MemberAccess::ProviderAccount(_)));
        if !provider_account {
            return Err(CutOffRefusal::NoAccountShared.into());
        }
        if !self.owns_storage(member) {
            return Err(CutOffRefusal::NotStoreOwner.into());
        }
        if self.gone_for_good(device).is_none() {
            return Err(CutOffRefusal::DeviceNotGone.into());
        }
        let accounts: BTreeSet<String> = self
            .invite_shares
            .values()
            .filter(|share| share.device == device)
            .map(|share| MemberAccess::normalized_account(&share.account))
            .filter(|account| !self.account_intended(account))
            .collect();
        accounts
            .iter()
            .map(|account| coven_sync_base::account_change::account_change(account, false, false))
            .collect()
    }

    /// Whether `account` is meant to be shared: an active member reaches
    /// storage through it, or an open invite share names it (§14.2).
    pub fn account_intended(&self, account: &str) -> bool {
        let access = MemberAccess::ProviderAccount(account.to_owned());
        self.state.members.values().any(|member| {
            !member.removed
                && member.access.as_ref().is_some_and(|held| held.same_credential(&access))
        }) || self
            .open_invite_shares()
            .any(|share| MemberAccess::same_account(&share.account, account))
    }

    /// Whether a device may still load the announced snapshot, given every boundary.
    pub fn usable(&self, announcement: &SnapshotAnnouncement) -> bool {
        self.usable_at(announcement, u64::MAX)
    }

    /// Whether the announced snapshot is usable under the boundaries set at or before slot number
    /// `through`.
    pub fn usable_at(&self, announcement: &SnapshotAnnouncement, through: u64) -> bool {
        let boundaries: Vec<_> = self
            .boundaries
            .iter()
            .filter(|boundary| {
                boundary.boundary.entry().get() <= through
                    && boundary.boundary.snapshot().audience == announcement.snapshot.audience
            })
            .collect();
        let selected = match announcement.purpose {
            Purpose::Ordinary => true,
            Purpose::Raise(version) => boundaries
                .iter()
                .rev()
                .find_map(|coverage| match &coverage.boundary {
                    coven_database::Boundary::SchemaChange(current) => {
                        Some(current.number == version && current.snapshot == announcement.snapshot)
                    }
                    _ => None,
                })
                .unwrap_or(false),
            Purpose::Reset => boundaries
                .iter()
                .rev()
                .find_map(|coverage| match &coverage.boundary {
                    coven_database::Boundary::Reset { snapshot, .. } => {
                        Some(snapshot == &announcement.snapshot)
                    }
                    _ => None,
                })
                .unwrap_or(false),
        };
        selected
            && boundaries.iter().all(|coverage| {
                coverage.boundary.entry().get() <= announcement.covers
                    || (announcement.purpose != Purpose::Ordinary
                        && coverage.boundary.snapshot() == &announcement.snapshot)
            })
    }

    /// Whether this device, `own` of `member`, deletes `uploader`'s stored
    /// files and snapshots: its own, and those of a device gone for good
    /// that is its member's. When the gone device's member has no device
    /// left that isn't gone, removed or not, every active admin's devices
    /// delete them instead: a store always keeps an admin (§10.1), and every
    /// member's provider access reaches the store's objects (§17.10).
    pub fn deletes_for(&self, own: DeviceId, member: MemberId, uploader: DeviceId) -> bool {
        if own == uploader {
            return true;
        }
        let Some(device) = self.state.devices.get(&uploader) else {
            return false;
        };
        if self.gone_for_good(uploader).is_none() {
            return false;
        }
        let member_left =
            self.state.devices.iter().any(|(id, value)| {
                value.member == device.member && self.gone_for_good(*id).is_none()
            });
        device.member == member || (!member_left && self.state.active_admin(&member))
    }

    /// The latest counted entry that stopped `device` for good (§14.1).
    pub fn latest_stop(&self, device: DeviceId) -> Option<Slot> {
        self.stops(device).next_back().map(|(slot, _)| slot)
    }

    /// Whether `member` belonged to `audience` at slot number `through`.
    pub fn belonged(&self, audience: &Audience, member: &MemberId, through: u64) -> bool {
        at(&self.members, member, through).is_some_and(|member| !member.removed)
            && match audience {
                Audience::Store => true,
                Audience::Circle(circle) => at(&self.circles, circle, through)
                    .is_some_and(|circle| circle.members.contains(member)),
            }
    }

    /// The key that must have signed the write with `header`, refused unless its author belonged to
    /// every part's audience.
    pub fn write_signer(
        &self,
        header: &coven_format::write_stream::WriteHeaderFrame,
    ) -> Result<SigningKey, Refusal> {
        let (member, signer) =
            self.owner(header.header.position.device, header.header.read_through)?;
        let through = header.header.read_through;
        if !header.parts.iter().all(|part| self.belonged(&part.audience, &member, through)) {
            return Err(Refusal::NotAuthorized);
        }
        Ok(signer)
    }

    /// The effect of `change` at `slot`, or why the entry doesn't count.
    pub fn validate(
        &self,
        header: &SlotHeader,
        slot: Slot,
        change: &StoreChange,
    ) -> Result<Option<AdminEffect>, OperationRejection> {
        if let StoreChange::RemoveMember { member } = change {
            if self.holds_store(*member) {
                return Err(OperationRejection::StoreOwner);
            }
        }
        // Set up storage applies once; the same author recording the same
        // credential again is satisfied (§10.3). Until it applies, no access
        // entry, admission or invite share can: `access_allowed` and
        // `holds_store` need the kind of access it records.
        if let StoreChange::SetUpStorage { access } = change {
            if let Some((member, set)) = &self.storage {
                return if *member == header.author && set.same_credential(access) {
                    Ok(None)
                } else {
                    Err(OperationRejection::NotAllowed)
                };
            }
        }
        let effect = effects::checked_change(
            &self.state,
            header,
            slot,
            change,
            &self.announcements,
            &self.boundaries,
        )?;
        match change {
            StoreChange::AdmitMember { member, access, .. }
            | StoreChange::SetAccess { member, access }
            | StoreChange::RecoverMember { member, access: Some(access), .. } => {
                self.access_allowed(*member, access)?
            }
            StoreChange::AddInviteShare { invite, account } => {
                if let Some(share) = self.invite_shares.get(invite) {
                    // Its device recording the same open share again is
                    // satisfied; any other use of the id is refused.
                    return if !share.ended
                        && share.device == header.device
                        && MemberAccess::same_account(&share.account, account)
                    {
                        Ok(None)
                    } else {
                        Err(OperationRejection::NotAllowed)
                    };
                }
                // Only the member whose account holds the store shares it
                // with accounts (§20.9).
                if !self.holds_store(header.author) {
                    return Err(OperationRejection::NotAllowed);
                }
            }
            StoreChange::EndInviteShare { invite } => match self.invite_shares.get(invite) {
                Some(share) if share.device == header.device => {
                    if share.ended {
                        return Ok(None);
                    }
                }
                _ => return Err(OperationRejection::NotAllowed),
            },
            _ => (),
        }
        Ok(effect)
    }

    /// Validate an admission: its entry, as `validate` does, and the boxes
    /// its clear prefix carries. The copies all go to the entry's member and
    /// new sealing key, name each store key introduced before the slot, and
    /// otherwise only keys introduced for circles the member reads before it;
    /// the own box goes to the same member and sealing key, for the circle and
    /// key the entry itself introduces (§13.2, format.md D6). The format keeps
    /// each key to one copy.
    pub fn validate_admission(
        &self,
        header: &SlotHeader,
        slot: Slot,
        change: &StoreChange,
        copies: &[CopyBox],
        own: Option<&CopyBox>,
    ) -> Result<Option<AdminEffect>, OperationRejection> {
        let effect = self.validate(header, slot, change)?;
        let (StoreChange::AdmitMember { member, keys, circle, .. }
        | StoreChange::RecoverMember { member, keys, circle, .. }) = change
        else {
            // A creation's circles are the creator's, with their copies among
            // `copies`, so its slot carries no own box.
            if own.is_some() {
                return Err(OperationRejection::NotAllowed);
            }
            return self.validate_creation(header, change, copies, effect);
        };
        let owned = own.is_some_and(|own| {
            own.routing.member == *member
                && own.routing.sealing == keys.sealing
                && own.routing.audience == Audience::Circle(circle.circle)
                && own.routing.key == circle.key
        });
        if !owned {
            return Err(OperationRejection::NotAllowed);
        }
        let introduced: BTreeSet<KeyId> = self
            .introductions
            .iter()
            .filter(|intro| intro.audience == Audience::Store)
            .map(|intro| intro.key)
            .collect();
        let copied: BTreeSet<KeyId> = copies
            .iter()
            .filter(|copy| copy.routing.audience == Audience::Store)
            .map(|copy| copy.routing.key)
            .collect();
        let routed = copies.iter().all(|copy| {
            let route = &copy.routing;
            route.member == *member
                && route.sealing == keys.sealing
                && match &route.audience {
                    Audience::Store => true,
                    audience => {
                        effects::belongs(&self.state, audience, member)
                            && self.commitment(audience, route.key).is_some()
                    }
                }
        });
        if !routed || copied != introduced {
            return Err(OperationRejection::NotAllowed);
        }
        Ok(effect)
    }

    /// Validate the copies a store's creation carries, after its entry: they
    /// all go to the creator at the sealing key the entry binds, and name
    /// exactly the keys the entry introduces: the store's first key and each
    /// of its circles' (§10.3, format.md D6).
    fn validate_creation(
        &self,
        header: &SlotHeader,
        change: &StoreChange,
        copies: &[CopyBox],
        effect: Option<AdminEffect>,
    ) -> Result<Option<AdminEffect>, OperationRejection> {
        let StoreChange::CreateStore { admin, .. } = change else {
            unreachable!("an admission's kind holds only an admit, recover or create-store change")
        };
        let introduced: BTreeSet<(Audience, KeyId)> =
            introductions(change).into_iter().map(|(audience, key, _)| (audience, key)).collect();
        let copied: BTreeSet<(Audience, KeyId)> =
            copies.iter().map(|copy| (copy.routing.audience.clone(), copy.routing.key)).collect();
        let routed = copies.iter().all(|copy| {
            copy.routing.member == header.author && copy.routing.sealing == admin.sealing
        });
        if !routed || copied != introduced || copies.len() != introduced.len() {
            return Err(OperationRejection::NotAllowed);
        }
        Ok(effect)
    }

    /// Install only the effect validated against this preceding state. Invalid
    /// admin attempts still consume their slot and retain their signed original.
    pub(crate) fn accept_admin(&mut self, slot: Slot, header: &SlotHeader, effect: &AdminEffect) {
        let bound = match &effect.change {
            StoreChange::CreateStore { admin, .. } => Some((header.author, *admin)),
            StoreChange::AdmitMember { member, keys, .. }
            | StoreChange::RecoverMember { member, keys, .. }
            | StoreChange::ReplaceMemberKeys { member, keys, .. } => Some((*member, *keys)),
            _ => None,
        };
        if let Some((member, keys)) = bound {
            self.bindings.push(Binding { member, keys, device: header.device });
        }
        match &effect.change {
            StoreChange::SetUpStorage { access } => {
                self.storage = Some((header.author, access.clone()));
            }
            StoreChange::AddInviteShare { invite, account } => {
                self.invite_shares.insert(
                    *invite,
                    InviteShare { device: header.device, account: account.clone(), ended: false },
                );
            }
            StoreChange::EndInviteShare { invite } => {
                if let Some(share) = self.invite_shares.get_mut(invite) {
                    share.ended = true;
                }
            }
            _ => (),
        }
        changed(&self.state.members, &effect.state.members, slot, &mut self.members);
        changed(&self.state.devices, &effect.state.devices, slot, &mut self.devices);
        changed(&self.state.circles, &effect.state.circles, slot, &mut self.circles);
        for (audience, key, hash) in introductions(&effect.change) {
            self.introductions.push(Introduction { slot, audience, key, hash });
        }
        if let Some(boundary) = &effect.boundary {
            let announcement = match &effect.change {
                StoreChange::RaiseSchema { announcement, .. }
                | StoreChange::Reset { announcement } => announcement,
                _ => unreachable!("an activation owns its boundary"),
            };
            self.boundaries.push(coven_database::BoundaryCoverage {
                boundary: boundary.clone(),
                included: self.announcements[announcement].covers,
            });
            self.activated.insert(*announcement);
        }
        if matches!(
            effect.change,
            StoreChange::RemoveDevice { .. }
                | StoreChange::RemoveMember { .. }
                | StoreChange::ReplaceMemberKeys { .. }
                | StoreChange::RecoverMember { .. }
                | StoreChange::AddDevice { replaces: Some(_), .. }
        ) {
            self.cutoffs.push(Cutoff {
                slot,
                author: header.device,
                change: effect.change.clone(),
            });
        }
        self.state = effect.state.clone();
    }

    /// The store's audience and every audience a key introduction names:
    /// those whose history and snapshots the store keeps.
    pub fn introduced_audiences(&self) -> BTreeSet<Audience> {
        self.introduced_through(u64::MAX)
    }

    /// [`Self::introduced_audiences`] as the slots through number `through` left them.
    pub fn introduced_through(&self, through: u64) -> BTreeSet<Audience> {
        std::iter::once(Audience::Store)
            .chain(
                self.introductions
                    .iter()
                    .filter(|intro| intro.slot.get() <= through)
                    .map(|intro| intro.audience.clone()),
            )
            .collect()
    }

    /// The hash the introductions of `key` for `audience` commit to, if they agree on one.
    pub fn commitment(&self, audience: &Audience, key: KeyId) -> Option<[u8; 32]> {
        let mut values = self
            .introductions
            .iter()
            .filter(|value| &value.audience == audience && value.key == key);
        let first = values.next()?.hash;
        values.all(|value| value.hash == first).then_some(first)
    }

    /// The circle an applied introduction names for `key`, with the key's
    /// commitment: none for a store key or a key with no single commitment.
    pub fn circle_commitment(&self, key: KeyId) -> Option<(CircleId, [u8; 32])> {
        let circle = self.introductions.iter().find_map(|value| match value.audience {
            Audience::Circle(circle) if value.key == key => Some(circle),
            _ => None,
        })?;
        Some((circle, self.commitment(&Audience::Circle(circle), key)?))
    }

    /// Whether `ring` holds `key` for `audience` with the committed hash.
    pub fn accepted(&self, ring: &StoreKeyring, audience: &Audience, key: KeyId) -> bool {
        self.commitment(audience, key).is_some_and(|hash| {
            coven_sync_base::write_seal::held(ring, audience, key).map(|held| held.hash())
                == Some(hash)
        })
    }

    /// Whether a copy of `key` went to a member or sealing key that `audience` no longer contains.
    pub fn exposed(&self, audience: &Audience, key: KeyId) -> bool {
        self.copies.iter().any(|copy| {
            let route = copy.route();
            &route.audience == audience
                && route.key == key
                && (!effects::belongs(&self.state, audience, &route.member)
                    || self
                        .state
                        .members
                        .get(&route.member)
                        .is_none_or(|member| member.keys.sealing != route.sealing))
        })
    }

    /// First attempts use the last introduced held key whose copies expose it
    /// to no excluded member or credential. A departed circle member can send
    /// its fixed old writes with the newest accepted key it still holds.
    pub fn sending_key(
        &self,
        ring: &StoreKeyring,
        member: MemberId,
        audience: &Audience,
    ) -> Result<KeyId, SyncError> {
        let belongs = effects::belongs(&self.state, audience, &member);
        if !belongs && *audience == Audience::Store {
            return Err(SyncError::Removed(Removal::Member));
        }
        self.introductions
            .iter()
            .rev()
            .find(|value| {
                &value.audience == audience
                    && self.accepted(ring, audience, value.key)
                    && (!belongs || !self.exposed(audience, value.key))
            })
            .map(|value| value.key)
            .ok_or_else(|| {
                match self.introductions.iter().rev().find(|value| &value.audience == audience) {
                    Some(value) => {
                        SyncError::KeyUnavailable { audience: audience.clone(), key: value.key }
                    }
                    None => SyncError::Rejected(OperationRejection::NotAllowed),
                }
            })
    }

    /// The announcements no rule reads any more (§16.8): each below the
    /// floor's first kept slot `first`, named by no applied raise or reset,
    /// not in `named` (the floor's and each journaled floor write's names),
    /// older than an ordinary announcement of its audience, and covering
    /// less than another of it.
    /// Acceptance and a raise or reset compare with the audience's greatest
    /// coverage, so every announcement at it stays, even one only matched by
    /// a newer one: a raise naming it can still apply
    /// (`Announcements.forgettable`, `answer_same`, `equal_coverage_kept`).
    pub fn forgettable(&self, first: Slot, named: &BTreeSet<Slot>) -> BTreeSet<Slot> {
        let mut greatest = BTreeMap::new();
        let mut ordinary = BTreeMap::new();
        for (slot, announcement) in &self.announcements {
            let audience = &announcement.snapshot.audience;
            let covers = greatest.entry(audience).or_insert(announcement.covers);
            *covers = announcement.covers.max(*covers);
            if announcement.purpose == coven_format::sequence::Purpose::Ordinary {
                ordinary.insert(audience, *slot);
            }
        }
        // A rebuild of a circle below the store starts from its announcement
        // (§16.6).
        let rebuilds = self.rebuild_announcements();
        self.announcements
            .range(..first)
            .filter(|(slot, announcement)| {
                let audience = &announcement.snapshot.audience;
                !self.activated.contains(slot)
                    && !rebuilds.contains(slot)
                    && !named.contains(slot)
                    && greatest[audience] > announcement.covers
                    && ordinary.get(audience).is_some_and(|newest| newest > slot)
            })
            .map(|(slot, _)| *slot)
            .collect()
    }

    /// What history holds of the raise snapshot `snapshot` whose signer
    /// attested (D7.5): the root its announcement signs, the version it
    /// raises to, the version its audience had reached by the snapshot's
    /// coverage, and whether an applied raise names the announcement. One id
    /// can be announced again, and the announcement an applied raise names is
    /// the one that counts.
    pub fn attesting_raise(
        &self,
        snapshot: &SnapshotId,
    ) -> Result<Option<coven_database::AttestingRaise>, coven_database::DbError> {
        let mut found = None;
        for (slot, announcement) in &self.announcements {
            let (Purpose::Raise(version), Some(root)) =
                (announcement.purpose, announcement.attests)
            else {
                continue;
            };
            if announcement.snapshot != *snapshot {
                continue;
            }
            let applied = self.activated.contains(slot);
            if applied || found.is_none() {
                found = Some((announcement, root, version, applied));
            }
        }
        let Some((announcement, root, version, applied)) = found else {
            return Ok(None);
        };
        let base = match snapshot.audience {
            Audience::Store => 0,
            Audience::Circle(circle) => {
                self.state
                    .circles
                    .get(&circle)
                    .ok_or(coven_database::DbError::Invariant {
                        what: "an accepted announcement's circle is in the state",
                    })?
                    .base
            }
        };
        let after = self
            .boundaries
            .iter()
            .filter(|coverage| coverage.boundary.entry().get() <= announcement.covers)
            .filter_map(|coverage| match &coverage.boundary {
                coven_database::Boundary::SchemaChange(raised)
                    if raised.snapshot.audience == snapshot.audience =>
                {
                    Some(raised.number)
                }
                _ => None,
            })
            .fold(base, u32::max);
        Ok(Some(coven_database::AttestingRaise { root, version, after, applied }))
    }

    /// Forget the announcements at `slots`, as their original slots go.
    pub fn forget(&mut self, slots: &BTreeSet<Slot>) {
        self.announcements.retain(|slot, _| !slots.contains(slot));
    }

    /// Metadata must remain publishable while a disclosed key is replaced.
    pub fn preparation_current(&self, announcement: &SnapshotAnnouncement) -> bool {
        self.announcements
            .values()
            .filter(|prior| prior.snapshot.audience == announcement.snapshot.audience)
            .all(|prior| prior.covers <= announcement.covers)
            && self
                .boundaries
                .iter()
                .filter(|prior| {
                    prior.boundary.snapshot().audience == announcement.snapshot.audience
                })
                .all(|prior| prior.boundary.entry().get() <= announcement.covers)
    }

    /// The newest accepted store key `ring` holds, which seals snapshot metadata.
    pub fn metadata_key(&self, ring: &StoreKeyring) -> Result<KeyId, SyncError> {
        self.introductions
            .iter()
            .rev()
            .find(|value| {
                value.audience == Audience::Store && self.accepted(ring, &value.audience, value.key)
            })
            .map(|value| value.key)
            .ok_or_else(|| SyncError::Rejected(OperationRejection::NotAllowed))
    }

    /// The routing of one copy of `key` to each current member of `audience`.
    pub fn routes(&self, audience: &Audience, key: KeyId) -> Vec<KeyCopyPrefix> {
        self.state
            .members
            .iter()
            .filter(|(member, _)| effects::belongs(&self.state, audience, member))
            .map(|(member, value)| KeyCopyPrefix {
                audience: audience.clone(),
                key,
                member: *member,
                sealing: value.keys.sealing,
            })
            .collect()
    }

    /// Whether a copy with `route`'s routing is in the sequence.
    pub fn has_copy(&self, route: &KeyCopyPrefix) -> bool {
        self.copies.iter().any(|copy| copy.route() == route)
    }

    /// Whether `author` should send the copy `route` describes: they and the
    /// recipient are still in its audience, the recipient's sealing key is
    /// still the one it names, and the sequence has no such copy (§12.1).
    pub fn copy_wanted(&self, route: &KeyCopyPrefix, author: MemberId) -> bool {
        effects::belongs(&self.state, &route.audience, &author)
            && effects::belongs(&self.state, &route.audience, &route.member)
            && self
                .state
                .members
                .get(&route.member)
                .is_some_and(|member| member.keys.sealing == route.sealing)
            && !self.has_copy(route)
    }

    /// The copies `me` owes (§12.1): for each audience `me` belongs to, each
    /// introduced key `ring` holds and accepts, to each current member whose
    /// current sealing key has no copy of it. Removed members get none.
    pub fn owed_copies(&self, ring: &StoreKeyring, me: MemberId) -> Vec<KeyCopyPrefix> {
        self.introductions
            .iter()
            .filter(|intro| {
                effects::belongs(&self.state, &intro.audience, &me)
                    && self.accepted(ring, &intro.audience, intro.key)
            })
            .flat_map(|intro| self.routes(&intro.audience, intro.key))
            .filter(|route| !self.has_copy(route))
            .collect()
    }

    /// The members other than `me` that hold `key` of `audience` now: current
    /// members with a copy of it in the sequence sealed to their current
    /// sealing key. A copy sealed to an older pair went to devices the
    /// replacement cut off, and a removed member's devices send nothing, so
    /// neither holds it (the model's `holders`). Members come in id order.
    pub fn key_holders(&self, audience: &Audience, key: KeyId, me: MemberId) -> Vec<KeyHolder> {
        self.state
            .members
            .iter()
            .filter(|(member, _)| **member != me && self.state.active_member(member).is_some())
            .filter(|(member, current)| {
                self.copies.iter().any(|copy| {
                    let route = copy.route();
                    route.audience == *audience
                        && route.key == key
                        && route.member == **member
                        && route.sealing == current.keys.sealing
                })
            })
            .map(|(member, _)| KeyHolder {
                member: *member,
                reads_audience: effects::belongs(&self.state, audience, member),
                devices: self
                    .state
                    .devices
                    .iter()
                    .filter(|(_, device)| device.member == *member && device.active())
                    .map(|(id, device)| NamedDevice { id: *id, name: device.name.clone() })
                    .collect(),
            })
            .collect()
    }

    /// Open addressed boxes tentatively; an introduction must supply a matching
    /// commitment before use. Other recipients' routing still records exposure.
    pub fn acquire(
        &self,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<bool, SyncError> {
        let mut changed = false;
        for saved in &self.copies {
            let route = saved.route();
            if !route.held_by(member) || self.accepted(ring, &route.audience, route.key) {
                continue;
            }
            let hash = self.commitment(&route.audience, route.key);
            if hash.is_none()
                && coven_sync_base::write_seal::held(ring, &route.audience, route.key).is_some()
            {
                continue;
            }
            let key = RoutedKey::open(saved, member)?;
            if let Some(hash) = hash {
                key.check_hash(&hash).map_err(|error| {
                    coven_sync_base::write_object::damaged(
                        &saved.path,
                        Refusal::WrongIdentity { cause: Some(std::sync::Arc::new(error)) },
                    )
                })?;
            }
            // The copy holds the key history committed to, so other bytes
            // held under its id conflict in this device's custody (E5).
            key.insert(ring)?;
            changed = true;
        }
        Ok(changed)
    }
}

/// The keys `change` introduces, in the order its slot's copies list them
/// (`(audience, key)`, format.md D9): a creation introduces the store's first
/// key and the first key of each circle it makes, the creator's private
/// circle's among them.
pub(crate) fn introductions(change: &StoreChange) -> Vec<(Audience, KeyId, [u8; 32])> {
    match change {
        StoreChange::AdmitMember { circle, .. } | StoreChange::RecoverMember { circle, .. } => {
            vec![(Audience::Circle(circle.circle), circle.key, circle.key_hash)]
        }
        StoreChange::CreateStore { key, key_hash, .. } => {
            let mut keys = vec![(Audience::Store, *key, *key_hash)];
            keys.extend(
                change.created_circles().map(|c| (Audience::Circle(c.circle), c.key, c.key_hash)),
            );
            keys
        }
        StoreChange::CreateCircle { circle, key, key_hash, .. } => {
            vec![(Audience::Circle(*circle), *key, *key_hash)]
        }
        StoreChange::RotateKey { audience, key, key_hash } => {
            vec![(audience.clone(), *key, *key_hash)]
        }
        StoreChange::RemoveCircleMember { circle, key, key_hash, .. } => {
            vec![(Audience::Circle(*circle), *key, *key_hash)]
        }
        _ => Vec::new(),
    }
}

#[path = "history_access.rs"]
mod access;
#[path = "history_consume.rs"]
mod consume;

#[cfg(test)]
#[path = "history_tests.rs"]
pub(crate) mod tests;
