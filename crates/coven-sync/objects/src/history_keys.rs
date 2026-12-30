//! The audience keys history records: which key is accepted, exposed or sends,
//! and who holds or is owed a copy of it (§12).

use super::History;
use crate::snapshot_object::RoutedKey;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::Removal;
use coven_format::sealed_key::KeyCopyPrefix;
use coven_foundation::id_source::{CircleId, KeyId, MemberId};
use coven_merge::Audience;
use coven_sync_base::{effects, KeyHolder, NamedDevice, OperationRejection, Refusal, SyncError};

impl History {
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

    /// The one key of an ordinary store snapshot: its body has it, and so do
    /// its announcement's slot and a floor that names it, whose copies a new
    /// device finds (§16.4). While a removed member or a replaced credential has
    /// the newest store key, no key serves all three, and the next replacement
    /// brings one.
    pub fn store_snapshot_key(
        &self,
        ring: &StoreKeyring,
        member: MemberId,
    ) -> Result<KeyId, SyncError> {
        let sending = self.sending_key(ring, member, &Audience::Store)?;
        let newest = self.metadata_key(ring)?;
        if sending == newest {
            Ok(newest)
        } else {
            Err(SyncError::KeyUnavailable { audience: Audience::Store, key: newest })
        }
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

#[cfg(test)]
#[path = "history_keys_tests.rs"]
mod tests;
