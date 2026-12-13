//! The key scan: the first store keys of an installation whose custody
//! holds none, and the registration that follows its admission (§13), and
//! the circle key a stuck slot waits on (§5.4, §12.1).

use super::{next_slot, sequence_read::SlotStep, SequenceSync, Session};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::LoadStep;
use coven_format::{floor::OriginalSlot, sealed_slot::SlotObjectPrefix};
use coven_foundation::id_source::{CircleId, DeviceId, KeyId};
use coven_foundation::progress::ProgressReport;
use coven_merge::{Audience, Slot, SlotRange};
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::{object_input::ObjectInput, SyncError};
use coven_sync_objects::{floor_object, slot_object, snapshot_object::RoutedKey};

/// What storage supplied to a member that holds no store key yet.
pub(crate) enum Bootstrap {
    /// Copies routed to this member opened these keys. They stay tentative
    /// until the history introducing them authenticates.
    Keys(StoreKeyring),
    /// The sequence exists, but no copy for this member was found; reading
    /// it needs this key.
    Missing(KeyId),
    /// No copy this member's pair opens was found, but one for the member
    /// sealed to another pair was: its replacement's, which this pair can't
    /// follow (§12.3).
    Replaced,
    /// Neither a floor nor a first slot exists.
    Empty,
}

/// What the key scan reads of one slot.
struct ScannedSlot {
    prefix: SlotObjectPrefix,
    /// The slot's bytes, when one of its boxes is sealed to a pair this
    /// member holds.
    copy: Option<OriginalSlot>,
}

/// How far the scan for the circle key a stuck slot waits on got.
#[derive(Clone, Copy)]
pub(crate) struct StuckScan {
    /// The first slot the scan read: the one after the stop, or the floor's
    /// first kept slot once retention has deleted the stop.
    start: Slot,
    /// The circle key it waits on.
    key: KeyId,
    /// The next slot the scan reads.
    next: Slot,
}

/// How this member's binding stands in the applied history (§13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemberBinding {
    /// The member id is bound to this installation's pair, by `device`.
    Bound { device: DeviceId },
    /// The member id is absent from the applied history.
    Absent,
    /// The member id is bound to another pair.
    Replaced,
    /// The member was removed.
    Removed,
}

impl SequenceSync {
    /// Custody's keyring, or the store keys this member's own copies supply
    /// when custody holds none (§13.1). A new installation's keys enter
    /// custody with the slots that apply them. An installation that applied
    /// history before custody lost its keys reconstructs that history with
    /// the copies' keys; authenticating it admits them to custody (§12.1).
    pub(crate) async fn ring(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
    ) -> Result<StoreKeyring, SyncError> {
        self.ring_reporting(session, member, None).await
    }

    /// The keyring as `ring` finds it, reporting a scan for this member's
    /// copies to `progress`, when given, as loading's FindingKeys step
    /// (§13.4).
    async fn ring_reporting(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        progress: Option<&mut ProgressReport<LoadStep>>,
    ) -> Result<StoreKeyring, SyncError> {
        let mut ring = match self.keys.read()? {
            Some(ring) => ring,
            None => match self
                .bootstrap_keys(session, member, progress.map(KeyScan::new).as_mut())
                .await?
            {
                Bootstrap::Keys(ring) => ring,
                Bootstrap::Missing(key) => {
                    return Err(SyncError::KeyUnavailable { audience: Audience::Store, key })
                }
                Bootstrap::Replaced => {
                    return Err(SyncError::MemberKeysReplaced { member: member.member(), by: None })
                }
                Bootstrap::Empty => {
                    return Err(StorageFailure::NotFound
                        .with_source("the store has neither a floor nor a first slot")
                        .into())
                }
            },
        };
        self.restore_history(session, &mut ring, member).await?;
        Ok(ring)
    }

    /// An installation that applied history before it held keys, such as a
    /// join stopped while loading, reconstructs that history once keys open
    /// it, so the bindings it applied count again (§12.1, §13.2).
    pub(crate) async fn restore_history(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if session.locked {
            let originals = self.database.original_slots().await?;
            session.history = super::History::restore(&originals, self.store(), ring, member)?;
            self.keys.persist(ring)?;
            session.locked = false;
        }
        Ok(())
    }

    /// The store key that sealed this installation's newest applied original
    /// while custody holds no store key: syncing needs it unlocked first (§12.4).
    pub async fn missing_store_key(
        database: &coven_database::StoreDatabase,
        keys: &coven_crypto::custody::KeySession<StoreKeyring>,
    ) -> Result<Option<KeyId>, SyncError> {
        if keys.read()?.is_some() {
            return Ok(None);
        }
        let Some(newest) =
            database.original_slots().await?.into_iter().max_by_key(|original| original.slot)
        else {
            return Ok(None);
        };
        let length = coven_format::sealed_slot::SlotObjectPrefix::length(&newest.object)?;
        let prefix = coven_format::sealed_slot::SlotObjectPrefix::decode(
            newest.object.get(..length).ok_or(coven_format::Error::Truncated)?,
        )?;
        Ok(Some(prefix.key))
    }

    /// Open this member's store keys from their copies in storage, keep them
    /// in custody and read forward, without sending (§12.1, E5). Loading's
    /// steps go to `subscribe_progress` as they run (§13.4).
    pub async fn unlock(&self) -> Result<(), SyncError> {
        let mut session = self.session.lock().await;
        self.unlock_reporting(&mut session, ProgressReport::of(&self.progress, self.clock.clone()))
            .await
    }

    async fn unlock_reporting(
        &self,
        session: &mut Session,
        mut progress: ProgressReport<LoadStep>,
    ) -> Result<(), SyncError> {
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.ring_reporting(session, &member, Some(&mut progress)).await?;
        self.read_forward_reporting(session, &mut ring, &member, Some(&mut progress)).await?;
        self.keys.persist(&ring)?;
        Ok(())
    }

    /// The first load of a store a join published once it found its
    /// admission: read forward from nothing with the keys its copies opened,
    /// reporting loading's steps into `progress`, then stop for good if the
    /// history refused that admission (§13.2).
    pub async fn load_joined(
        &self,
        progress: tokio::sync::watch::Sender<
            Option<coven_foundation::progress::Progress<LoadStep>>,
        >,
    ) -> Result<(), SyncError> {
        let mut session = self.session.lock().await;
        self.unlock_reporting(&mut session, ProgressReport::new(progress, self.clock.clone()))
            .await?;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        self.check_admitted(&session, &member).await
    }

    /// Start the key scan after `slot`: a joiner's copies follow its invite.
    pub(crate) fn scan_after(&self, session: &mut Session, after: u64) -> Result<(), SyncError> {
        session.scanned = session.scanned.max(next_slot(after)?);
        Ok(())
    }

    /// The floor supplies copies and the first kept slot before keys are held.
    /// A miss rereads it, since retention may have passed the scan meanwhile.
    /// This applies nothing and advances no applied slot. A scan without keys
    /// keeps its position only on success; opened keys must remain discoverable
    /// until authenticated history retains them in custody. A scan that reads
    /// a slot reports to `scan`, when given, once it has found where the
    /// sequence ends (§13.4).
    pub(crate) async fn bootstrap_keys(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        mut scan: Option<&mut KeyScan<'_>>,
    ) -> Result<Bootstrap, SyncError> {
        let started = self.clock.elapsed();
        let mut floors = 0;
        let mut scanned = 0;
        let mut bytes = 0;
        let mut keys = Vec::new();
        let mut needed = None;
        let mut routed_past = false;
        let mut next = session.scanned;
        let mut missed = false;
        loop {
            let first = match floor_object::routed_keys(
                &self.database,
                self.storage.as_ref(),
                &ObjectPath::floor(self.store()),
                member,
            )
            .await?
            {
                Some(routing) => {
                    floors += 1;
                    needed = Some(routing.key);
                    keys.extend(routing.keys);
                    routed_past |= routing.routed_past;
                    routing.first
                }
                None => Slot::FIRST,
            };
            if keys.iter().any(|key| matches!(key, RoutedKey::Store(_)))
                || (missed && first <= next)
            {
                break;
            }
            next = next.max(first);
            let mut reads = super::SlotReads::new(self, SlotRange::new(next, u64::MAX));
            // The end of the sequence, found once this pass reads a slot.
            let mut located = None;
            while let Some(input) = reads.next().await? {
                scanned += 1;
                bytes += input.object().size;
                let read = self.scan_slot(input, next, member).await?;
                needed.get_or_insert(read.prefix.key);
                // A key-copy slot's box, or an admission's (D9).
                routed_past |= read.prefix.kind.boxes().any(|(_, copy)| {
                    copy.routing.member == member.member() && !copy.routing.held_by(member)
                });
                if let Some(original) = &read.copy {
                    keys.extend(
                        coven_sync_objects::snapshot_object::routed(
                            original,
                            self.store(),
                            member,
                        )?
                        .0,
                    );
                }
                if let Some(scan) = scan.as_deref_mut() {
                    let end = match located {
                        Some(end) => end,
                        None => *located.insert(self.locate_end(next.get()).await?),
                    };
                    scan.count(next.get(), end);
                }
                next = next_slot(next.get())?;
            }
            if keys.iter().any(|key| matches!(key, RoutedKey::Store(_))) {
                break;
            }
            missed = true;
        }
        let mut ring: Option<StoreKeyring> = None;
        let mut circles = Vec::new();
        for key in keys {
            match (key, &mut ring) {
                (RoutedKey::Store(key), None) => ring = Some(StoreKeyring::new(key)),
                (key @ RoutedKey::Store(_), Some(ring)) => key.insert(ring)?,
                (key @ RoutedKey::Circle(_), _) => circles.push(key),
            }
        }
        let result = match (ring, needed) {
            (Some(mut ring), _) => {
                for key in circles {
                    key.insert(&mut ring)?;
                }
                Bootstrap::Keys(ring)
            }
            (None, _) if routed_past => Bootstrap::Replaced,
            (None, Some(key)) => Bootstrap::Missing(key),
            (None, None) => Bootstrap::Empty,
        };
        if !matches!(result, Bootstrap::Keys(_)) {
            session.scanned = next;
        }
        tracing::info!(
            found = matches!(result, Bootstrap::Keys(_)),
            floors,
            scanned_slots = scanned,
            bytes,
            time = ?(self.clock.elapsed() - started),
            "read this member's store keys from their copies"
        );
        Ok(result)
    }

    /// Read what the key scan looks at in `slot`, whose bytes `input` holds:
    /// its clear prefix, and its whole bytes when a box in it, a key copy's
    /// or an admission's, is sealed to a pair this member holds (D9).
    async fn scan_slot(
        &self,
        input: ObjectInput,
        slot: Slot,
        member: &MemberIdentity,
    ) -> Result<ScannedSlot, SyncError> {
        let path = self.path(slot);
        let read = async {
            let prefix = slot_object::clear_prefix(input.local_bytes().await?, &path)?;
            let copy = if prefix.kind.boxes().any(|(_, copy)| copy.routing.held_by(member)) {
                let object = slot_object::read_exact(
                    &mut input.local_bytes().await?,
                    (input.object().size).min(coven_format::sequence::MAX_BOUNDED_SLOT as u64)
                        as usize,
                    &path,
                )?;
                Some(OriginalSlot { slot, object })
            } else {
                None
            };
            Ok::<_, SyncError>(ScannedSlot { prefix, copy })
        }
        .await;
        // The scan is done with the slot's bytes, read or refused: they stay
        // for the reader that applies the slot, but count against the input
        // budget only as bytes it may evict (§21.1).
        input.release().await?;
        read
    }

    /// Scan the slots from `start` for a copy of `circle`'s key `key`, sealed
    /// to this member's pair, which a stuck slot waits on: from the slot
    /// after the stop, or from the floor's first kept slot once retention has
    /// deleted it. A copy found comes with the slot that carries it.
    /// Reading in order never reaches a copy in a later slot, so this scan is
    /// what ends the wait. `hash` is the key's applied commitment: the copy's
    /// key is checked against it, so the key it gives is accepted at once
    /// (§5.4, §12.1).
    ///
    /// The scan reads each slot's clear prefix and applies nothing. It goes
    /// on from where an earlier scan for the same stop and key got, since
    /// slots never change. At a slot whose prefix is damaged, or whose copy of
    /// the key doesn't open or match, it stops without reading past it, and
    /// the next scan starts there. A failed read fails it.
    pub(crate) async fn scan_for_stuck_key(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        start: Slot,
        circle: CircleId,
        key: KeyId,
        hash: &[u8; 32],
    ) -> Result<Option<(Slot, RoutedKey)>, SyncError> {
        let started = self.clock.elapsed();
        let from = match session.stuck_scan {
            Some(scan) if scan.start == start && scan.key == key => scan.next,
            _ => start,
        };
        let mut next = from;
        let mut reads = super::SlotReads::new(self, SlotRange::new(next, u64::MAX));
        let found = loop {
            let opened = async {
                let Some(input) = reads.next().await? else {
                    return Ok(None);
                };
                let read = self.scan_slot(input, next, member).await?;
                let wanted = read.prefix.kind.boxes().any(|(_, copy)| {
                    copy.routing.audience == Audience::Circle(circle) && copy.routing.key == key
                });
                let opened = match read.copy.filter(|_| wanted) {
                    Some(original) => coven_sync_objects::snapshot_object::routed(
                        &original,
                        self.store(),
                        member,
                    )?
                    .0
                    .into_iter()
                    .find(|opened| {
                        matches!(opened, RoutedKey::Circle(found)
                                    if found.circle() == circle && found.id() == key)
                    }),
                    None => None,
                };
                if let Some(opened) = &opened {
                    opened.check_hash(hash).map_err(|error| {
                        coven_sync_base::write_object::damaged(
                            &self.path(next),
                            coven_sync_base::Refusal::WrongIdentity {
                                cause: Some(std::sync::Arc::new(error)),
                            },
                        )
                    })?;
                }
                Ok::<_, SyncError>(Some(opened))
            }
            .await;
            match opened {
                // The end of the sequence.
                Ok(None) => break None,
                Ok(Some(opened)) => {
                    let at = next;
                    next = next_slot(next.get())?;
                    if let Some(opened) = opened {
                        break Some((at, opened));
                    }
                }
                Err(error @ SyncError::Damaged(_)) => {
                    tracing::warn!(
                        slot = next.get(),
                        "the scan for a stuck slot's circle key stops at a damaged slot: {error}"
                    );
                    break None;
                }
                Err(error) => {
                    session.stuck_scan = Some(StuckScan { start, key, next });
                    return Err(error);
                }
            }
        };
        session.stuck_scan = Some(StuckScan { start, key, next });
        tracing::info!(
            start = start.get(),
            found = found.is_some(),
            scanned_slots = next.get() - from.get(),
            time = ?(self.clock.elapsed() - started),
            "scanned ahead for the circle key a stuck slot needs"
        );
        Ok(found)
    }

    /// This member's binding in the applied history.
    pub(crate) fn admission(&self, session: &Session, member: &MemberIdentity) -> MemberBinding {
        let keys = member.keys().public_keys();
        match session.history.state.members.get(&member.member()) {
            None => MemberBinding::Absent,
            Some(current) if current.removed => MemberBinding::Removed,
            Some(current) if current.keys != keys => MemberBinding::Replaced,
            Some(_) => match session
                .history
                .bindings
                .iter()
                .rev()
                .find(|binding| binding.member == member.member() && binding.keys == keys)
            {
                Some(binding) => MemberBinding::Bound { device: binding.device },
                None => MemberBinding::Replaced,
            },
        }
    }
}

/// Loading's FindingKeys step across one operation's scans for this
/// member's copies: a join's check may scan twice, and the second scan
/// continues the first's count (§13.4).
pub(crate) struct KeyScan<'a> {
    progress: &'a mut ProgressReport<LoadStep>,
    step: Option<SlotStep>,
}

impl<'a> KeyScan<'a> {
    /// Report the scans into `progress`.
    pub(crate) fn new(progress: &'a mut ProgressReport<LoadStep>) -> Self {
        Self { progress, step: None }
    }

    /// Slot `at` is read, and the sequence is known to reach `end`. The step
    /// begins at the first slot a scan reads.
    fn count(&mut self, at: u64, end: u64) {
        self.step.get_or_insert_with(|| SlotStep::new(LoadStep::FindingKeys, at - 1)).count(
            self.progress,
            at,
            end,
        );
    }
}

impl SequenceSync {
    /// Fail as `restorable` does once the applied history has replaced or
    /// removed the pair this installation holds after binding it, as for a
    /// device restoring from an old code (§13.1). A pair the history never
    /// bound, such as a joiner's before its admission applies, has left
    /// nothing.
    pub(crate) fn check_left(
        &self,
        session: &Session,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        match self.admission(session, member) {
            admission @ (MemberBinding::Replaced | MemberBinding::Removed)
                if self.pair_bound(session, member) =>
            {
                restorable(admission, member, &session.history.state)
            }
            _ => Ok(()),
        }
    }
}

/// Check a restored member's pair before it can register: an old restore
/// code cannot bind its keys back (§13.1).
pub(crate) fn restorable(
    admission: MemberBinding,
    member: &MemberIdentity,
    state: &coven_database::StoreState,
) -> Result<(), SyncError> {
    match admission {
        MemberBinding::Bound { .. } => Ok(()),
        MemberBinding::Removed => Err(SyncError::Removed(coven_database::Removal::Member)),
        MemberBinding::Replaced => Err(SyncError::keys_replaced(state, member.member())),
        MemberBinding::Absent => {
            Err(SyncError::Rejected(coven_sync_base::OperationRejection::TargetGone(
                coven_sync_base::EntryTarget::Member(member.member()),
            )))
        }
    }
}

#[cfg(test)]
#[path = "sequence_bootstrap_tests.rs"]
mod tests;
