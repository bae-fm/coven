//! The key scan: the first store keys of an installation whose custody
//! holds none, and the registration that follows its admission (§13), and
//! the circle key a stuck slot waits on (§5.4, §12.1).

use crate::{sequence_facet::sequence_read::SlotStep, Sequence};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::LoadStep;
use coven_sync_history::{next_slot, Session};

use coven_foundation::id_source::{DeviceId, KeyId};
use coven_foundation::progress::ProgressReport;
use coven_merge::{Audience, Slot, SlotRange};
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::SyncError;
use coven_sync_objects::{floor_object, snapshot_object::RoutedKey};

/// What a restore or an unlock read from storage while it holds no store key.
enum Bootstrap {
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

/// What one scan for this member's copies read.
struct CopyScan {
    /// The keyring, once copies this member's pair opens include a store key.
    ring: Option<StoreKeyring>,
    /// The sealing key of the floor, or else of the first slot read.
    sealed_with: Option<KeyId>,
    /// A copy names this member but a pair this installation doesn't hold.
    routed_past: bool,
}

/// How this member's binding stands in the applied history (§13).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberBinding {
    /// The member id is bound to this installation's pair.
    Bound {
        /// The device whose slot bound it.
        device: DeviceId,
    },
    /// The member id is absent from the applied history.
    Absent,
    /// The member id is bound to another pair.
    Replaced,
    /// The member was removed.
    Removed,
}

impl Sequence {
    /// Custody's keyring, or the store keys this member's own copies supply
    /// when custody holds none (§13.1). A new installation's keys enter
    /// custody with the slots that apply them. An installation that applied
    /// history before custody lost its keys reconstructs that history with
    /// the copies' keys; authenticating it admits them to custody (§12.1).
    pub async fn ring(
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
        if session.locked() {
            let originals = self.database.original_slots().await?;
            let history = coven_sync_objects::history::History::restore(
                &originals,
                self.history.store(),
                ring,
                member,
            )?;
            self.keys.persist(ring)?;
            session.unlocked(history);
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
        let mut session = self.history.lock().await;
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
        let mut session = self.history.lock().await;
        self.unlock_reporting(&mut session, ProgressReport::new(progress, self.clock.clone()))
            .await?;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        self.history.check_admitted(&session, &member).await
    }

    /// Start the key scan after `slot`: a joiner's copies follow its invite.
    pub fn scan_after(&self, session: &mut Session, after: u64) -> Result<(), SyncError> {
        session.scan_from(next_slot(after)?);
        Ok(())
    }

    /// The store keys this request's pair opens from its own copies, `None`
    /// while it opens none. A joiner learns nothing else from the scan: a
    /// copy sealed to another pair of its member may be for an earlier pair
    /// or a later one, so it says nothing about the request (§13.2).
    pub async fn join_keys(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        scan: &mut KeyScan<'_>,
    ) -> Result<Option<StoreKeyring>, SyncError> {
        Ok(self.scan_copies(session, member, Some(scan)).await?.ring)
    }

    /// The store keys a restore or an unlock opens from this member's copies.
    /// History may have bound its pair before, so with no key, a copy for the
    /// member sealed to another pair is its replacement (§13.1 step 2).
    async fn bootstrap_keys(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        scan: Option<&mut KeyScan<'_>>,
    ) -> Result<Bootstrap, SyncError> {
        let read = self.scan_copies(session, member, scan).await?;
        Ok(match (read.ring, read.sealed_with) {
            (Some(ring), _) => Bootstrap::Keys(ring),
            (None, _) if read.routed_past => Bootstrap::Replaced,
            (None, Some(key)) => Bootstrap::Missing(key),
            (None, None) => Bootstrap::Empty,
        })
    }

    /// The floor supplies copies and the first kept slot before keys are held.
    /// A miss rereads it, since retention may have passed the scan meanwhile.
    /// This applies nothing and advances no applied slot. A scan without keys
    /// keeps its position only on success; opened keys must remain discoverable
    /// until authenticated history retains them in custody. A scan that reads
    /// a slot reports to `scan`, when given, once it has found where the
    /// sequence ends (§13.4).
    async fn scan_copies(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        mut scan: Option<&mut KeyScan<'_>>,
    ) -> Result<CopyScan, SyncError> {
        let started = self.clock.elapsed();
        let mut floors = 0;
        let mut scanned = 0;
        let mut bytes = 0;
        let mut keys = Vec::new();
        let mut sealed_with = None;
        let mut routed_past = false;
        let mut next = session.scanned();
        let mut missed = false;
        loop {
            let first = match floor_object::routed_keys(
                &self.database,
                self.storage.as_ref(),
                &ObjectPath::floor(self.history.store()),
                member,
            )
            .await?
            {
                Some(routing) => {
                    floors += 1;
                    sealed_with = Some(routing.key);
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
            let mut reads =
                coven_sync_history::SlotReads::new(&self.history, SlotRange::new(next, u64::MAX));
            // The end of the sequence, found once this pass reads a slot.
            let mut located = None;
            while let Some(input) = reads.next().await? {
                scanned += 1;
                bytes += input.object().size;
                let read = self.history.scan_slot(input, next, member).await?;
                sealed_with.get_or_insert(read.prefix.key);
                // A key-copy slot's box, or an admission's (D9).
                routed_past |= read.prefix.kind.boxes().any(|(_, copy)| {
                    copy.routing.member == member.member() && !copy.routing.held_by(member)
                });
                if let Some(original) = &read.copy {
                    keys.extend(
                        coven_sync_objects::snapshot_object::routed(
                            original,
                            self.history.store(),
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
        match &mut ring {
            Some(ring) => {
                for key in circles {
                    key.insert(ring)?;
                }
            }
            None => session.scanned_to(next),
        }
        tracing::info!(
            found = ring.is_some(),
            floors,
            scanned_slots = scanned,
            bytes,
            time = ?(self.clock.elapsed() - started),
            "read this member's store keys from their copies"
        );
        Ok(CopyScan { ring, sealed_with, routed_past })
    }

    /// This member's binding in the applied history.
    pub fn admission(&self, session: &Session, member: &MemberIdentity) -> MemberBinding {
        let keys = member.keys().public_keys();
        match session.history().state.members.get(&member.member()) {
            None => MemberBinding::Absent,
            Some(current) if current.removed => MemberBinding::Removed,
            Some(current) if current.keys != keys => MemberBinding::Replaced,
            Some(_) => match session
                .history()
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
pub struct KeyScan<'a> {
    progress: &'a mut ProgressReport<LoadStep>,
    step: Option<SlotStep>,
}

impl<'a> KeyScan<'a> {
    /// Report the scans into `progress`.
    pub fn new(progress: &'a mut ProgressReport<LoadStep>) -> Self {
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

impl Sequence {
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
                if self.history.pair_bound(session, member) =>
            {
                restorable(admission, member, &session.history().state)
            }
            _ => Ok(()),
        }
    }
}

/// Check a restored member's pair before it can register: an old restore
/// code cannot bind its keys back (§13.1).
pub fn restorable(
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
