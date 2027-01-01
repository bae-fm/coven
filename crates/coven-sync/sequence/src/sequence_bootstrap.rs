//! The key scan: the first store keys of an installation whose custody
//! holds none, and the registration that follows its admission (§13), and
//! the circle key a stuck slot waits on (§5.4, §12.1).

use crate::{sequence_facet::sequence_read::SlotStep, Sequence};
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{LoadStep, Removal, StoreState};
use coven_sync_history::{next_slot, CopyScan, Session};

use coven_foundation::id_source::{DeviceId, KeyId};
use coven_foundation::progress::ProgressReport;
use coven_merge::{Audience, Slot, SlotRange};
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::SyncError;
use coven_sync_objects::{
    floor_object::{self, FloorRouting},
    snapshot_object::RoutedKey,
};

/// What a scan for this member's copies read.
struct Scanned {
    /// The keys the copies opened, while they include a store key.
    ring: Option<StoreKeyring>,
    /// The newest floor read, if storage has one. Its keys are in `ring`.
    floor: Option<FloorRouting>,
    /// What a later scan goes on from.
    kept: CopyScan,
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
            None => {
                self.bootstrap_keys(session, member, progress.map(KeyScan::new).as_mut()).await?
            }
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
            let kept = self.database.kept_slots().await?;
            let history = coven_sync_objects::history::History::restore(
                &kept,
                self.history.store(),
                ring,
                member,
            )?;
            self.keys.persist(ring)?;
            self.history.unlocked(session, history);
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
            database.kept_slots().await?.into_iter().max_by_key(|kept| kept.original().slot)
        else {
            return Ok(None);
        };
        let length =
            coven_format::sealed_slot::SlotObjectPrefix::length(&newest.original().object)?;
        let prefix = coven_format::sealed_slot::SlotObjectPrefix::decode(
            newest.original().object.get(..length).ok_or(coven_format::Error::Truncated)?,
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

    /// `unlock`, then stop for good if the history refused this device's
    /// admission (§13.2). A storage setup reads so: its store may be a joined
    /// one that no pass has checked.
    pub async fn unlock_admitted(&self) -> Result<(), SyncError> {
        let mut session = self.history.lock().await;
        let progress = ProgressReport::of(&self.progress, self.clock.clone());
        self.unlock_reporting(&mut session, progress).await?;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        self.history.check_admitted(&session, &member).await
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
        let Scanned { ring, kept, .. } = self.scan_copies(session, member, Some(scan)).await?;
        if ring.is_none() {
            session.keep_copy_scan(kept);
        }
        Ok(ring)
    }

    /// The store keys a restore or an unlock opens from this member's copies,
    /// the floor's sealing key among them once there is a floor, or why the
    /// call can't go on (§13.1 step 2). The state this installation applied
    /// answers an old pair before the scan looks for any key. A scan that
    /// fails keeps what it read.
    async fn bootstrap_keys(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        scan: Option<&mut KeyScan<'_>>,
    ) -> Result<StoreKeyring, SyncError> {
        let state = self.database.store_state().await?;
        check_applied_pair(&state, member)?;
        let Scanned { ring, floor, kept } = self.scan_copies(session, member, scan).await?;
        let opened = ring.is_some();
        if let Some(ring) = ring {
            if floor.as_ref().is_none_or(|floor| ring.store_key(floor.key).is_ok()) {
                return Ok(ring);
            }
        }
        let replaced = SyncError::MemberKeysReplaced { member: member.member(), by: None };
        let lacks = |key| SyncError::KeyUnavailable { audience: Audience::Store, key };
        let error = match &floor {
            Some(floor) => {
                // Each member in the store has a copy of the floor's key, in
                // the floor or in a kept slot (§16.4).
                let named = [&floor.naming, &kept.naming]
                    .iter()
                    .any(|naming| naming.store_keys.contains(&floor.key));
                if !named
                    && state.members.contains_key(&member.member())
                    && kept.next.get() > session.through()
                {
                    SyncError::Removed(Removal::Member)
                // A copy for another pair is the replacement's, which this
                // pair can't follow (§12.3).
                } else if named || !opened && (floor.naming.other_pair || kept.naming.other_pair) {
                    replaced
                } else {
                    lacks(floor.key)
                }
            }
            None if kept.naming.other_pair => replaced,
            None => match kept.sealed_with {
                // The sequence exists, but no copy for this member was found.
                Some(key) => lacks(key),
                None => StorageFailure::NotFound
                    .with_source("the store has neither a floor nor a first slot")
                    .into(),
            },
        };
        session.keep_copy_scan(kept);
        Err(error)
    }

    /// Scan for this member's copies until they open the floor's sealing key,
    /// or with no floor some store key: a kept slot may carry a copy of an
    /// older key, which opens nothing the floor seals. The keys stay
    /// tentative until the history introducing them authenticates.
    ///
    /// The floor supplies copies and the first kept slot before keys are held.
    /// A miss rereads it, since retention may have passed the scan meanwhile,
    /// and a miss a fresh floor doesn't move past is the end of the sequence.
    /// This applies nothing and advances no applied slot. A scan goes on from
    /// what the session kept, and keeps nothing itself: a caller that goes on
    /// without the keys keeps what it read, while opened keys must remain
    /// discoverable until authenticated history retains them in custody. A
    /// scan that reads a slot reports to `scan`, when given, once it has found
    /// where the sequence ends (§13.4).
    async fn scan_copies(
        &self,
        session: &mut Session,
        member: &MemberIdentity,
        mut scan: Option<&mut KeyScan<'_>>,
    ) -> Result<Scanned, SyncError> {
        let started = self.clock.elapsed();
        let mut floors = 0;
        let mut scanned = 0;
        let mut bytes = 0;
        let mut keys = Vec::new();
        let mut kept = session.copy_scan().clone();
        let mut missed = false;
        let floor = loop {
            let mut floor = floor_object::routed_keys(
                &self.database,
                self.storage.as_ref(),
                &ObjectPath::floor(self.history.store()),
                member,
            )
            .await?;
            let first = match &mut floor {
                Some(routing) => {
                    floors += 1;
                    kept.sealed_with = Some(routing.key);
                    keys.append(&mut routing.keys);
                    routing.first
                }
                None => Slot::FIRST,
            };
            if opens_sought_key(floor.as_ref(), keys.iter().chain(&kept.opened))
                || (missed && first <= kept.next)
            {
                break floor;
            }
            kept.next = kept.next.max(first);
            let mut reads = coven_sync_history::SlotReads::new(
                &self.history,
                SlotRange::new(kept.next, u64::MAX),
            );
            // The end of the sequence, found once this pass reads a slot.
            let mut located = None;
            while let Some(input) = reads.next().await? {
                scanned += 1;
                bytes += input.object().size;
                let read = self.history.scan_slot(input, kept.next, member).await?;
                kept.sealed_with.get_or_insert(read.prefix.key);
                // A key-copy slot's box, or an admission's (D9).
                for (_, copy) in read.prefix.kind.boxes() {
                    kept.naming.note(&copy.routing, member);
                }
                if let Some(original) = &read.copy {
                    let routed = coven_sync_objects::snapshot_object::routed(
                        original,
                        self.history.store(),
                        member,
                    )?;
                    kept.opened.extend(routed.keys);
                }
                if let Some(scan) = scan.as_deref_mut() {
                    let end = match located {
                        Some(end) => end,
                        None => *located.insert(self.locate_end(kept.next.get()).await?),
                    };
                    scan.count(kept.next.get(), end);
                }
                kept.next = next_slot(kept.next.get())?;
            }
            if opens_sought_key(floor.as_ref(), keys.iter().chain(&kept.opened)) {
                break floor;
            }
            missed = true;
        };
        let found = opens_sought_key(floor.as_ref(), keys.iter().chain(&kept.opened));
        let mut ring: Option<StoreKeyring> = None;
        let mut circles = Vec::new();
        for key in keys.into_iter().chain(kept.opened.iter().cloned()) {
            match (key, &mut ring) {
                (RoutedKey::Store(key), None) => ring = Some(StoreKeyring::new(key)),
                (key @ RoutedKey::Store(_), Some(ring)) => key.insert(ring)?,
                (key @ RoutedKey::Circle(_), _) => circles.push(key),
            }
        }
        if let Some(ring) = &mut ring {
            for key in circles {
                key.insert(ring)?;
            }
        }
        tracing::info!(
            found,
            opened_a_store_key = ring.is_some(),
            floors,
            scanned_slots = scanned,
            bytes,
            time = ?(self.clock.elapsed() - started),
            "read this member's store keys from their copies"
        );
        Ok(Scanned { ring, floor, kept })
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

/// Whether `keys` include what a scan looks for: the floor's sealing key, or
/// with no floor some store key (§13.1).
fn opens_sought_key<'a>(
    floor: Option<&FloorRouting>,
    keys: impl IntoIterator<Item = &'a RoutedKey>,
) -> bool {
    keys.into_iter().any(|key| match key {
        RoutedKey::Store(key) => floor.is_none_or(|floor| key.id() == floor.key),
        RoutedKey::Circle(_) => false,
    })
}

/// Fail an old pair from the state this installation applied, before it looks
/// for a store key: the pair may open no key that loading those slots again
/// needs, and past a floor no key at all (§13.1 step 2). A pair the state
/// never bound can be newer than what is applied. A removed member's old pair
/// fails as removed, as after loading.
fn check_applied_pair(state: &StoreState, member: &MemberIdentity) -> Result<(), SyncError> {
    let Some(applied) = state.members.get(&member.member()) else {
        return Ok(());
    };
    if member.signs_or_installs(&applied.keys)
        || !state.bound_keys.contains(&member.keys().public_keys())
    {
        return Ok(());
    }
    let admission = match applied.removed {
        true => MemberBinding::Removed,
        false => MemberBinding::Replaced,
    };
    restorable(admission, member, state)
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
