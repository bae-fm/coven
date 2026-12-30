//! Snapshot requests follow the sealed slots a new device would replay, and
//! missing retention coverage.
use crate::Retention;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_format::sequence::Purpose;
use coven_merge::Slot;
use coven_sync_base::{object_input::ObjectInput, SyncError};
use coven_sync_history::{next_slot, Session};
use coven_sync_operations::{Request, SequenceOperation, SnapshotRequest};
use std::collections::BTreeSet;

/// The sealed slot bytes that request an audience's first snapshot (§16.2).
const FIRST_SNAPSHOT_BYTES: u64 = 1024 * 1024;
/// k, in percent: after a snapshot of S bytes, the next is requested once
/// the sealed slot bytes since it reach k × S (§16.2). It trades upload work
/// against restore work at every library size: snapshots cost 1/k of what is
/// written, and a new device replays about k × S of slots at most after
/// loading one. Replaying a byte of slots costs several times what installing
/// a byte of snapshot does, so k is well below 1. At 17, snapshot uploads are
/// about 6 times the bytes of the changes.
pub(crate) const SNAPSHOT_GAP_PERCENT: u64 = 17;

impl Retention {
    /// Request the snapshots the store lacks, as a pass does.
    pub async fn request_snapshots(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if !session.history().state.devices.get(&self.device).is_some_and(|device| device.active())
        {
            return Ok(());
        }
        let pending: BTreeSet<_> = self
            .database
            .operations()
            .await?
            .into_iter()
            .filter(|record| record.kind == operation_kind::SEQUENCE)
            .map(|record| serde_json::from_slice::<SequenceOperation>(&record.data))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter_map(|work| match work.request {
                Request::Snapshot(request) => Some(request.audience),
                _ => None,
            })
            .collect();
        // An audience this device has yet to raise gets no ordinary snapshot: it
        // would carry this device's newer schema version before the history
        // holds it (§16.2, §16.3). A raise capture marks an audience while
        // this device's own raise of it waits. The capture stays when another
        // device's raise brings the audience to this device's newest breaking
        // migration, if an addition moved the capture past that version
        // (§18.5). The breaking version finds an audience below it that has no
        // capture, such as a circle that waits for its rebuild.
        let waiting: BTreeSet<_> = self
            .database
            .raise_captures()
            .await?
            .into_iter()
            .map(|capture| capture.audience)
            .collect();
        let breaking = self.database.breaking_version().await?;
        for audience in session.history().state.readable_audiences(&member.member()) {
            if pending.contains(&audience)
                || waiting.contains(&audience)
                || session.history().state.reached(&audience) < breaking
            {
                continue;
            }
            let previous = session.history().announcements.iter().rev().find(|(_, snapshot)| {
                snapshot.snapshot.audience == audience && session.history().usable(snapshot)
            });
            // A circle with no part and no snapshot has an empty body and
            // needs none: no floor names it (§16.4).
            if previous.is_none()
                && audience != coven_merge::Audience::Store
                && !self.database.audience_holds_parts(audience.clone()).await?
            {
                continue;
            }
            // After the first, a snapshot follows k times as many bytes of
            // slots as the last one holds, at any size.
            let (covers, announced, threshold) = match previous {
                Some((slot, snapshot)) => {
                    let path = coven_sync_objects::snapshot_object::path(
                        self.history.store(),
                        &snapshot.snapshot,
                    )?;
                    (
                        snapshot.covers,
                        Some(*slot),
                        self.operations
                            .immutable_metadata(&path)
                            .await?
                            .size
                            .saturating_mul(SNAPSHOT_GAP_PERCENT)
                            / 100,
                    )
                }
                None => (0, None, FIRST_SNAPSHOT_BYTES),
            };
            let growth =
                self.database.snapshot_slot_bytes(audience.clone(), covers, announced).await?;
            let next = next_slot(covers)?
                .max(session.floor().map_or(Slot::FIRST, |floor| floor.header.first));
            // History older than grace also asks for coverage, so retention can
            // delete it even where the slots never reach the threshold: a
            // store of few small writes may stay below it.
            // Age comes from the exact slot observation already made by reading
            // or claiming it. An idle pass never probes metadata to find work.
            let aged = if next.get() <= session.through() {
                match ObjectInput::retained(&self.database, &self.history.path(next)).await? {
                    Some(input) => self.past_grace(input.object()),
                    None => false,
                }
            } else {
                false
            };
            if growth >= threshold || aged {
                let snapshot =
                    Request::Snapshot(SnapshotRequest { audience, purpose: Purpose::Ordinary });
                self.operations
                    .start_in_pass(session, ring, member, snapshot, operation_kind::COVEN)
                    .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sequence_snapshots_tests.rs"]
mod tests;
