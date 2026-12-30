//! An explicit reload retains its selected bodies and common target (§16.5, E6).
use crate::Sequence;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_database::{NewOperation, OperationRecord};
use coven_format::sequence::SnapshotAnnouncement;
use coven_merge::{Audience, Slot};
use coven_sync_base::SyncError;
use coven_sync_history::{release, Installed, OperationState, ReloadInputs, ReloadStart, Session};
use coven_sync_objects::history::History;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
enum ReloadWork {
    Loading { target: u64, selections: Vec<Selection> },
    Installed,
}

#[derive(Serialize, Deserialize)]
enum Selection {
    Stored(#[serde(with = "announcement")] (Slot, SnapshotAnnouncement)),
    Current(#[serde(with = "coven_sync_base::pending_encoding::audience")] Audience),
}

impl OperationState for ReloadWork {}

#[cfg(any(test, feature = "test-utils"))]
impl Sequence {
    /// The slot of the first snapshot the retained reload selected, which must
    /// be a stored announcement.
    pub async fn retained_reload_selection(&self) -> Slot {
        let record = self
            .database
            .first_operation(coven_database::operation_kind::SEQUENCE_RELOAD)
            .await
            .unwrap()
            .expect("a reload is retained");
        let ReloadWork::Loading { selections, .. } = serde_json::from_slice(&record.data).unwrap()
        else {
            panic!("reload must retain its selection")
        };
        let Selection::Stored((slot, _)) = &selections[0] else {
            panic!("store has announced snapshots")
        };
        *slot
    }
}

/// The newest usable announcement of each readable audience (§16.2), as this
/// device can load them ([`loadable`]).
fn selections(history: &History, member: &MemberIdentity, breaking: u32) -> Vec<Selection> {
    let newest = history
        .state
        .readable_audiences(&member.member())
        .into_iter()
        .map(|audience| {
            match history.announcements.iter().rev().find(|(_, announcement)| {
                announcement.snapshot.audience == audience && history.usable(announcement)
            }) {
                Some((slot, announcement)) => Selection::Stored((*slot, announcement.clone())),
                None => Selection::Current(audience),
            }
        })
        .collect();
    loadable(history, newest, breaking)
}

/// `selections`, with the rows this device has for each audience below
/// `breaking`, the version of its newest breaking migration: its snapshots are
/// in a form from before the migration, and the device's own state, or its
/// rebuild, replaces them (§16.5).
fn loadable(history: &History, selections: Vec<Selection>, breaking: u32) -> Vec<Selection> {
    selections
        .into_iter()
        .map(|selection| match selection {
            Selection::Stored((_, announcement))
                if history.state.rebuilt_by(&announcement.snapshot.audience, breaking) =>
            {
                Selection::Current(announcement.snapshot.audience)
            }
            selection => selection,
        })
        .collect()
}

/// The error of a reload with no snapshot to load, if `selections` has none.
fn any_stored(selections: &[Selection]) -> Result<(), SyncError> {
    if selections.iter().any(|selection| matches!(selection, Selection::Stored(_))) {
        return Ok(());
    }
    Err(coven_storage::StorageFailure::NotFound
        .with_source("no snapshot that this device can load is announced for a readable audience")
        .into())
}

impl Sequence {
    /// Reload readable audiences from selected snapshots and retained slots,
    /// preserving waiting writes. Repeated calls resume the same journal (§16.5).
    pub async fn reload_from_snapshot(&self) -> Result<(), SyncError> {
        let mut session = self.history.lock().await;
        if let coven_sync_base::SequenceStatus::Stopped(_) = self.state.status() {
            return self.state.check();
        }
        let member = self.member.read()?.ok_or(coven_storage::StorageFailure::MemberKeysMissing)?;
        let mut ring = self.ring(&mut session, &member).await?;
        let record = match self.database.first_operation(operation_kind::SEQUENCE_RELOAD).await? {
            Some(record) => {
                self.history.retry_operation(record.id).await?;
                record
            }
            None => {
                self.read_forward(&mut session, &mut ring, &member).await?;
                self.settle_open(&mut session, &mut ring, &member).await?;
                // An explicit reload chooses the newest applicable announcements
                // (§16.2).
                let breaking = self.database.breaking_version().await?;
                let selections = selections(session.history(), &member, breaking);
                any_stored(&selections)?;
                let data = serde_json::to_vec(&ReloadWork::Loading {
                    target: session.through(),
                    selections,
                })?;
                let kind = operation_kind::SEQUENCE_RELOAD.to_owned();
                let started_by = "reload_from_snapshot".to_owned();
                let id = self
                    .database
                    .start_operation(NewOperation {
                        kind: kind.clone(),
                        data: data.clone(),
                        started_by: started_by.clone(),
                        pauses_writes: false,
                    })
                    .await?;
                OperationRecord { id, kind, last_step: 0, data, started_by }
            }
        };
        Box::pin(self.run_reload(&mut session, &mut ring, &member, record)).await
    }

    /// Finish a retained reload before advancing its applied prefix or claiming.
    pub(crate) async fn resume_reload(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        if let Some(record) = self.database.first_operation(operation_kind::SEQUENCE_RELOAD).await?
        {
            // Reload staging lives on the heap; ordinary readers and their
            // callers need not reserve its future on every stack frame.
            Box::pin(self.run_reload(session, ring, member, record)).await?;
        }
        Ok(())
    }

    async fn run_reload(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        record: OperationRecord,
    ) -> Result<(), SyncError> {
        if !self.history.operation_ready(&record, ring).await? {
            return Err(SyncError::ReloadPending(record.id));
        }
        let id = record.id;
        let scope = self.waits.begin_attempt(id);
        if let Err(error) = coven_database::in_commit_scope(
            scope,
            self.advance_reload(session, ring, member, record),
        )
        .await
        {
            // A reload whose selection retention deleted has ended (§16.5).
            if self.database.operation(id).await?.is_some() {
                self.history
                    .record_operation_error(
                        id,
                        coven_sync_base::OperationKind::ReloadFromSnapshot,
                        coven_sync_history::OperationFailure::Returned(&error),
                        ring,
                    )
                    .await?;
            }
            return Err(error);
        }
        self.waits.operation_advanced(id);
        Ok(())
    }

    async fn advance_reload(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        record: OperationRecord,
    ) -> Result<(), SyncError> {
        let mut work: ReloadWork = serde_json::from_slice(&record.data)?;
        // The app can have run a breaking migration since it asked for the reload.
        if let ReloadWork::Loading { selections, .. } = &mut work {
            let breaking = self.database.breaking_version().await?;
            *selections = loadable(session.history(), std::mem::take(selections), breaking);
            if let Err(error) = any_stored(selections) {
                self.database.finish_operation(record.id).await?;
                return Err(error);
            }
        }
        loop {
            let ReloadWork::Loading { target, selections: chosen } = &work else {
                // Cancellation may have followed the database commit before its
                // in-memory installation. Reconstruct committed state on resume:
                // both reads first, so a failed or cancelled one leaves the
                // session's history and applied prefix as they were.
                let originals = self.database.original_slots().await?;
                let through = self.database.applied_slot().await?;
                let history = History::restore(&originals, self.history.store(), ring, member)?;
                session.reloaded(history, through, None);
                self.database.finish_operation(record.id).await?;
                return Ok(());
            };
            let floor = self.history.read_floor(session.floor(), ring, member).await?;
            let first = chosen
                .iter()
                .map(|selection| match selection {
                    Selection::Stored((_, announcement)) => announcement.covers,
                    Selection::Current(_) => session.through(),
                })
                .min()
                .expect("readable store audience");
            // Retention deletes what a selection needs only once a newer
            // snapshot has passed grace. The reload then ends with the error,
            // and the next call selects afresh (§16.5).
            if let Some(floor) =
                floor.as_ref().filter(|floor| floor.header.first.get() > first.saturating_add(1))
            {
                self.database.finish_operation(record.id).await?;
                return Err(coven_storage::StorageFailure::NotFound
                    .with_source(format!(
                        "slots {} to {} this reload needs were deleted",
                        first + 1,
                        floor.header.first.get() - 1
                    ))
                    .into());
            }
            let mut starts = Vec::new();
            for selection in chosen {
                let start = match selection {
                    Selection::Stored((_, announcement)) => {
                        match self.history.select(announcement.clone(), ring, None).await {
                            Ok(snapshot) => ReloadStart::Stored(snapshot),
                            Err(error) => {
                                // A body retention deleted ends it the same way.
                                let deleted = matches!(&error, SyncError::Storage(error)
                                    if error.failure() == coven_storage::StorageFailure::NotFound);
                                let result = release(starts, Err(error)).await;
                                if deleted {
                                    self.database.finish_operation(record.id).await?;
                                }
                                return result;
                            }
                        }
                    }
                    Selection::Current(audience) => ReloadStart::Current(audience.clone()),
                };
                starts.push(start);
            }
            let (history, through) = match floor.as_ref().filter(|floor| floor.header.at > *target)
            {
                // A later floor can require newer authentication history without
                // changing the selected bodies or their installation target.
                Some(floor) => match self.history.floor_history(floor, ring, member).await {
                    Ok((history, _)) => (history, floor.header.at),
                    Err(error) => return release(starts, Err(error)).await,
                },
                None => (session.history().clone(), session.through()),
            };
            let operation = match ReloadWork::Installed.update(&record) {
                Ok(operation) => operation,
                Err(error) => return release(starts, Err(error)).await,
            };
            let inputs = ReloadInputs::retained(*target, history, through, operation);
            match self
                .history
                .install_selected(session, starts, inputs, ring, member, floor.as_ref(), false)
                .await?
            {
                Installed::NewerFloor(newer) => session.found_floor(Some(*newer)),
                Installed::MissingSlot(slot) => return Err(self.history.damaged_slot(slot)),
                Installed::FloorFailed(error) => return Err(*error),
                Installed::Loaded => {
                    self.database.finish_operation(record.id).await?;
                    return Ok(());
                }
            }
        }
    }
}

mod announcement {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        value: &(Slot, SnapshotAnnouncement),
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        (value.0.get(), value.1.encode(value.0).map_err(serde::ser::Error::custom)?)
            .serialize(serializer)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<(Slot, SnapshotAnnouncement), D::Error> {
        let (slot, bytes) = <(u64, Vec<u8>)>::deserialize(deserializer)?;
        let slot = Slot::new(slot).ok_or_else(|| {
            serde::de::Error::invalid_value(
                serde::de::Unexpected::Unsigned(slot),
                &"a positive slot number",
            )
        })?;
        Ok((slot, SnapshotAnnouncement::decode(&bytes, slot).map_err(serde::de::Error::custom)?))
    }
}

#[cfg(test)]
#[path = "sequence_reload_operation_tests.rs"]
mod tests;
