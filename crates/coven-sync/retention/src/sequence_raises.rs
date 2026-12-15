//! A breaking migration's raises: each audience it captured is raised to
//! its version through the operation path (§18.3, §18.5).
use crate::Retention;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_format::sequence::Purpose;
use coven_sync_base::SyncError;
use coven_sync_history::Session;
use coven_sync_operations::{Request, SequenceOperation, SnapshotRequest};
use std::collections::BTreeSet;

impl Retention {
    /// Supply to `DatabaseBuilder::migration_operation` at the composition
    /// root: the breaking migration's version commits with its schema, and
    /// passes raise each audience it captured to that version (§18.3).
    pub fn migration_operation(
        version: u32,
    ) -> Result<coven_database::NewOperation, coven_database::DbError> {
        Ok(coven_database::NewOperation {
            kind: operation_kind::SCHEMA_RAISE.into(),
            data: serde_json::to_vec(&version).map_err(coven_database::DbError::StateEncoding)?,
            started_by: operation_kind::COVEN.into(),
            pauses_writes: false,
        })
    }

    /// The retention's run of a pass: publish raises, request snapshots and
    /// retain the sequence, snapshots and files.
    pub async fn retain(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        self.publish_raises(session, ring, member).await?;
        // A snapshot announced here is named by this pass's floor write.
        self.request_snapshots(session, ring, member).await?;
        self.retain_sequence(session, ring, member).await?;
        self.retain_snapshots(session, ring, member).await?;
        self.retain_files(session, ring, member).await
    }

    /// Raise every captured audience to its migration's version through the
    /// operation path, then finish the migration's journal. An audience
    /// another device already raised to that version, or a circle deleted
    /// since the capture, keeps no capture (§15.9, §18.5).
    pub async fn publish_raises(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let records: Vec<_> = self
            .history
            .database
            .operations()
            .await?
            .into_iter()
            .filter(|record| record.kind == operation_kind::SCHEMA_RAISE)
            .collect();
        if records.is_empty() || !self.history.registered(session) {
            return Ok(());
        }
        let pending: BTreeSet<_> = self
            .history
            .database
            .operations()
            .await?
            .into_iter()
            .filter(|record| record.kind == operation_kind::SEQUENCE)
            .map(|record| serde_json::from_slice::<SequenceOperation>(&record.data))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter_map(|work| match work.request {
                Request::Snapshot(request) if matches!(request.purpose, Purpose::Raise(_)) => {
                    Some(request.audience)
                }
                _ => None,
            })
            .collect();
        for capture in self.history.database.raise_captures().await? {
            if !session.history().state.awaits_raise(&capture.audience, capture.version) {
                self.history
                    .database
                    .discard_raise_capture(capture.audience, capture.version)
                    .await?;
                continue;
            }
            if pending.contains(&capture.audience) {
                continue;
            }
            // The raise's snapshot covers the captured writes and the
            // marker, so it starts once they have landed. A write a bound
            // upload holds keeps it waiting until the file is stored, and
            // the upload's own record says why (§17.4, §18.5).
            if self.history.database.unconfirmed_own_prefix(capture.through).await?.is_some() {
                continue;
            }
            let result = self
                .operations
                .start_request(
                    session,
                    ring,
                    member,
                    Request::Snapshot(SnapshotRequest {
                        audience: capture.audience.clone(),
                        purpose: Purpose::Raise(capture.version),
                    }),
                    operation_kind::COVEN,
                )
                .await
                .and_then(coven_sync_base::operation_outcome::EntryOutcome::into_slot)
                .map(drop);
            self.operations.own_work(result, |request| {
                matches!(request, Request::Snapshot(raise) if raise.audience == capture.audience)
            })
            .await?;
        }
        if self.history.database.raise_captures().await?.is_empty() {
            for record in records {
                self.history.database.finish_operation(record.id).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "sequence_raises_tests.rs"]
pub(crate) mod tests;
