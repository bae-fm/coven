//! Each part's test support: the part's own pass, and the calls of the app's
//! write steps that its tests make. A part's pass runs the steps of
//! `SequenceSync::pass` that the part and the parts below it run, in the
//! pass's order (§2.2 of the split's plan).

use crate::sequence_sync::{Keys, Operations, Retention, Sequence, SequenceHistory};
use coven_storage::StorageFailure;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SequenceStatus, SyncError};

mod history;
mod invites;
mod keys;
mod operations;
mod retention;
mod sequence;

/// The parts a pass runs: the history, and each part the pass reaches.
struct Parts<'a> {
    history: &'a SequenceHistory,
    sequence: Option<&'a Sequence>,
    operations: Option<&'a Operations>,
    keys: Option<&'a Keys>,
    invites: Option<&'a crate::sequence_sync::Invites>,
    retention: Option<&'a Retention>,
}

impl Parts<'_> {
    /// `SequenceSync::pass`, with the steps of the parts this one lacks left
    /// out.
    async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = self.history;
        let mut session = history.lock().await;
        history.database.settle_files().await?;
        let waiting = history.database.waiting_snapshot_headers().await?;
        let first = waiting.first().map(|write| write.header.position);
        let sendable = history
            .database
            .sendable_through()
            .await?
            .zip(first)
            .filter(|(through, first)| *through >= first.number);
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = match self.sequence {
            Some(sequence) => sequence.ring(&mut session, &member).await?,
            None => history.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?,
        };
        if let Some(sequence) = self.sequence {
            sequence.read_forward(&mut session, &mut ring, &member).await?;
        }
        history.check_admitted(&session, &member).await?;
        if let Some(sequence) = self.sequence {
            sequence.settle_open(&mut session, &mut ring, &member).await?;
        }
        history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let (Some(sequence), Some((through, first))) = (self.sequence, sendable) {
            let subject = PendingSubject::Write(coven_merge::WriteId {
                device: first.device,
                number: first.number,
            });
            match sequence.send_writes(&mut session, &mut ring, &member, through).await {
                Ok(()) => history.database.clear_pending(subject).await?,
                Err(SyncError::KeyUnavailable { audience, key }) => {
                    let holders =
                        Some(session.history().key_holders(&audience, key, member.member()));
                    history
                        .database
                        .record_pending(PendingRecord::new(
                            subject,
                            PendingReason::KeyUnavailable { audience, key, holders },
                        ))
                        .await?;
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(operations) = self.operations {
            operations.resume_administration(&mut session, &mut ring, &member).await?;
        }
        if history.registered(&session) {
            if let Some(keys) = self.keys {
                keys.resume_access(&mut session, &mut ring, &member).await?;
            }
            if let Some(invites) = self.invites {
                invites.resume_invites(&mut session, &mut ring, &member).await?;
                invites.resume_pairings(&session).await?;
                invites.end_gone_requests(&session, &member).await?;
            }
            if let Some(keys) = self.keys {
                keys.resume_member_keys(&mut session, &mut ring).await?;
            }
            let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
            if let Some(keys) = self.keys {
                keys.rotate_exposed(&mut session, &mut ring, &member).await?;
            }
            if let Some(operations) = self.operations {
                operations.send_owed_copies(&mut session, &mut ring, &member).await?;
            }
            if let Some(retention) = self.retention {
                retention.publish_raises(&mut session, &mut ring, &member).await?;
                retention.request_snapshots(&mut session, &mut ring, &member).await?;
                retention.retain_sequence(&mut session, &mut ring, &member).await?;
                retention.retain_snapshots(&mut session, &mut ring, &member).await?;
                retention.retain_files(&session, &ring, &member).await?;
            }
        }
        let status = SequenceStatus::Synced { through: session.through() };
        history.state.set(status.clone());
        Ok(status)
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
