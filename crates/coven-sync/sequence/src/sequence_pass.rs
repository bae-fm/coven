//! The pass of the sequence: the one function that runs the steps of
//! `SequenceSync::pass` in their order, over the parts a caller reaches.

use super::{Invites, Keys, Operations, Retention, Sequence, SequenceHistory, SequenceSync};
use coven_storage::StorageFailure;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SequenceStatus, SyncError};

/// The parts a pass runs. The shipped pass runs the whole sequence; a part's
/// tests run the pass through that part and the parts below it, each of which
/// reaches the facets under it.
pub(crate) enum PassReach<'a> {
    Whole(&'a SequenceSync),
    #[cfg(test)]
    History(&'a SequenceHistory),
    #[cfg(any(test, feature = "test-utils"))]
    Sequence(&'a Sequence),
    #[cfg(any(test, feature = "test-utils"))]
    Operations(&'a Operations),
    #[cfg(any(test, feature = "test-utils"))]
    Keys(&'a Keys),
    #[cfg(any(test, feature = "test-utils"))]
    Invites(&'a Invites),
    #[cfg(any(test, feature = "test-utils"))]
    Retention(&'a Retention),
}

impl PassReach<'_> {
    fn history(&self) -> &SequenceHistory {
        match self {
            Self::Whole(sync) => &sync.history,
            #[cfg(test)]
            Self::History(history) => history,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(part) => &part.history,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Operations(part) => &part.history,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Keys(part) => &part.history,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Invites(part) => &part.history,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Retention(part) => &part.history,
        }
    }

    fn sequence(&self) -> Option<&Sequence> {
        match self {
            Self::Whole(sync) => Some(&sync.sequence),
            #[cfg(test)]
            Self::History(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(part) => Some(part),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Operations(part) => Some(&part.sequence),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Keys(part) => Some(&part.sequence),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Invites(part) => Some(&part.sequence),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Retention(part) => Some(&part.sequence),
        }
    }

    fn operations(&self) -> Option<&Operations> {
        match self {
            Self::Whole(sync) => Some(&sync.operations),
            #[cfg(test)]
            Self::History(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Operations(part) => Some(part),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Keys(part) => Some(&part.operations),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Invites(part) => Some(&part.operations),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Retention(part) => Some(&part.operations),
        }
    }

    fn keys(&self) -> Option<&Keys> {
        match self {
            Self::Whole(sync) => Some(&sync.keys),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Keys(part) => Some(part),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Invites(part) => Some(&part.keys),
            #[cfg(test)]
            Self::History(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(_) | Self::Operations(_) | Self::Retention(_) => None,
        }
    }

    fn invites(&self) -> Option<&Invites> {
        match self {
            Self::Whole(sync) => Some(&sync.invites),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Invites(part) => Some(part),
            #[cfg(test)]
            Self::History(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(_)
            | Self::Operations(_)
            | Self::Keys(_)
            | Self::Retention(_) => None,
        }
    }

    fn retention(&self) -> Option<&Retention> {
        match self {
            Self::Whole(sync) => Some(&sync.retention),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Retention(part) => Some(part),
            #[cfg(test)]
            Self::History(_) => None,
            #[cfg(any(test, feature = "test-utils"))]
            Self::Sequence(_)
            | Self::Operations(_)
            | Self::Keys(_)
            | Self::Invites(_) => None,
        }
    }

    /// Reach the current read end, publish this pass's captured eligible
    /// queue, then perform the effects of its applied administrative state,
    /// through the parts this reach has.
    pub(crate) async fn pass(&self) -> Result<SequenceStatus, SyncError> {
        let history = self.history();
        let mut session = history.lock().await;
        // What earlier passes' slots left for this device's files goes out
        // in this pass, in a write of this device's own (§17.2).
        history.database.settle_files().await?;
        let waiting = history.database.waiting_snapshot_headers().await?;
        let first = waiting.first().map(|write| write.header.position);
        // What the queue lets out, if anything: a raise's capture and a
        // bound upload's hold keep later writes waiting (§6.3).
        let sendable = history
            .database
            .sendable_through()
            .await?
            .zip(first)
            .filter(|(through, first)| *through >= first.number);
        let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = match self.sequence() {
            Some(sequence) => sequence.ring(&mut session, &member).await?,
            None => history.keys.read()?.ok_or(StorageFailure::MemberKeysMissing)?,
        };
        if let Some(sequence) = self.sequence() {
            sequence.read_forward(&mut session, &mut ring, &member).await?;
        }
        history.check_admitted(&session, &member).await?;
        if let Some(sequence) = self.sequence() {
            sequence.settle_open(&mut session, &mut ring, &member).await?;
        }
        history.resume_rebuilds(&mut session, &ring, &member).await?;
        if let (Some(sequence), Some((through, first))) = (self.sequence(), sendable) {
            // The queue's first write names a wait for its sealing key; a
            // later send that succeeds settles that condition.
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
        if let Some(operations) = self.operations() {
            operations.resume_administration(&mut session, &mut ring, &member).await?;
        }
        // Provider work, rotation and retention send for this installation;
        // one still loading before its registration sends none of them.
        if history.registered(&session) {
            if let Some(keys) = self.keys() {
                keys.resume_access(&mut session, &mut ring, &member).await?;
            }
            if let Some(invites) = self.invites() {
                invites.resume_invites(&mut session, &mut ring, &member).await?;
                invites.resume_pairings(&session).await?;
                invites.end_gone_requests(&session, &member).await?;
            }
            if let Some(keys) = self.keys() {
                keys.resume_member_keys(&mut session, &mut ring).await?;
            }
            let member = history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
            if let Some(keys) = self.keys() {
                keys.rotate_exposed(&mut session, &mut ring, &member).await?;
            }
            if let Some(operations) = self.operations() {
                operations.send_owed_copies(&mut session, &mut ring, &member).await?;
            }
            if let Some(retention) = self.retention() {
                retention.publish_raises(&mut session, &mut ring, &member).await?;
                // A snapshot announced here is named by this pass's floor write.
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
