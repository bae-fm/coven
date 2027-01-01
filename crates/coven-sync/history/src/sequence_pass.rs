//! The steps of `SequenceSync::pass` that only the history takes: capturing
//! the queue's sendable end, settling its send, and ending the pass. Each
//! part's pass, and the loop's, runs the steps of the parts in between.

use crate::{SequenceHistory, Session};
use coven_crypto::MemberIdentity;
use coven_storage::StorageFailure;
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, SequenceStatus, SyncError};

/// What the queue lets out in one pass: the slot its sends go through, and the
/// first write, whose wait for a sealing key the send records or clears.
#[derive(Clone, Debug)]
pub struct QueuedSend {
    through: u64,
    subject: PendingSubject,
}

impl QueuedSend {
    /// The slot the pass sends through.
    pub fn through(&self) -> u64 {
        self.through
    }
}

impl SequenceHistory {
    /// The first step of a pass, run with the session locked: delete, in a
    /// write of this device, the file records here that have no reference and
    /// that it may delete now (§17.2), capture what the queue lets out, and
    /// read the member. A raise's capture and a bound upload's hold keep later
    /// writes waiting (§6.3).
    pub async fn begin_pass(&self) -> Result<(MemberIdentity, Option<QueuedSend>), SyncError> {
        // The computer that keeps the store told this device that it stopped:
        // it asks for nothing more (§14.1).
        if let Some(told) = self.database.told_stop().await? {
            return Err(self.state.stop_told(told, self.pass_member()?.member()));
        }
        self.database.settle_files().await?;
        let waiting = self.database.waiting_snapshot_headers().await?;
        let first = waiting.first().map(|write| write.header.position);
        let queued = self
            .database
            .sendable_through()
            .await?
            .zip(first)
            .filter(|(through, first)| *through >= first.number)
            .map(|(through, first)| QueuedSend {
                through,
                subject: PendingSubject::Write(coven_merge::WriteId {
                    device: first.device,
                    number: first.number,
                }),
            });
        Ok((self.pass_member()?, queued))
    }

    /// The member this installation belongs to, which a pass reads again
    /// after steps that can replace it.
    pub fn pass_member(&self) -> Result<MemberIdentity, SyncError> {
        Ok(self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?)
    }

    /// The queue's first write names a wait for its sealing key: a send that
    /// succeeds settles that condition, and one that lacks the key records it.
    pub async fn settle_send(
        &self,
        session: &Session,
        member: &MemberIdentity,
        queued: &QueuedSend,
        sent: Result<(), SyncError>,
    ) -> Result<(), SyncError> {
        match sent {
            Ok(()) => Ok(self.database.clear_pending(queued.subject.clone()).await?),
            Err(SyncError::KeyUnavailable { audience, key }) => {
                let holders = Some(session.history().key_holders(&audience, key, member.member()));
                self.database
                    .record_pending(PendingRecord::new(
                        queued.subject.clone(),
                        PendingReason::KeyUnavailable { audience, key, holders },
                    ))
                    .await?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// The last step of a pass: the status through the slots it applied.
    pub fn end_pass(&self, session: &Session) -> SequenceStatus {
        let status = SequenceStatus::Synced { through: session.through() };
        self.state.set(status.clone());
        status
    }
}
