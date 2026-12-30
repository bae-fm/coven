//! Operation waits use their own prerequisites and persisted retry deadlines.
use crate::SequenceHistory;
use coven_crypto::StoreKeyring;
use coven_database::{ClaimSettlement, Journal, OperationId, OperationRecord, RetrySubject};
use coven_sync_base::{PendingReason, PendingRecord, PendingSubject, Retry, SyncError};

/// An operation's failed attempt, and who receives its error.
pub enum OperationFailure<'a> {
    /// Coven drives the operation and nothing awaits this attempt: the
    /// record keeps the error's text as its cause, and a bug it carries goes
    /// to the store's bug sink (E15).
    Held(SyncError),
    /// The attempt's caller receives this error.
    Returned(&'a SyncError),
}

/// Make an operation's retry or undo due now, from its recorded progress,
/// in the write's transaction (E6): its pending record and retry wait end
/// there. It cannot resurrect an invalidated action, or one that waits for
/// an update not installed yet, and it can't bypass a provider cooldown or
/// the stuck-device rule.
pub fn make_retry_due(
    sql: &coven_database::SqlContext<'_, '_>,
    id: OperationId,
) -> Result<(), SyncError> {
    sql.journal_step(|journal| clear_for_retry(journal, id))
}

/// End the operation's pending record and retry wait for a retry, unless
/// its record never retries, or only after an update not installed yet.
fn clear_for_retry(journal: &Journal<'_>, id: OperationId) -> Result<(), SyncError> {
    if journal.operation(id)?.is_none() {
        return Err(SyncError::NotPending(id));
    }
    if let Some(pending) = journal.operation_pending::<PendingRecord>(id)? {
        if pending.retry() == Retry::Never
            || (pending.retry() == Retry::AfterUpdate
                && !journal.pending_can_retry::<PendingRecord>(&pending.subject)?)
        {
            return Err(SyncError::Pending(Box::new(pending)));
        }
        journal.clear_pending(&pending.subject)?;
    }
    journal.clear_retry(RetrySubject::Operation(id))?;
    Ok(())
}

impl SequenceHistory {
    /// Make an operation due now, in a write of its own, for a call that
    /// goes on to run it.
    pub async fn retry_operation(&self, id: OperationId) -> Result<(), SyncError> {
        self.database.write_as(move |sql| make_retry_due(&sql, id)).await?;
        self.waits.retried(id);
        Ok(())
    }

    /// Whether the operation `record` may run now: its retry wait is over and `ring` holds the keys it needs.
    pub async fn operation_ready(
        &self,
        record: &OperationRecord,
        ring: &StoreKeyring,
    ) -> Result<bool, SyncError> {
        let subject = RetrySubject::Operation(record.id);
        let woken = self.waits.evidence_woken(record.id, |audience, key| {
            Ok(coven_sync_base::write_seal::held(ring, audience, key).is_some())
        })?;
        if let Some(pending) = self.database.operation_pending::<PendingRecord>(record.id).await? {
            if !self.database.pending_can_retry::<PendingRecord>(pending.subject).await? {
                self.waits.seen(subject);
                return Ok(false);
            }
        }
        let wait = self.database.retry_wait(subject).await?;
        Ok(self.waits.due(subject, wait.as_ref())
            || (woken && wait.is_some() && self.waits.cooldown().is_none()))
    }

    /// Whether the open claim's slot is taken, by this device's entry or
    /// another's, and has not applied here. Reading and applying it are the
    /// pass's work, so a failure that leaves it so is no operation's: the pass
    /// fails with it (§11.4).
    pub async fn claimed_slot_unapplied(&self) -> Result<bool, SyncError> {
        let Some(claim) = self.database.current_claim().await? else { return Ok(false) };
        match claim.settlement {
            ClaimSettlement::Landed | ClaimSettlement::NotLanded => {
                let slot = claim.attempts.last().expect("claim has an attempt").slot_number();
                Ok(slot.expect("claim slot").get() > self.database.applied_slot().await?)
            }
            ClaimSettlement::Unknown | ClaimSettlement::Retry | ClaimSettlement::DeviceIdInUse => {
                Ok(false)
            }
        }
    }

    /// Close the attempt coven drove at the operation `id` while resuming
    /// it: a failure becomes the operation's pending record and wait, and
    /// the pass goes on to the next; a success ends its wait. A failure
    /// that ended the operation, such as a refused request, has no record
    /// to keep it: it is logged, and the operation's wait ends. Nobody waits
    /// for the attempt, so a bug its failure carries goes to the store's bug
    /// sink either way (E15). A failure that left the claimed slot unapplied
    /// comes back as it is, for the pass to fail with.
    pub async fn settle_resumed(
        &self,
        id: OperationId,
        kind: coven_sync_base::OperationKind,
        result: Result<(), SyncError>,
        ring: &StoreKeyring,
    ) -> Result<(), SyncError> {
        let Err(error) = result else {
            self.waits.operation_advanced(id);
            return Ok(());
        };
        if self.claimed_slot_unapplied().await? {
            return Err(error);
        }
        if self.database.operation(id).await?.is_some() {
            self.record_operation_error(id, kind, crate::OperationFailure::Held(error), ring)
                .await?;
        } else {
            coven_foundation::task::report_carried(self.database.bugs().as_ref(), &error);
            tracing::warn!(?id, ?kind, "a resumed operation ended failing: {}", error.cause());
            self.waits.operation_advanced(id);
        }
        self.state.check()?;
        Ok(())
    }

    /// The reason a request that fails with `error` waits for.
    pub fn error_reason(&self, error: &SyncError) -> PendingReason {
        error.pending_reason(self.storage.config().provider())
    }

    /// Record an operation's failed attempt as its pending record and wait.
    /// The failure is logged when the operation's reason appears or changes,
    /// and the record keeps its error's text as its cause when no caller
    /// receives the error.
    pub async fn record_operation_error(
        &self,
        id: OperationId,
        kind: coven_sync_base::OperationKind,
        failure: OperationFailure<'_>,
        ring: &StoreKeyring,
    ) -> Result<(), SyncError> {
        self.record_failure(id, kind, failure, ring, None).await
    }

    /// Record an invite's failed attempt, which read the invite at `step`,
    /// as `record_operation_error` does, while the invite is still at that
    /// step: the app's write deciding it, or its expiry, may have moved it on
    /// meanwhile, and the next pass then takes the step they wrote (§13.2).
    pub async fn record_invite_error(
        &self,
        id: OperationId,
        step: u32,
        failure: OperationFailure<'_>,
        ring: &StoreKeyring,
    ) -> Result<(), SyncError> {
        self.record_failure(id, coven_sync_base::OperationKind::Invite, failure, ring, Some(step))
            .await
    }

    /// Record a pairing's failed attempt, which read the pairing at `step`,
    /// as its pending record while the pairing is still at that step. A
    /// pairing has no doubling wait: the next pass looks again, and the
    /// provider's cooldown and the connection's backoff still hold (§13.2).
    pub async fn record_pairing_error(
        &self,
        id: OperationId,
        step: u32,
        error: &SyncError,
    ) -> Result<(), SyncError> {
        let subject =
            PendingSubject::Operation { id, kind: coven_sync_base::OperationKind::Pairing };
        let reason = self.error_reason(error);
        self.waits.log_failure(&subject, &reason, error.cause());
        let pending = PendingRecord { subject, reason, cause: None };
        self.database.record_operation_retry_at(pending, None, step).await?;
        Ok(())
    }

    async fn record_failure(
        &self,
        id: OperationId,
        kind: coven_sync_base::OperationKind,
        failure: OperationFailure<'_>,
        ring: &StoreKeyring,
        step: Option<u32>,
    ) -> Result<(), SyncError> {
        let subject = PendingSubject::Operation { id, kind };
        let (reason, error_source, cause): (_, &(dyn std::error::Error + 'static), _) =
            match &failure {
                OperationFailure::Held(error) => {
                    coven_foundation::task::report_carried(self.database.bugs().as_ref(), error);
                    (self.error_reason(error), error.cause(), Some(error.cause().to_string()))
                }
                OperationFailure::Returned(error) => (self.error_reason(error), *error, None),
            };
        // Logged before any wait: the error is the attempt's, borrowed.
        self.waits.log_failure(&subject, &reason, error_source);
        let save = |pending, wait| async move {
            match step {
                Some(step) => self.database.record_operation_retry_at(pending, wait, step).await,
                None => self.database.record_operation_retry(pending, wait).await.map(|()| true),
            }
        };
        coven_database::in_commit_scope(self.waits.attempt_scope(id), async {
            let pending = PendingRecord { subject, reason, cause };
            let subject = RetrySubject::Operation(id);
            if pending.retry() == Retry::Automatic {
                let held = coven_sync_base::RetryWaits::lacks_key(&pending.reason).map(
                    |(audience, key)| {
                        coven_sync_base::write_seal::held(ring, &audience, key).is_some()
                    },
                );
                let reason = pending.reason.clone();
                let prior = self.database.retry_wait(subject).await?;
                let wait = self.waits.next(prior.as_ref())?;
                match save(pending, Some(wait)).await {
                    Err(error) => {
                        self.waits.arm_evidence(id, &reason, held, None);
                        self.waits.hold(subject);
                        return Err(error.into());
                    }
                    // The operation has left the step this attempt read.
                    Ok(false) => return Ok(()),
                    Ok(true) => (),
                }
                self.waits.arm_evidence(id, &reason, held, None);
                self.waits.arm(subject, &wait);
            } else {
                if !save(pending, None).await? {
                    return Ok(());
                }
                self.waits.forget(subject);
                self.waits.clear_evidence(id);
            }
            Ok(())
        })
        .await
    }
}
#[cfg(test)]
#[path = "sequence_retry_tests.rs"]
mod tests;
