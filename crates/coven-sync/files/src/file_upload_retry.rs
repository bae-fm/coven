//! When queued uploads retry (§17.9, E7): each failure is the file's pending
//! record. Recoverable source, disk and provider failures wait their persisted
//! delay; sign-in and access failures wait for new credentials, a new
//! connection or a start of sync. A catch-up
//! wait is woken by the sequence state; a provider cooldown holds the whole queue.

use crate::files::{FilesInner, StorageState};
use coven_database::{FileUpload, RetrySubject};
use coven_sync_base::{PendingReason, PendingRecord, Retry};
use std::collections::BTreeSet;

impl FilesInner {
    /// Whether automatic work may attempt the upload now: it has no pending
    /// record, its delay elapsed, or a change since can clear its failure.
    pub(super) fn retry_due(&self, item: &FileUpload, record: Option<&PendingRecord>) -> bool {
        record.is_none_or(|record| {
            record.retry() == Retry::Automatic
                || record.reason.clears() == Some(coven_sync_base::pending::Clears::ByPerson)
                || record.reason == PendingReason::NoStorage
        }) && self.change_due(RetrySubject::Upload(item.id))
            && self.waits.due(RetrySubject::Upload(item.id), item.retry.as_ref())
    }

    /// When the upload worker must next run without other wakes: the
    /// earliest due upload retry, or the end of a provider cooldown holding
    /// the queue. While trailing uploads are held, only the retries of
    /// `bound`, the bound uploads, wake it (§17.4, §17.9). Resuming, connecting and a completed
    /// catch-up wake it themselves.
    pub(crate) fn next_upload_retry(
        &self,
        bound: &BTreeSet<i64>,
    ) -> Option<coven_sync_base::retry_waits::Wake> {
        let connected =
            matches!(self.storage_state(), StorageState::Connected(_)) && self.send.files_allowed();
        let held = self.trailing_held();
        // A pin coven keeps waits for its own retry, uploads held or not.
        let wake = self.waits.next_wake(|subject| match subject {
            RetrySubject::Pin(_) => true,
            RetrySubject::Upload(id) => connected && (!held || bound.contains(id)),
            RetrySubject::Operation(_)
            | RetrySubject::Audience(_)
            | RetrySubject::Join
            | RetrySubject::Sync
            | RetrySubject::Provider => false,
        });
        if !connected || (held && bound.is_empty()) {
            return wake;
        }
        wake.or_else(|| self.waits.cooldown_wake())
    }
}
