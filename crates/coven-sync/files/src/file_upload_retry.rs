//! When queued uploads retry (§17.9, E7): each failure is the file's pending
//! record. Recoverable source, disk and provider failures wait their persisted
//! delay; sign-in and access failures wait for new credentials, a new
//! connection or a start of sync. A catch-up
//! wait is woken by the sequence state; a provider cooldown holds the whole queue.

use crate::files::FilesInner;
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
    /// end of a provider cooldown holding the queue, or the earliest due
    /// upload retry. While trailing uploads are held, only the retries of
    /// `bound`, the bound uploads, wake it (§17.4, §17.9). Resuming,
    /// connecting, a network and a completed catch-up wake it themselves.
    pub(crate) fn next_upload_retry(
        &self,
        bound: &BTreeSet<i64>,
    ) -> Option<coven_sync_base::retry_waits::Wake> {
        let open = !self.transfers_interrupted() && self.send.files_allowed();
        let held = self.trailing_held();
        if !open || (held && bound.is_empty()) {
            return None;
        }
        // A file with no wait of its own goes out as the cooldown ends, though
        // another file's wait is longer.
        self.waits.cooldown_wake().or_else(|| {
            self.waits.next_wake(|subject| {
                matches!(subject, RetrySubject::Upload(id) if !held || bound.contains(id))
            })
        })
    }
}
