//! What each upload in the queue is doing (§17.9, api.md E7), computed from the
//! facts the sync state reads, as `Upload.phase` of the Lean model in
//! `spec/proofs/io/CovenIO/Transfers.lean` computes it. The state names bound
//! uploads only; every upload, a trailing one included, has this phase, which
//! an app shows where files are. `uploads()` gives it, and the
//! `coven_upload_phases` view shows it through `_coven_upload_phase`
//! (`upload_phase_row`), so an app's live query reads the same phase.

use crate::sync_status::{Facts, Progress, Upload};
use crate::PendingReason;
use crate::{PendingRecord, SyncWait};
use coven_database::{DbError, TransferHolds, UploadPhaseFacts, UploadPhaseRow};
use std::time::SystemTime;

/// What a queued upload is doing, bound and trailing alike: the sync state
/// names bound files only, so what a trailing file waits for, and its
/// failure, are shown here (§17.9, §19.1). Whether it is sending is
/// persisted nowhere: a reopened store starts with every file waiting.
#[derive(Clone, Debug, PartialEq)]
pub enum UploadPhase {
    /// An attempt is sending it now, in one request or in parts.
    Uploading,
    /// Storage holds its bytes; it waits for the rest of its move (§17.3).
    Stored,
    /// Not being sent, for this reason.
    Waiting(UploadWait),
    /// Its pending record names a failure only a person clears, or one that
    /// never clears: a file whose original is missing or changed, coven's
    /// copy failing its check, stored bytes lost or refused, a full account.
    Failed(PendingRecord),
}

/// What a queued upload waits for, the first that holds (§17.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadWait {
    /// Sync isn't running (`start_sync`, `stop_sync`).
    NotSyncing,
    /// The provider asked every request to wait until then (§6.7).
    CoolingDown {
        /// When the cooldown ends, by the store's clock.
        until: SystemTime,
    },
    /// A slot can't apply yet, so no transfer goes out until it does (§5.4).
    Sync,
    /// The app paused uploads, and the file's reference trails
    /// (`set_uploads_paused`, §17.4).
    Paused,
    /// The network is metered, or may be, since the platform stopped
    /// answering after opening (E5); the app moves files only on unmetered
    /// networks (`set_unmetered_only`, §17.9), and the file's reference
    /// trails.
    Metered,
    /// A self-replacement of this member's keys pauses writes, and the
    /// file's reference trails (§12.3).
    KeysChanging,
    /// Its last attempt failed, and it retries then, or at the person's
    /// retry (§6.7).
    Retrying {
        /// When its backoff ends, by the store's clock.
        at: SystemTime,
    },
    /// Its turn hasn't come.
    Queued,
}

impl UploadPhase {
    /// The phase's kind, in snake case, as `coven_upload_phases.phase`
    /// holds it.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Uploading => "uploading",
            Self::Stored => "stored",
            Self::Waiting(_) => "waiting",
            Self::Failed(_) => "failed",
        }
    }
}

impl UploadWait {
    /// The wait's kind, in snake case, as `coven_upload_phases.wait` holds
    /// it.
    pub fn kind(self) -> &'static str {
        match self {
            Self::NotSyncing => "not_syncing",
            Self::CoolingDown { .. } => "cooling_down",
            Self::Sync => "sync",
            Self::Paused => "paused",
            Self::Metered => "metered",
            Self::KeysChanging => "keys_changing",
            Self::Retrying { .. } => "retrying",
            Self::Queued => "queued",
        }
    }
}

/// Whether `reason` names the original at `path`: a move's record shows as
/// the phase of the upload that uploads the original it names.
pub(crate) fn names_original(reason: &PendingReason, path: Option<&std::path::Path>) -> bool {
    matches!(reason, PendingReason::Original { path: named, .. } if Some(named.as_path()) == path)
}

/// Whether the setting to move files only on unmetered networks holds an
/// upload on a metered network: the trailing ones, as the pause holds them,
/// since every later write waits for a bound one (§17.4). The Lean model's
/// `Upload.heldOnMetered`; the views' `coven_uploads.metered` says the same.
pub(crate) fn held_on_metered(bound: bool) -> bool {
    !bound
}

impl SyncWait {
    /// What the same hold shows as an upload's wait: only what holds every
    /// transfer, the pass's, each upload's and a queued write's alike,
    /// holds an upload as well (the model's `Facts.heldAll`).
    fn held_transfers(self) -> Option<UploadWait> {
        match self {
            Self::NotSyncing => Some(UploadWait::NotSyncing),
            Self::CoolingDown { until } => Some(UploadWait::CoolingDown { until }),
            Self::KeyCopy { .. } | Self::Snapshot { .. } => Some(UploadWait::Sync),
            Self::Retrying { .. } => None,
        }
    }
}

impl Facts {
    /// What one upload in the queue is doing, a trailing one's included (the
    /// model's `Upload.phase`), with what holds every transfer as these facts
    /// say it: `upload_phase`.
    pub(crate) fn upload_phase(&self, holds: &TransferHolds, upload: &Upload) -> UploadPhase {
        match upload_phase(self.held_all(), holds, upload, |record| record) {
            Phase::Uploading => UploadPhase::Uploading,
            Phase::Stored => UploadPhase::Stored,
            Phase::Waiting(wait) => UploadPhase::Waiting(wait),
            Phase::Failed(record) => UploadPhase::Failed(record.clone()),
        }
    }
}

/// An upload's phase, as `UploadPhase` names it, with a failed phase
/// carrying the upload's record as its reader keeps it.
enum Phase<R> {
    Uploading,
    Stored,
    Waiting(UploadWait),
    Failed(R),
}

/// What one upload in the queue is doing, a trailing one's included (the
/// model's `Upload.phase`): sending, stored, failed once its record names a
/// state, else waiting for the first that holds. What holds every transfer
/// (`held_all`) comes first, then what holds a trailing upload only
/// (`holds`: the pause, the network, a self-replacement's write pause),
/// then its backoff, then its turn. The network comes before the backoff,
/// since an upload whose backoff ends still can't go out on a metered
/// network. `record_of` gives the pending record of what the upload keeps as `R`.
fn upload_phase<'a, R>(
    held_all: Option<SyncWait>,
    holds: &TransferHolds,
    upload: &'a Upload<R>,
    record_of: impl Fn(&R) -> &PendingRecord,
) -> Phase<&'a R> {
    match upload.progress {
        Progress::Moving => Phase::Uploading,
        Progress::Stored => Phase::Stored,
        Progress::Queued => {
            if let Some(record) =
                upload.record.as_ref().filter(|record| record_of(record).reason.names_a_state())
            {
                return Phase::Failed(record);
            }
            Phase::Waiting(if let Some(held) = held_all.and_then(SyncWait::held_transfers) {
                held
            } else if holds.paused && !upload.bound {
                UploadWait::Paused
            } else if holds.unmetered_only && holds.metered && held_on_metered(upload.bound) {
                UploadWait::Metered
            } else if holds.keys_changing && !upload.bound {
                UploadWait::KeysChanging
            } else if let Some(at) = upload.retry_at {
                UploadWait::Retrying { at }
            } else {
                UploadWait::Queued
            })
        }
    }
}

/// One upload's phase as `coven_upload_phases` shows it, from the facts the
/// view passes `_coven_upload_phase`: the phase `uploads()` gives the
/// upload, with its record chosen as `uploads()` chooses it, its own, else
/// its move's when that names the original the upload uploads.
fn upload_phase_row(facts: UploadPhaseFacts<PendingRecord>) -> Result<UploadPhaseRow, DbError> {
    let last = crate::sync_status::last_pass(facts.last_pass)?;
    let original = facts.original.as_deref();
    let record = facts
        .own
        .or_else(|| facts.moving.filter(|(_, record)| names_original(&record.reason, original)));
    let upload = Upload {
        progress: if facts.sending {
            Progress::Moving
        } else if facts.stored {
            Progress::Stored
        } else {
            Progress::Queued
        },
        bound: facts.bound,
        retry_at: facts.retry_at,
        record,
    };
    let held_all = crate::sync_status::held_all(facts.sync, last.as_ref());
    // The record keeps its position in `coven_pending`, which a failure names.
    Ok(match upload_phase(held_all, &facts.holds, &upload, |(_, record)| record) {
        Phase::Uploading => UploadPhaseRow::Uploading,
        Phase::Stored => UploadPhaseRow::Stored,
        Phase::Waiting(wait) => UploadPhaseRow::Waiting(wait.kind()),
        Phase::Failed((position, _)) => UploadPhaseRow::Failed(*position),
    })
}

/// `_coven_sync_state` and `_coven_upload_phase`, the functions
/// `coven_sync_state` and `coven_upload_phases` call, for the database to
/// register on every connection: the state and each upload's phase computed
/// in this crate's Rust code, so that it stays the one definition the Lean
/// model checks while an app's screen reads them in SQL (§17.9, §19.1).
pub fn sync_functions() -> coven_database::SyncFunctions {
    coven_database::SyncFunctions::new(crate::sync_status::SyncStatus::row, upload_phase_row)
}

#[cfg(test)]
#[path = "upload_phase_tests.rs"]
mod tests;
