//! What each upload and each download is doing (§17.8, §17.9, api.md E7, E8),
//! computed from the facts the sync state reads, as `Upload.phase` and
//! `Download.phase` of the Lean model in
//! `spec/proofs/io/CovenIO/Transfers.lean` compute it. The state names bound
//! uploads only; every upload, a trailing one included, has this phase, which
//! an app shows where files are. `uploads()` gives it, and the
//! `coven_upload_phases` view shows it through `_coven_upload_phase`
//! (`upload_phase_row`), so an app's live query reads the same phase. Downloads
//! have `coven_download_phases`, through `_coven_download_phase`
//! (`download_phase_row`).

use crate::sync_status::{Facts, Progress, Upload};
use crate::PendingReason;
use crate::{PendingRecord, SyncWait};
use coven_database::{
    DbError, DownloadKind, DownloadPhaseFacts, DownloadPhaseRow, DownloadState, TransferHolds,
    UploadPhaseFacts, UploadPhaseRow,
};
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
    Waiting(TransferWait),
    /// Its pending record names a failure only a person clears, or one that
    /// never clears: a file whose original is missing or changed, coven's
    /// copy failing its check, stored bytes lost or refused, a full account.
    Failed(PendingRecord),
}

/// What a queued upload or download waits for, the first that holds (§17.8,
/// §17.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferWait {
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
    /// (`set_uploads_paused`, §17.4), or it paused downloads
    /// (`set_downloads_paused`, §17.8).
    Paused,
    /// The platform says that the device can't reach storage (§6.7).
    Offline,
    /// The network is metered, or may be, since the platform stopped
    /// answering after opening (E5); the app moves files only on unmetered
    /// networks (`set_unmetered_only`, §17.9), and the file's reference
    /// trails, or the download pins.
    Metered,
    /// A self-replacement of this member's keys pauses writes, and the
    /// file's reference trails, or the download brings files back to this
    /// device (§12.3).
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

impl TransferWait {
    /// The wait's kind, in snake case, as `coven_upload_phases.wait` and
    /// `coven_download_phases.wait` hold it.
    pub fn kind(self) -> &'static str {
        match self {
            Self::NotSyncing => "not_syncing",
            Self::CoolingDown { .. } => "cooling_down",
            Self::Sync => "sync",
            Self::Paused => "paused",
            Self::Offline => "offline",
            Self::Metered => "metered",
            Self::KeysChanging => "keys_changing",
            Self::Retrying { .. } => "retrying",
            Self::Queued => "queued",
        }
    }
}

/// A queued upload's own record, or its move's record when it names the
/// original the upload sends. The reader keeps any data beside the record.
pub fn upload_record<R>(
    own: Option<R>,
    moving: Option<R>,
    original: Option<&std::path::Path>,
    record_of: impl Fn(&R) -> &PendingRecord,
) -> Option<R> {
    own.or_else(|| {
        moving.filter(|record| {
            matches!(&record_of(record).reason, PendingReason::Original { path, .. }
                if Some(path.as_path()) == original)
        })
    })
}

/// Whether the setting to move files only on unmetered networks holds an
/// upload on a metered network: the trailing ones, as the pause holds them,
/// since every later write waits for a bound one (§17.4). The Lean model's
/// `Upload.heldOnMetered`; the views' `coven_uploads.metered` says the same.
pub fn held_on_metered(bound: bool) -> bool {
    !bound
}

impl SyncWait {
    /// What the same hold shows as a transfer's wait: only what holds every
    /// transfer, the pass's, each upload's and a queued write's alike,
    /// holds one as well (the model's `Facts.heldAll`).
    fn held_transfers(self) -> Option<TransferWait> {
        match self {
            Self::NotSyncing => Some(TransferWait::NotSyncing),
            Self::CoolingDown { until } => Some(TransferWait::CoolingDown { until }),
            Self::KeyCopy { .. } | Self::Snapshot { .. } => Some(TransferWait::Sync),
            Self::Retrying { .. } => None,
        }
    }
}

impl Facts {
    /// What one upload in the queue is doing, a trailing one's included (the
    /// model's `Upload.phase`), with what holds every transfer as these facts
    /// say it: `upload_phase`.
    pub fn upload_phase(&self, holds: &TransferHolds, upload: &Upload) -> UploadPhase {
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
    Waiting(TransferWait),
    Failed(R),
}

/// Which of the holds that stop some transfers only stop one transfer.
struct Heeds {
    /// The app's pause.
    pause: bool,
    /// The setting to move files only on unmetered networks.
    metered: bool,
    /// The write pause of a self-replacement of this member's keys.
    keys_changing: bool,
}

/// What a transfer that isn't running waits for, the first that holds. What
/// holds every transfer (`held_all`) comes first, then the app's pause, then
/// the device being offline, then a metered network, then a self-replacement's
/// write pause, then the transfer's own backoff, then its turn. The network
/// comes before the backoff, since a transfer whose backoff ends still can't
/// use a network it may not use.
fn first_wait(
    held_all: Option<SyncWait>,
    holds: &TransferHolds,
    heeds: Heeds,
    retry_at: Option<SystemTime>,
) -> TransferWait {
    if let Some(held) = held_all.and_then(SyncWait::held_transfers) {
        held
    } else if holds.paused && heeds.pause {
        TransferWait::Paused
    } else if holds.offline {
        TransferWait::Offline
    } else if holds.unmetered_only && holds.metered && heeds.metered {
        TransferWait::Metered
    } else if holds.keys_changing && heeds.keys_changing {
        TransferWait::KeysChanging
    } else if let Some(at) = retry_at {
        TransferWait::Retrying { at }
    } else {
        TransferWait::Queued
    }
}

/// What one upload in the queue is doing, a trailing one's included (the
/// model's `Upload.phase`): sending, stored, failed once its record names a
/// state, else waiting for the first that holds (`first_wait`). The pause, a
/// metered network and a self-replacement hold a trailing upload only.
/// `record_of` gives the pending record of what the upload keeps as `R`.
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
            let heeds = Heeds {
                pause: !upload.bound,
                metered: held_on_metered(upload.bound),
                keys_changing: !upload.bound,
            };
            Phase::Waiting(first_wait(held_all, holds, heeds, upload.retry_at))
        }
    }
}

/// One upload's phase as `coven_upload_phases` shows it, from the facts the
/// view passes `_coven_upload_phase`: the phase `uploads()` gives the
/// upload, with its record chosen as `uploads()` chooses it, its own, else
/// its move's when that names the original the upload uploads.
fn upload_phase_row(facts: UploadPhaseFacts<PendingRecord>) -> Result<UploadPhaseRow, DbError> {
    let last = crate::sync_status::last_pass(facts.last_pass)?;
    let record =
        upload_record(facts.own, facts.moving, facts.original.as_deref(), |(_, record)| record);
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

/// Whether the setting to move files only on unmetered networks holds a
/// download of `kind` on a metered network: a pin, as it holds a trailing
/// upload. The person asked for a move to this device now, and it runs.
pub fn download_held_on_metered(kind: DownloadKind) -> bool {
    kind == DownloadKind::Pin
}

/// Whether a self-replacement of this member's keys holds a download of
/// `kind`: a move to this device, whose last write would fail (§12.3). A pin
/// writes nothing the store shares.
pub fn download_held_by_keys(kind: DownloadKind) -> bool {
    kind == DownloadKind::Move
}

/// One download's phase as `coven_download_phases` shows it (the model's
/// `Download.phase`): running, then what its last try left when that isn't a
/// wait, then the first wait that holds (`first_wait`).
fn download_phase_row(facts: DownloadPhaseFacts) -> Result<DownloadPhaseRow, DbError> {
    if facts.running {
        return Ok(DownloadPhaseRow::Downloading);
    }
    let left = || facts.pending.ok_or(DbError::DamagedDatabase);
    match facts.state {
        DownloadState::Failed => return Ok(DownloadPhaseRow::Failed(left()?)),
        DownloadState::OriginalUnavailable => {
            return Ok(DownloadPhaseRow::OriginalUnavailable(left()?))
        }
        DownloadState::Queued | DownloadState::Retrying => {}
    }
    let last = crate::sync_status::last_pass(facts.last_pass)?;
    let held_all = crate::sync_status::held_all(facts.sync, last.as_ref());
    let heeds = Heeds {
        pause: true,
        metered: download_held_on_metered(facts.kind),
        keys_changing: download_held_by_keys(facts.kind),
    };
    let wait = first_wait(held_all, &facts.holds, heeds, facts.retry_at);
    Ok(DownloadPhaseRow::Waiting(wait.kind()))
}

/// `_coven_sync_state`, `_coven_upload_phase` and `_coven_download_phase`, the
/// functions `coven_sync_state`, `coven_upload_phases` and
/// `coven_download_phases` call, for the database to register on every
/// connection: the state and each transfer's phase computed in this crate's
/// Rust code, so that it stays the one definition the Lean model checks while
/// an app's screen reads them in SQL (§17.8, §17.9, §19.1).
pub fn sync_functions() -> coven_database::SyncFunctions {
    coven_database::SyncFunctions::new(
        crate::sync_status::SyncStatus::row,
        upload_phase_row,
        download_phase_row,
    )
}

#[cfg(test)]
#[path = "upload_phase_tests.rs"]
mod tests;
