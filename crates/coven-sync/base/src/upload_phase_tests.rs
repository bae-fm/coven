//! What each upload in the queue is doing (§17.9): the pause holds a trailing
//! upload and never a bound one, and a failure that clears by itself is a wait.
//! `Facts::upload_phase` against the Lean model's `Upload.phase` is
//! `sync_status::tests::io_differential_upload_phase`.
use super::*;
use crate::sync_status::tests::{facts_json, phase_cases};
use crate::{FileSourceFailure, PendingReason, PendingRecord, PendingSubject};
use coven_database::{RecordedLocation, RetrySync, TransferHolds};
use coven_foundation::id_source::{DeviceId, ObjectId};
use coven_storage::{CloudProvider, StorageFailure};
use serde_json::{json, Value};
use std::time::{Duration, UNIX_EPOCH};

/// A connected device with nothing queued, sync running and nothing held.
fn connected() -> Facts {
    Facts {
        location: RecordedLocation::Connected(CloudProvider::S3),
        last: None,
        moved: None,
        uploads: Vec::new(),
        queued: false,
        unsent: coven_database::UnsentWork { writes: 0, files: 0 },
        records: Vec::new(),
        sync: RetrySync::Started { cooling_until: None },
        pass_retry: None,
    }
}

/// Nothing holds trailing uploads.
const UNHELD: TransferHolds = TransferHolds {
    paused: false,
    unmetered_only: false,
    metered: false,
    keys_changing: false,
    offline: false,
};

/// A bound upload.
fn upload(progress: Progress) -> Upload {
    Upload { progress, bound: true, retry_at: None, record: None }
}

/// The record of the upload of the `n`th file.
fn upload_record(n: u128, reason: PendingReason) -> PendingRecord {
    PendingRecord::new(
        PendingSubject::Upload { device: DeviceId(1), object: ObjectId(uuid::Uuid::from_u128(n)) },
        reason,
    )
}

/// A trailing upload under the pause waits for the pause, one whose original
/// went missing is failed with that record, and a bound upload meets neither
/// the pause, a metered network nor a self-replacement: it waits while the
/// device is offline, and then for its backoff or its turn (§17.4, §17.9).
#[test]
fn the_pause_holds_a_trailing_upload_and_never_a_bound_one() {
    let missing = upload_record(
        1,
        PendingReason::Original {
            path: "/Volumes/Drive/track.flac".into(),
            failure: FileSourceFailure::Missing,
        },
    );
    let at = UNIX_EPOCH + Duration::from_secs(9);
    let trailing = Upload { bound: false, ..upload(Progress::Queued) };
    let bound = upload(Progress::Queued);
    let all = TransferHolds {
        paused: true,
        unmetered_only: true,
        metered: true,
        keys_changing: true,
        offline: true,
    };
    let facts = connected();
    assert_eq!(facts.upload_phase(&all, &trailing), UploadPhase::Waiting(TransferWait::Paused));
    let retrying = Upload { retry_at: Some(at), ..bound.clone() };
    for offline in [&bound, &retrying] {
        assert_eq!(facts.upload_phase(&all, offline), UploadPhase::Waiting(TransferWait::Offline));
    }
    let all = TransferHolds { offline: false, ..all };
    assert_eq!(facts.upload_phase(&all, &bound), UploadPhase::Waiting(TransferWait::Queued));
    assert_eq!(
        facts.upload_phase(&all, &retrying),
        UploadPhase::Waiting(TransferWait::Retrying { at })
    );
    let unpaused = TransferHolds { paused: false, ..all };
    assert_eq!(
        facts.upload_phase(&unpaused, &trailing),
        UploadPhase::Waiting(TransferWait::Metered)
    );
    let unmetered = TransferHolds { metered: false, ..unpaused };
    assert_eq!(
        facts.upload_phase(&unmetered, &trailing),
        UploadPhase::Waiting(TransferWait::KeysChanging)
    );
    let changed = TransferHolds { keys_changing: false, ..unmetered };
    let backoff = Upload { retry_at: Some(at), ..trailing.clone() };
    assert_eq!(
        facts.upload_phase(&changed, &backoff),
        UploadPhase::Waiting(TransferWait::Retrying { at })
    );
    assert_eq!(facts.upload_phase(&changed, &trailing), UploadPhase::Waiting(TransferWait::Queued));
    let lost = Upload { record: Some(missing.clone()), ..trailing };
    assert_eq!(facts.upload_phase(&all, &lost), UploadPhase::Failed(missing));
    let stopped = Facts { sync: RetrySync::Stopped, ..connected() };
    assert_eq!(stopped.upload_phase(&all, &bound), UploadPhase::Waiting(TransferWait::NotSyncing));
    assert_eq!(stopped.upload_phase(&UNHELD, &upload(Progress::Moving)), UploadPhase::Uploading);
}

/// A server error on a trailing upload waits for its backoff, as on a bound
/// one, and never names a state; a stored upload is stored (§17.9, §19.1).
#[test]
fn a_failure_that_clears_by_itself_is_a_wait_not_a_failure() {
    let at = UNIX_EPOCH + Duration::from_secs(9);
    let network = upload_record(
        1,
        PendingReason::Storage {
            provider: CloudProvider::S3,
            failure: StorageFailure::Network,
            answered: true,
        },
    );
    let trailing = Upload {
        bound: false,
        retry_at: Some(at),
        record: Some(network),
        ..upload(Progress::Queued)
    };
    assert_eq!(
        connected().upload_phase(&UNHELD, &trailing),
        UploadPhase::Waiting(TransferWait::Retrying { at })
    );
    let stored = Upload { progress: Progress::Stored, ..trailing };
    assert_eq!(connected().upload_phase(&UNHELD, &stored), UploadPhase::Stored);
}

/// Each download's phase agrees with the Lean model's `Download.phase`, for
/// both kinds, what a try can leave, and every wait, setting and network
/// (§17.8, proofs/io.md).
#[test]
#[ignore = "requires COVEN_IO_LEAN"]
fn io_differential_download_phase() {
    let mut downloads = Vec::new();
    for kind in [DownloadKind::Pin, DownloadKind::Move] {
        for (state, left) in [
            (DownloadState::Queued, None),
            (DownloadState::Retrying, None),
            (DownloadState::OriginalUnavailable, Some("original")),
            (DownloadState::Failed, Some("failed")),
        ] {
            for running in [false, true] {
                downloads.push((kind, state, left, running));
            }
        }
    }
    let given: Vec<Value> = downloads
        .iter()
        .map(|(kind, state, left, running)| {
            json!({"kind": kind.name(), "running": running, "left": left,
                "retrying": *state == DownloadState::Retrying})
        })
        .collect();
    let cases = phase_cases();
    let inputs: Vec<Value> = cases
        .iter()
        .map(|(facts, holds)| {
            let mut input = facts_json(facts, holds, &[]);
            input["check"] = json!("download_phase");
            input["downloads"] = json!(given);
            input
        })
        .collect();
    let expected = crate::test_support::io_runner(&inputs);
    assert_eq!(cases.len(), expected.len());
    for (((facts, holds), input), expected) in cases.iter().zip(&inputs).zip(&expected) {
        let actual: Vec<Value> = downloads
            .iter()
            .map(|&(kind, state, left, running)| {
                phase_json(
                    &download_phase_row(DownloadPhaseFacts {
                        sync: facts.sync,
                        last_pass: facts
                            .last
                            .as_ref()
                            .map(|last| serde_json::to_vec(last).unwrap()),
                        holds: *holds,
                        running,
                        kind,
                        state,
                        retry_at: (state == DownloadState::Retrying).then_some(UNIX_EPOCH),
                        pending: left.map(|_| 1),
                    })
                    .unwrap(),
                )
            })
            .collect();
        assert_eq!(&Value::Array(actual), expected, "{input}");
    }
}

/// The model's encoding of a download's phase, whose waits the view names in
/// snake case.
fn phase_json(phase: &DownloadPhaseRow) -> Value {
    let (phase, wait) = match phase {
        DownloadPhaseRow::Downloading => ("downloading", None),
        DownloadPhaseRow::OriginalUnavailable(_) => ("originalUnavailable", None),
        DownloadPhaseRow::Failed(_) => ("failed", None),
        DownloadPhaseRow::Waiting(wait) => ("waiting", Some(*wait)),
    };
    let wait = wait.map(|wait| match wait {
        "not_syncing" => "notSyncing",
        "cooling_down" => "coolingDown",
        "keys_changing" => "keysChanging",
        wait => wait,
    });
    json!({"phase": phase, "wait": wait})
}
