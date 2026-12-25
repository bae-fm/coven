//! Recoverable upload failures make progress without an app retry.
use super::*;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::FileLease;
use coven_sync_base::{FileMissingReason, FileSourceFailure, Retry};

/// A moved original fails at opening, before any provider request, and its
/// move says it is missing. A same-size change to coven's copy opens, and the
/// first chunk check refuses it before any byte is sent. Both retry under
/// backoff until the source is back (§17.3, §17.9).
async fn a_restored_source_uploads_after_backoff(failure: FileSourceFailure) {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let provenance = match failure {
        FileSourceFailure::Integrity => Provenance::AppProvided,
        _ => Provenance::UserProvided,
    };
    let f = Fixture::with_clock(provenance, clock.clone()).await;
    f.files.stop_background_for_counts().await;
    let bytes = vec![41; CHUNK * 2];
    let (file, path) = match failure {
        FileSourceFailure::Integrity => {
            let file = f.attach("files", "photo", bytes.clone()).await;
            let directory = f.directory.area_path(coven_foundation::files::FileArea::AppProvided);
            let entries = |folder: &std::path::Path| -> Vec<_> {
                std::fs::read_dir(folder).unwrap().map(|entry| entry.unwrap().path()).collect()
            };
            // The staging's own folder holds its one copy.
            let folders = entries(&directory);
            assert_eq!(folders.len(), 1);
            let paths = entries(&folders[0]);
            assert_eq!(paths.len(), 1);
            (file, paths[0].clone())
        }
        _ => (f.original("photo", &bytes).await, f.root.path().join("photo")),
    };
    let saved = f.root.path().join("saved");
    std::fs::rename(&path, &saved).unwrap();
    if failure != FileSourceFailure::Missing {
        std::fs::write(&path, vec![42; bytes.len()]).unwrap();
    }
    f.set_uploads_paused(false).await;
    let requests = f.storage.request_trace().len();
    for wait in [1, 2] {
        assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
        if failure == FileSourceFailure::Missing {
            assert_eq!(f.upload_reason(&file).await, None);
            assert_eq!(
                f.move_reasons().await,
                [PendingReason::Original { path: path.clone(), failure }]
            );
        } else {
            assert_eq!(
                f.upload_reason(&file).await,
                Some(PendingReason::FileUnavailable(FileMissingReason::Source(failure)))
            );
        }
        assert_eq!(retry(&f).await.unwrap().wait, Duration::from_secs(wait));
        assert_eq!(retry_in(&f), Some(Duration::from_secs(wait)));
        if failure == FileSourceFailure::Integrity {
            assert_eq!(f.storage.transferred().await.0, 0);
        } else {
            assert_eq!(f.storage.request_trace().len(), requests);
        }
        if wait == 1 {
            advance(&clock, wait);
        }
    }
    if failure != FileSourceFailure::Missing {
        std::fs::remove_file(&path).unwrap();
    }
    // Restoring the original retains its captured modification time.
    std::fs::rename(saved, &path).unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    advance(&clock, 2);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    assert_eq!(f.upload_reason(&file).await, None);
    assert!(f.move_reasons().await.is_empty());
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), bytes);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_restored_source_uploads_after_backoff;
    a_moved_original_uploads_after_backoff_once_back(FileSourceFailure::Missing);
    a_changed_app_copy_uploads_after_backoff_once_restored(FileSourceFailure::Integrity);
}

/// An original that changes before its upload fails its write's move whole:
/// no file of the write switches, each stays on this device only, and the
/// move's record names the original until the app cancels the move
/// (§17.3).
#[tokio::test]
async fn a_changed_original_fails_its_move_and_switches_nothing() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let mut prepared = Vec::new();
    for name in ["kept", "changed"] {
        let path = f.root.path().join(name);
        std::fs::write(&path, vec![5; CHUNK + 3]).unwrap();
        prepared.push(
            coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
                .await
                .unwrap(),
        );
    }
    let files = f
        .database
        .write(move |sql| {
            let mut files = Vec::new();
            for (id, prepared) in ["kept", "changed"].into_iter().zip(prepared) {
                let file = sql.put_user_file("files", prepared, coven_database::Place::Cloud)?;
                sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (id, file))?;
                files.push(file);
            }
            Ok(files)
        })
        .await
        .unwrap();
    let changed = f.root.path().join("changed");
    std::fs::write(&changed, vec![6; CHUNK + 3]).unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    std::fs::File::options().write(true).open(&changed).unwrap().set_modified(later).unwrap();
    f.set_uploads_paused(false).await;
    f.files.inner.drain_uploads().await.unwrap();
    let records = f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    let [record] = records.as_slice() else {
        panic!("{records:?}");
    };
    let coven_sync_base::PendingSubject::Move { id } = record.subject else {
        panic!("{record:?}");
    };
    assert_eq!(
        record.reason,
        PendingReason::Original { path: changed.clone(), failure: FileSourceFailure::Changed }
    );
    assert_eq!(record.retry(), Retry::AppAction);
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.files.inner.database.uploads().await.unwrap().is_empty());
    for file in &files {
        let file = f.database.file_ref(*file).await.unwrap();
        assert!(matches!(file.place(), coven_database::FilePlace::DeviceOnly { .. }));
    }
    let kept = f.database.file_ref(files[0]).await.unwrap();
    assert_eq!(
        f.files.read_file(&kept, &FileLease::for_test().await).await.unwrap(),
        vec![5; CHUNK + 3]
    );
    // Cancelling the failed move ends its record; the files stay here.
    f.database.write(move |sql| sql.cancel_move(id)).await.unwrap();
    assert!(f.move_reasons().await.is_empty());
    f.close().await;
}

/// Ana imports a track to her laptop only, then edits it, and the edit
/// keeps its size and modification time. Moving it to the cloud later
/// fails the move as the original having changed: the upload checks the
/// track's first chunk against the hash the import read, so no byte of the
/// edit is encrypted or sent, and the track stays on her laptop only.
#[tokio::test]
async fn a_move_after_an_edit_keeping_size_and_time_fails_as_changed_and_sends_nothing() {
    let f = Fixture::new(Provenance::UserProvided).await;
    f.files.stop_background_for_counts().await;
    let path = f.root.path().join("track");
    let imported = vec![7; CHUNK * 2];
    std::fs::write(&path, &imported).unwrap();
    let file = f.device_only_original("track", &path).await;
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    let mut edited = imported.clone();
    edited[1] = 8;
    std::fs::write(&path, &edited).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    assert_eq!((metadata.len(), metadata.modified().unwrap()), (imported.len() as u64, modified));
    let id = f
        .database
        .write(move |sql| sql.move_to_cloud(vec![coven_database::MoveFile::User(file)]))
        .await
        .unwrap();
    f.set_uploads_paused(false).await;
    f.files.inner.drain_uploads().await.unwrap();
    let records = f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    let [record] = records.as_slice() else {
        panic!("{records:?}");
    };
    assert_eq!(record.subject, coven_sync_base::PendingSubject::Move { id });
    assert_eq!(
        record.reason,
        PendingReason::Original { path: path.clone(), failure: FileSourceFailure::Changed }
    );
    assert_eq!(record.retry(), Retry::AppAction);
    assert_eq!(f.storage.transferred().await.0, 0);
    f.files.inner.drain_uploads().await.unwrap();
    assert!(f.files.inner.database.uploads().await.unwrap().is_empty());
    let device = f.database.file_ref(file).await.unwrap();
    assert!(matches!(device.place(), FilePlace::DeviceOnly { .. }));
    assert_eq!(std::fs::read(&path).unwrap(), edited);
    f.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_disk_failure_retries_after_its_backoff() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = Fixture::with_clock(Provenance::UserProvided, clock.clone()).await;
    f.files.stop_background_for_counts().await;
    let file = f.original("photo", b"photo").await;
    let path = f.root.path().join("photo");
    let saved = f.root.path().join("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::os::unix::fs::symlink(&path, &path).unwrap();
    f.set_uploads_paused(false).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(
        f.upload_reason(&file).await,
        Some(PendingReason::Failed(coven_sync_base::LocalFailure::DiskOther))
    );
    assert_eq!(retry_in(&f), Some(Duration::from_secs(1)));
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(saved, path).unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    advance(&clock, 1);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    f.close().await;
}

#[tokio::test]
async fn full_storage_retries_with_the_shared_backoff_and_cap() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    for wait in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
        f.storage.set_faults(fail_next(StorageFailure::QuotaExceeded, None)).await;
        assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
        assert_eq!(retry_in(&f), Some(Duration::from_secs(wait)));
        advance(&clock, wait);
    }
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    f.close().await;
}

#[tokio::test]
async fn new_credentials_retry_every_waiting_upload_once() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    for (name, failure) in [
        ("sign-in", StorageFailure::Authentication),
        ("permission", StorageFailure::PermissionDenied),
    ] {
        f.attach("files", name, b"photo".to_vec()).await;
        f.storage.set_faults(fail_next(failure, None)).await;
        assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    }
    assert_eq!(f.queue().await.files.len(), 2);
    assert_eq!(retry_in(&f), None);
    let requests = f.storage.request_trace().len();
    advance(&clock, 600);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(f.storage.request_trace().len(), requests);
    let storage = Arc::new(f.storage.with_cooldown(f.files.inner.waits.clone()));
    assert!(f
        .files
        .set_storage(Some(storage.clone()), std::future::ready(Err(SyncError::NoStorage)))
        .await
        .is_err());
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    f.files.set_storage(Some(storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    // A connection permits one attempt; failure waits for the next change.
    f.storage
        .set_faults(Faults {
            fail_next: 2,
            failure: StorageFailure::Authentication,
            ..Faults::none()
        })
        .await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    f.files.set_storage(Some(storage), std::future::ready(Ok(()))).await.unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 2);
    assert!(f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    f.close().await;
}

#[tokio::test]
async fn failures_that_never_clear_stay_visible_through_reconnect_and_manual_retry() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let mut f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Protocol, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let records = f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap();
    assert_eq!(records[0].retry(), Retry::Never);
    assert_eq!(retry_in(&f), None);
    let requests = f.storage.request_trace().len();
    advance(&clock, 600);
    f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(drained(f.files.inner.drain_uploads_retrying().await.unwrap()), 0);
    f.reopen().await;
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(f.storage.request_trace().len(), requests);
    assert_eq!(f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap(), records);
    assert!(f.queued(&file).await);
    f.close().await;
}

#[tokio::test]
async fn reopening_permits_one_attempt_for_a_connection_failure() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let mut f = fixture(&clock).await;
    f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    f.reopen().await;
    f.files.stop_background_for_counts().await;
    f.set_uploads_paused(false).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let requests = f.storage.request_trace().len();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(f.storage.request_trace().len(), requests);
    assert_eq!(retry_in(&f), None);
    f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    f.close().await;
}

/// A new key goes to the live connection, which stays the same one: the upload
/// a refused key held goes on (§6.7, §17.9).
#[tokio::test]
async fn a_new_key_lets_a_held_upload_go() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    let requests = f.storage.request_trace().len();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(f.storage.request_trace().len(), requests);
    f.files.inner.waits.connection_changed();
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    f.close().await;
}

/// The refusal of a request the old key signed arrives after the new key: it
/// says nothing about the new one, so it holds nothing (§17.9).
#[tokio::test]
async fn a_refusal_arriving_after_a_new_key_holds_nothing() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    let (started, observed) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    f.storage.hold_next_request(started, held).await;
    let inner = f.files.inner.clone();
    let run = tokio::spawn(async move { inner.drain_uploads().await });
    tokio::time::timeout(HANG_GUARD, observed).await.unwrap().unwrap();
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    f.files.inner.waits.connection_changed();
    resume.send(()).unwrap();
    tokio::time::timeout(HANG_GUARD, run).await.unwrap().unwrap().unwrap();
    // The run that met the refusal may have tried again itself.
    f.files.inner.drain_uploads().await.unwrap();
    assert!(!f.queued(&file).await);
    assert_eq!(creates(&f), 2, "the refused request, and the upload's next");
    f.close().await;
}

/// The creates the provider has seen start.
fn creates(f: &Fixture) -> usize {
    f.storage
        .request_trace()
        .into_iter()
        .filter(|request| matches!(request, coven_storage::test_utils::MemoryRequest::Create(_)))
        .count()
}

/// An upload that the old key's refusal stops goes again at once, and does
/// not wait for another upload in flight to end (§17.9).
#[tokio::test]
async fn a_refused_upload_goes_again_while_another_upload_runs() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    // With no free slot the run would not read the queue as the key arrives.
    f.files.set_transfer_limits(coven_storage::TransferLimits {
        uploads: std::num::NonZeroUsize::new(3).unwrap(),
        downloads: std::num::NonZeroUsize::MIN,
    });
    let hold = || async {
        let (started, observed) = tokio::sync::oneshot::channel();
        let (resume, held) = tokio::sync::oneshot::channel();
        f.storage.hold_next_request(started, held).await;
        (observed, resume)
    };
    let first = f.attach("files", "photo", b"photo".to_vec()).await;
    let (first_started, resume_first) = hold().await;
    let inner = f.files.inner.clone();
    let run = tokio::spawn(async move { inner.drain_uploads().await });
    tokio::time::timeout(HANG_GUARD, first_started).await.unwrap().unwrap();
    let (other_started, resume_other) = hold().await;
    let other = f.attach("files", "song", b"song".to_vec()).await;
    tokio::time::timeout(HANG_GUARD, other_started).await.unwrap().unwrap();
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    f.files.inner.waits.connection_changed();
    // The run is a task of this one-thread runtime: it takes the action and
    // begins to read the queue before the test goes on.
    tokio::task::yield_now().await;
    let (again_started, resume_again) = hold().await;
    resume_first.send(()).unwrap();
    tokio::time::timeout(HANG_GUARD, again_started).await.unwrap().unwrap();
    resume_again.send(()).unwrap();
    resume_other.send(()).unwrap();
    tokio::time::timeout(HANG_GUARD, run).await.unwrap().unwrap().unwrap();
    assert!(!f.queued(&first).await);
    assert!(!f.queued(&other).await);
    assert_eq!(creates(&f), 3, "the refused request, its upload's next, and the other upload");
    f.close().await;
}

/// A wait belongs to its upload, whose id is never another's (§17.9): an
/// upload waiting for a change after a sign-in failure is retired
/// with its file's last reference, and the upload a later file queues runs
/// at once.
#[tokio::test]
async fn an_uploads_wait_ends_with_its_upload() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let first = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    f.database
        .write(|sql| Ok::<_, DbError>(sql.execute("DELETE FROM files WHERE id='photo'", [])?))
        .await
        .unwrap();
    // The worker retires the upload no file waits for any more.
    assert!(matches!(f.files.inner.drain_uploads().await.unwrap(), DrainOutcome::QueueEmpty));
    assert!(f.files.inner.database.all_uploads().await.unwrap().is_empty());
    assert!(!f.queued(&first).await);
    let second = f.attach("files", "song", b"song".to_vec()).await;
    assert!(f.queued(&second).await);
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 1);
    f.close().await;
}

async fn a_manual_retry_drains_a_recoverable_upload(failure: StorageFailure) {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = fixture(&clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(failure, None)).await;
    assert_eq!(drained(f.files.inner.drain_uploads().await.unwrap()), 0);
    assert_eq!(drained(f.files.inner.drain_uploads_retrying().await.unwrap()), 1);
    assert!(!f.queued(&file).await);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_manual_retry_drains_a_recoverable_upload;
    a_manual_retry_drains_an_upload_the_network_failed(StorageFailure::Network);
    a_manual_retry_drains_an_upload_the_sign_in_failed(StorageFailure::Authentication);
}

#[tokio::test]
async fn the_worker_retries_a_restored_original_without_an_app_call() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = Fixture::with_clock(Provenance::UserProvided, clock.clone()).await;
    let file = f.original("photo", b"photo").await;
    let path = f.root.path().join("photo");
    let saved = f.root.path().join("saved");
    std::fs::rename(&path, &saved).unwrap();
    let mut uploads = f.subscribe_queue();
    f.set_uploads_paused(false).await;
    for failures in [1, 2] {
        tokio::time::timeout(HANG_GUARD, async {
            while retry(&f).await.is_none_or(|wait| wait.failures < failures) {
                uploads.next_inline().await.expect("the live query answers").unwrap();
            }
        })
        .await
        .unwrap();
        // The drain releases its guard after persisting and arming the timer.
        drop(f.files.inner.drain.lock().await);
        assert_eq!(f.storage.request_trace().len(), 0);
        if failures == 1 {
            clock.set(clock.now() + Duration::from_secs(1));
        }
    }
    std::fs::rename(saved, path).unwrap();
    clock.set(clock.now() + Duration::from_secs(2));
    tokio::time::timeout(HANG_GUARD, async {
        while f.queued(&file).await {
            uploads.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(f.upload_reason(&file).await, None);
    f.close().await;
}

#[tokio::test]
async fn the_worker_retries_sign_in_failure_on_client_swap() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = Fixture::with_clock(Provenance::AppProvided, clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    let mut pending = f.subscribe_pending();
    f.set_uploads_paused(false).await;
    tokio::time::timeout(HANG_GUARD, async {
        while f.upload_reason(&file).await.is_none() {
            pending.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    drop(f.files.inner.drain.lock().await);
    assert_eq!(retry_in(&f), None);
    let mut uploads = f.subscribe_queue();
    f.files
        .set_storage(
            Some(Arc::new(f.storage.with_cooldown(f.files.inner.waits.clone()))),
            std::future::ready(Ok(())),
        )
        .await
        .unwrap();
    tokio::time::timeout(HANG_GUARD, async {
        while f.queued(&file).await {
            uploads.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(f.upload_reason(&file).await, None);
    f.close().await;
}

/// The upload worker hears a new key while it waits with nothing to do.
#[tokio::test]
async fn the_worker_retries_sign_in_failure_on_a_new_key() {
    let clock = Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH));
    let f = Fixture::with_clock(Provenance::AppProvided, clock).await;
    let file = f.attach("files", "photo", b"photo".to_vec()).await;
    f.storage.set_faults(fail_next(StorageFailure::Authentication, None)).await;
    let mut pending = f.subscribe_pending();
    f.set_uploads_paused(false).await;
    tokio::time::timeout(HANG_GUARD, async {
        while f.upload_reason(&file).await.is_none() {
            pending.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(HANG_GUARD, f.files.uploads_parked_from_now()).await.unwrap();
    let mut uploads = f.subscribe_queue();
    f.files.inner.waits.connection_changed();
    tokio::time::timeout(HANG_GUARD, async {
        while f.queued(&file).await {
            uploads.next_inline().await.expect("the live query answers").unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(f.upload_reason(&file).await, None);
    f.close().await;
}
