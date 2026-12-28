//! A file whose provider keeps its parts apart sends them together, on the
//! connections the upload limit leaves free, and records each as it comes
//! back (§17.9).

use super::*;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::files::FileLease;
use coven_storage::test_utils::{Faults, MemoryRequest};
use std::num::NonZeroUsize;
use tokio::sync::Semaphore;

fn uploads(f: &Fixture, at_once: usize) {
    f.files.set_transfer_limits(TransferLimits {
        uploads: NonZeroUsize::new(at_once).unwrap(),
        downloads: NonZeroUsize::MIN,
    });
}

/// How many parts have gone out to the provider.
fn parts(f: &Fixture) -> usize {
    f.storage
        .request_trace()
        .into_iter()
        .filter(|request| *request == MemoryRequest::Other("upload_part"))
        .count()
}

async fn until_parts(f: &Fixture, count: usize) {
    let mut requests = f.storage.subscribe_requests();
    tokio::time::timeout(HANG_GUARD, async {
        while parts(f) < count {
            requests.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{count} parts never went out together: {}", parts(f)));
}

/// Ana uploads one video to S3 with the upload limit at 3 and nothing else
/// queued: its first part starts the upload alone, then three of its parts
/// are in flight at once, none of them answered yet. Her app's bar, the
/// confirmed bytes and those of each part in flight, never goes back as
/// the parts come back in any order.
#[tokio::test]
async fn a_lone_files_parts_go_together_up_to_the_limit() {
    let f = Fixture::with_parts_together(Provenance::AppProvided).await;
    uploads(&f, 3);
    let gate = Arc::new(Semaphore::new(0));
    f.storage.gate_parts(gate.clone()).await;
    let bytes = vec![7; CHUNK * 8];
    let file = f.attach("files", "video", bytes.clone()).await;
    let mut watch = f.database.uploads_in_flight().subscribe();
    let heard = tokio::spawn(async move {
        let mut moved = Vec::new();
        while let Some(changes) = watch.next().await {
            for change in changes {
                match change {
                    coven_database::TransferChange::Updated { progress, .. } => {
                        moved.push(progress.bytes_transferred);
                    }
                    coven_database::TransferChange::Removed { .. } => return moved,
                    coven_database::TransferChange::Reset(_) => {}
                }
            }
        }
        moved
    });
    f.set_uploads_paused(false).await;
    until_parts(&f, 1).await;
    gate.add_permits(1);
    until_parts(&f, 4).await;
    gate.add_permits(64);
    f.drain().await;
    assert!(!f.queued(&file).await);
    let moved = heard.await.unwrap();
    assert!(!moved.is_empty());
    assert!(moved.windows(2).all(|pair| pair[0] <= pair[1]), "{moved:?}");
    let stored = f.database.file_ref(file.id()).await.unwrap();
    assert_eq!(f.files.read_file(&stored, &FileLease::for_test().await).await.unwrap(), bytes);
    f.close().await;
}

/// The reply to one of Ana's parts is lost while two others are in
/// flight: the attempt starts no more parts, records the two as they come
/// back, and fails. Its retry resumes from every part the provider holds,
/// the lost reply's part among them, and sends only the rest: no part goes
/// twice.
#[tokio::test]
async fn a_retry_after_a_lost_reply_sends_only_the_parts_the_provider_lacks() {
    let f = Fixture::with_parts_together(Provenance::AppProvided).await;
    uploads(&f, 3);
    let gate = Arc::new(Semaphore::new(0));
    f.storage.gate_parts(gate.clone()).await;
    let bytes = vec![9; CHUNK * 8];
    let file = f.attach("files", "video", bytes.clone()).await;
    let total = f.upload_of(&file).await.unwrap().bytes_total;
    f.set_uploads_paused(false).await;
    until_parts(&f, 1).await;
    gate.add_permits(1);
    until_parts(&f, 4).await;
    f.storage.set_faults(Faults { lose_part_reply: true, ..Faults::none() }).await;
    gate.add_permits(64);
    // The attempt in flight ends failed; the next one is the retry.
    f.files.inner.drain_uploads_retrying().await.unwrap();
    assert!(f.upload_reason(&file).await.is_some(), "the lost reply failed the attempt");
    f.drain().await;
    assert!(!f.queued(&file).await);
    assert_eq!(parts(&f) as u64, total.div_ceil(CHUNK as u64), "no part went twice");
    let stored = f.database.file_ref(file.id()).await.unwrap();
    assert_eq!(f.files.read_file(&stored, &FileLease::for_test().await).await.unwrap(), bytes);
    f.close().await;
}

/// A connection change waits for the part in flight, not for the file: the
/// upload stops at its next part, and an app retry that covers it is
/// answered once the next run has sent it (§17.9).
#[tokio::test]
async fn a_connection_change_stops_an_upload_at_its_next_part() {
    let f = Fixture::with_parts_together(Provenance::AppProvided).await;
    f.files.stop_background_for_counts().await;
    uploads(&f, 1);
    let gate = Arc::new(Semaphore::new(0));
    f.storage.gate_parts(gate.clone()).await;
    let file = f.attach("files", "video", vec![9; CHUNK * 3]).await;
    f.set_uploads_paused(false).await;
    let answer = f.files.inner.ask_retry().unwrap();
    let run = f.files.inner.drain_uploads();
    tokio::pin!(run);
    tokio::select! {
        ran = &mut run => panic!("the run ended with no part confirmed: {ran:?}"),
        () = until_parts(&f, 1) => {}
    }
    let change = f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(())));
    tokio::pin!(change);
    assert!(futures_util::poll!(&mut change).is_pending());
    gate.add_permits(1);
    let (ran, changed) = tokio::time::timeout(HANG_GUARD, async { tokio::join!(run, change) })
        .await
        .expect("the change waits for one part");
    changed.unwrap();
    assert_eq!(ran.unwrap(), DrainOutcome::Drained { uploaded: 0 });
    assert_eq!(parts(&f), 1);
    assert!(f.queued(&file).await);
    gate.add_permits(64);
    f.files.inner.drain_uploads().await.unwrap();
    assert_eq!(answer.answered().await.unwrap(), DrainOutcome::Drained { uploaded: 1 });
    assert_eq!(parts(&f), 4, "no part went twice");
    f.close().await;
}

/// Stopping sync stops an upload at its next part while the connection is
/// still in place, as during a pass, and an app retry that covers it hears
/// that sync isn't running, not that the upload was tried (§17.4).
#[tokio::test]
async fn a_retry_covering_an_upload_that_stopping_sync_cuts_hears_not_syncing() {
    let f = Fixture::with_parts_together(Provenance::AppProvided).await;
    f.files.stop_background_for_counts().await;
    uploads(&f, 1);
    let gate = Arc::new(Semaphore::new(0));
    f.storage.gate_parts(gate.clone()).await;
    let file = f.attach("files", "video", vec![9; CHUNK * 3]).await;
    f.set_uploads_paused(false).await;
    let answer = f.files.inner.ask_retry().unwrap();
    let run = f.files.inner.drain_uploads();
    tokio::pin!(run);
    tokio::select! {
        ran = &mut run => panic!("the run ended with no part confirmed: {ran:?}"),
        () = until_parts(&f, 1) => {}
    }
    f.files.inner.waits.sync_stopped().await.unwrap();
    gate.add_permits(1);
    tokio::time::timeout(HANG_GUARD, run).await.expect("the upload stops at its part").unwrap();
    assert_eq!(answer.answered().await.unwrap(), DrainOutcome::NotSyncing);
    assert_eq!(parts(&f), 1);
    assert!(f.queued(&file).await);
    f.close().await;
}

/// Ana's video sends two parts at once with the upload limit at 2 when she
/// adds a photo. The photo waits for a connection; when the video's first
/// part in flight ends, the photo takes the connection it frees, before the
/// video sends another part.
#[tokio::test]
async fn an_upload_waiting_takes_a_freed_connection_before_another_part() {
    let f = Fixture::with_parts_together(Provenance::AppProvided).await;
    uploads(&f, 2);
    let gate = Arc::new(Semaphore::new(0));
    f.storage.gate_parts(gate.clone()).await;
    let video = f.attach("files", "video", vec![3; CHUNK * 8]).await;
    f.set_uploads_paused(false).await;
    until_parts(&f, 1).await;
    gate.add_permits(1);
    until_parts(&f, 3).await;
    let photo = f.attach("files", "photo", vec![4; 100]).await;
    let photo_path = f.location(&photo).await.path(f.directory.id());
    f.files.inner.until_lane_waits(super::file_upload_pool::Lane::Trailing).await;
    gate.add_permits(1);
    let mut requests = f.storage.subscribe_requests();
    let created = || f.storage.request_trace().contains(&MemoryRequest::Create(photo_path.clone()));
    tokio::time::timeout(HANG_GUARD, async {
        while !created() {
            requests.changed().await.unwrap();
        }
    })
    .await
    .expect("the photo starts on the freed connection");
    assert_eq!(parts(&f), 3, "the video sent no part meanwhile");
    gate.add_permits(64);
    f.drain().await;
    assert!(!f.queued(&video).await && !f.queued(&photo).await);
    f.close().await;
}
