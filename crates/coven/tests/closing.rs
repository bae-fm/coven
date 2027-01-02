//! Closing a store, or stopping its sync, while its files move (§17.9,
//! Appendix F.4).
#![cfg(feature = "test-utils")]
use coven::*;
use coven_foundation::clock::within;
use coven_storage::test_utils::{MemoryRequest, MemoryStorage};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[path = "support/photos.rs"]
mod photos;
use photos::{builder, open, paused_store, photo, stored};

const PART: usize = 64 * 1024;

/// How many parts the provider was asked to take.
fn parts_asked(memory: &MemoryStorage) -> usize {
    let asked = memory.request_trace();
    asked.iter().filter(|request| **request == MemoryRequest::Other("upload_part")).count()
}

/// Wait until the provider was asked to take `count` parts.
async fn until_parts_asked(memory: &MemoryStorage, count: usize) {
    let mut requests = memory.subscribe_requests();
    within(requests.wait_for(|_| parts_asked(memory) >= count))
        .await
        .expect("the parts are sent")
        .expect("the provider counts its requests");
}

/// The bytes of the one queued upload that the provider confirmed.
async fn confirmed(handle: &CovenHandle) -> u64 {
    let queue = handle.uploads().await.unwrap();
    let [upload] = <[_; 1]>::try_from(queue.files).expect("one upload is queued");
    upload.progress.expect("the upload has a session").bytes_confirmed
}

/// A close returns though the provider never answers the one request a file
/// goes in, and the next open sends the file.
#[tokio::test]
async fn a_close_ends_an_upload_whose_request_is_never_answered() {
    let (_root, app, memory, handle) = paused_store(1024 * 1024, PART).await;
    let file = photo(&handle, "beach", vec![7; 100 * 1024]).await;
    memory.gate_creations(Arc::new(Semaphore::new(0))).await;
    let (asked, asking) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    memory.hold_next_request(asked, resumed).await;
    handle.set_uploads_paused(false).await.unwrap();
    within(asking).await.expect("the upload asks").unwrap();
    within(handle.close()).await.expect("the close returns").unwrap();

    memory.gate_creations(Arc::new(Semaphore::new(Semaphore::MAX_PERMITS))).await;
    let handle = open(&app, &memory, &app.store_dir(&handle.store_id())).await;
    handle.start_sync().await.unwrap();
    stored(&handle, &file).await;
    handle.close().await.unwrap();
}

/// A close keeps the parts the provider confirmed of an upload it ends, and
/// the next open sends only the others.
#[tokio::test]
async fn a_close_keeps_the_confirmed_parts_of_an_upload_it_ends() {
    let (_root, app, memory, handle) = paused_store(PART as u64, PART).await;
    handle.set_transfer_limits(one_upload());
    let file = photo(&handle, "album", vec![9; 3 * PART]).await;
    memory.gate_parts(Arc::new(Semaphore::new(1))).await;
    handle.set_uploads_paused(false).await.unwrap();
    until_parts_asked(&memory, 2).await;
    within(handle.close()).await.expect("the close returns").unwrap();

    memory.gate_parts(Arc::new(Semaphore::new(Semaphore::MAX_PERMITS))).await;
    let handle = open(&app, &memory, &app.store_dir(&handle.store_id())).await;
    assert_eq!(confirmed(&handle).await, PART as u64);
    handle.start_sync().await.unwrap();
    stored(&handle, &file).await;
    // The two asked before the close, then the three after the confirmed one.
    assert_eq!(parts_asked(&memory), 2 + 3);
    handle.close().await.unwrap();
}

/// A close returns though a pin's download and a read are never answered: the
/// read fails as the store closes, and the pin stays in the queue.
#[tokio::test]
async fn a_close_ends_a_pins_download_and_a_read_never_answered() {
    let (_root, _, memory, handle) = paused_store(1024 * 1024, PART).await;
    let pinned = photo(&handle, "sunset", vec![3; 300 * 1024]).await;
    let (pinned, _) = stored(&handle, &pinned).await;
    handle.set_uploads_paused(true).await.unwrap();
    let played = photo(&handle, "song", vec![4; 300 * 1024]).await;
    let (played, _) = stored(&handle, &played).await;
    memory.gate_reads(Arc::new(Semaphore::new(0))).await;
    let two = std::num::NonZeroUsize::new(2).expect("two is not zero");
    handle.set_transfer_limits(TransferLimits { downloads: two, ..TransferLimits::default() });
    let mut requests = memory.subscribe_requests();
    let before = memory.request_count();
    let lease = FileLease::for_test().await;
    let read = handle.read_file(&played, &lease);
    let mut ends = handle.subscribe_download_ends().unwrap();
    handle.pin("sunset", &[pinned.id()]).await.unwrap();
    tokio::pin!(read);
    tokio::select! {
        biased;
        read = &mut read => panic!("read: {:?}", read.map(|bytes| bytes.len())),
        asked = within(requests.wait_for(|count| *count >= before + 2)) => {
            asked.expect("both download").expect("the provider counts its requests");
        }
    }
    let (closed, read) =
        within(async { tokio::join!(handle.close(), read) }).await.expect("the close returns");
    closed.unwrap();
    assert_eq!(within(ends.next()).await.unwrap(), None, "the pin neither finished nor failed");
    assert!(
        matches!(read, Err(FileReadError::Database(DbError::StoreClosed))),
        "{:?}",
        read.map(|bytes| bytes.len())
    );
}

/// Stopping sync stops an upload at its next part, keeping what the provider
/// confirmed.
#[tokio::test]
async fn stopping_sync_stops_an_upload_at_its_next_part() {
    let (_root, _, memory, handle) = paused_store(PART as u64, PART).await;
    handle.set_transfer_limits(one_upload());
    photo(&handle, "album", vec![9; 3 * PART]).await;
    let gate = Arc::new(Semaphore::new(0));
    memory.gate_parts(gate.clone()).await;
    handle.set_uploads_paused(false).await.unwrap();
    until_parts_asked(&memory, 1).await;
    // Passes run again, so stopping waits for the loop as an app's does.
    handle.test_hold_passes(false).await;
    let stop = handle.stop_sync();
    tokio::pin!(stop);
    let mut effect = handle.test_retry_effect();
    tokio::select! {
        biased;
        stopped = &mut stop => panic!("stopped under the part: {stopped:?}"),
        _ = effect.wait_for(|effect| *effect == RetryEffect::NotSyncing) => {}
    }
    gate.add_permits(1);
    within(stop).await.expect("sync stops at the next part").unwrap();
    assert_eq!(parts_asked(&memory), 1);
    assert_eq!(confirmed(&handle).await, PART as u64);
    handle.close().await.unwrap();
}

/// A close ends a deletion whose removal storage never answers, which stays
/// recorded, and resuming it deletes the store.
#[tokio::test]
async fn a_close_ends_a_deletion_that_stays_recorded() {
    let (_root, app, memory, handle) = paused_store(1024 * 1024, PART).await;
    let store = handle.store_id();
    handle.test_hold_passes(false).await;
    let (asked, asking) = tokio::sync::oneshot::channel();
    let (_resume, resumed) = tokio::sync::oneshot::channel();
    memory.hold_next_request(asked, resumed).await;
    let deleting = handle.clone();
    let delete =
        tokio::spawn(async move { deleting.delete_store(IfUnsent::Discard, |_| ()).await });
    within(asking).await.expect("the removal asks").unwrap();
    within(handle.close()).await.expect("the close returns").unwrap();
    let deleted = within(delete).await.expect("the deletion ends").unwrap();
    assert!(matches!(deleted, Err(StoreDeletionError::Unfinished(_))), "{deleted:?}");

    builder(&app, &memory).resume_deletion(store, |_| ()).await.unwrap();
}

fn one_upload() -> TransferLimits {
    TransferLimits { uploads: std::num::NonZeroUsize::MIN, ..TransferLimits::default() }
}
