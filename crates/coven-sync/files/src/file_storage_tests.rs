//! The file layer's storage states (§17.7): reads and pins wait while a
//! connection is coming, fail when none is, and fail as the store closes.
use super::asked;
use super::{Fixture, CHUNK};
use crate::{DownloadEnded, FileReadError};
use coven_database::{DbError, Provenance};
use coven_foundation::clock::{within, HANG_GUARD};
use coven_foundation::files::FileLease;
use std::sync::Arc;

/// A read that needs storage, asked while a connection is coming, waits for
/// the connection and then reads the file.
#[tokio::test]
async fn a_read_while_a_connection_is_coming_waits_for_it() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("waiting", vec![5; CHUNK]).await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let coming = f.files.expect_connection();
    let mut waiting_reads = f.files.reads_awaiting_connection();
    let files = f.files.clone();
    let reading =
        tokio::spawn(async move { files.read_file(&file, &FileLease::for_test().await).await });
    tokio::time::timeout(HANG_GUARD, waiting_reads.wait_for(|reads| *reads == 1))
        .await
        .expect("the read waits for the connection")
        .unwrap();
    assert!(!reading.is_finished(), "the read answered while a connection was coming");
    f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    let bytes = tokio::time::timeout(HANG_GUARD, reading).await.unwrap().unwrap();
    assert_eq!(bytes.unwrap(), vec![5; CHUNK]);
    drop(coming);
    f.close().await;
}

/// A read the cache serves needs no storage, so it answers while a
/// connection is coming.
#[tokio::test]
async fn a_cached_read_does_not_wait_for_a_connection() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("cached", vec![6; CHUNK]).await;
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        vec![6; CHUNK]
    );
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let _coming = f.files.expect_connection();
    let read =
        tokio::time::timeout(HANG_GUARD, f.files.read_file(&file, &FileLease::for_test().await))
            .await
            .unwrap();
    assert_eq!(read.unwrap(), vec![6; CHUNK]);
    f.close().await;
}

/// An attempt that ends without a connection leaves the state released: the
/// read waiting for it fails with no storage.
#[tokio::test]
async fn a_read_waiting_for_an_attempt_that_ends_without_storage_fails() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("ended", vec![7; CHUNK]).await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let coming = f.files.expect_connection();
    let mut waiting_reads = f.files.reads_awaiting_connection();
    let files = f.files.clone();
    let reading =
        tokio::spawn(async move { files.read_file(&file, &FileLease::for_test().await).await });
    tokio::time::timeout(HANG_GUARD, waiting_reads.wait_for(|reads| *reads == 1))
        .await
        .expect("the read waits for the connection")
        .unwrap();
    drop(coming);
    let read = tokio::time::timeout(HANG_GUARD, reading).await.unwrap().unwrap();
    assert!(matches!(read, Err(FileReadError::NoStorage)), "{read:?}");
    f.close().await;
}

/// Closing ends a waiting read with the store's closing, and a read after
/// the close fails the same.
#[tokio::test]
async fn closing_ends_a_waiting_read_with_store_closed() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("closing", vec![8; CHUNK]).await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let _coming = f.files.expect_connection();
    let mut waiting_reads = f.files.reads_awaiting_connection();
    let files = f.files.clone();
    let waiting = file.clone();
    let reading =
        tokio::spawn(async move { files.read_file(&waiting, &FileLease::for_test().await).await });
    tokio::time::timeout(HANG_GUARD, waiting_reads.wait_for(|reads| *reads == 1))
        .await
        .expect("the read waits for the connection")
        .unwrap();
    f.files.close().await;
    let read = tokio::time::timeout(HANG_GUARD, reading).await.unwrap().unwrap();
    assert!(matches!(read, Err(FileReadError::Database(DbError::StoreClosed))), "{read:?}");
    let after = f.files.read_file(&file, &FileLease::for_test().await).await;
    assert!(matches!(after, Err(FileReadError::Database(DbError::StoreClosed))), "{after:?}");
    f.database.close().await.unwrap();
}

/// A caller that drops its waiting read leaves nothing: no waiter on the
/// state, and the connection that lands finds no lock held.
#[tokio::test]
async fn a_dropped_waiting_read_leaves_no_waiter_and_holds_no_lock() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("dropped", vec![9; CHUNK]).await;
    // The download worker follows the state too.
    f.files.stop_background_for_counts().await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let _coming = f.files.expect_connection();
    let mut waiting_reads = f.files.reads_awaiting_connection();
    let files = f.files.clone();
    let reading =
        tokio::spawn(async move { files.read_file(&file, &FileLease::for_test().await).await });
    tokio::time::timeout(HANG_GUARD, waiting_reads.wait_for(|reads| *reads == 1))
        .await
        .expect("the read waits for the connection")
        .unwrap();
    reading.abort();
    assert!(reading.await.unwrap_err().is_cancelled());
    assert_eq!(f.files.inner.storage.receiver_count(), 0, "a waiter outlived its read");
    tokio::time::timeout(
        HANG_GUARD,
        f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))),
    )
    .await
    .unwrap()
    .unwrap();
    f.close().await;
}

/// A pin asked for while a connection is coming waits for it, and then
/// downloads the file: an empty one too, whose header is all there is to
/// fetch.
async fn a_pin_while_a_connection_is_coming_waits_for_it(size: usize) {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("pinned", vec![4; size]).await;
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    let coming = f.files.expect_connection();
    f.ask_pin(&file).await.unwrap();
    within(f.files.downloads_parked_from_now()).await.unwrap();
    let (waiting, record) = f.download(&asked(&file)).await.expect("the pin waits");
    assert_eq!((waiting.state, record), (coven_database::DownloadState::Queued, None));
    let mut ends = f.files.subscribe_download_ends().unwrap();
    f.files.set_storage(Some(f.storage.clone()), std::future::ready(Ok(()))).await.unwrap();
    assert_eq!(within(ends.next()).await.unwrap().unwrap().end, DownloadEnded::Finished);
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(true)]);
    drop(coming);
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_pin_while_a_connection_is_coming_waits_for_it;
    a_pin_of_a_file_waits_for_a_coming_connection(CHUNK);
    a_pin_of_an_empty_file_waits_for_a_coming_connection(0);
}

/// A failure that a person clears is due again once there is a change: every
/// change of storage moves the connection number, and new credentials and
/// starts of sync count an action.
#[tokio::test]
async fn a_wait_for_a_change_ends_with_the_connection_or_an_action() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let subject = coven_database::RetrySubject::Provider;
    let inner = Arc::clone(&f.files.inner);
    assert!(inner.change_due(subject));
    inner.wait_for_change(subject, inner.changes_seen());
    assert!(!inner.change_due(subject));
    f.files.set_storage(None, std::future::ready(Ok(()))).await.unwrap();
    assert!(inner.change_due(subject));
    inner.wait_for_change(subject, inner.changes_seen());
    assert!(!inner.change_due(subject));
    inner.waits.connection_changed();
    assert!(inner.change_due(subject));
    f.close().await;
}
