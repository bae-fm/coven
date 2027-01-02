//! A pin that stops keeps the bytes it has downloaded, and its next run goes
//! on from them (§17.8).

use super::*;
use coven_foundation::files::FileLease;
use coven_foundation::id_source::FileId;
use coven_storage::test_utils::{MemoryCopy, MemoryRequest};

/// The size of a request to storage, which a download moves in steps of.
const REQUEST: usize = 1024 * 1024;

/// Twenty chunks take two requests of up to 1 MiB.
fn album() -> Vec<u8> {
    (0..CHUNK * 20).map(|i| (i % 251) as u8).collect()
}

/// A device whose album is stored, and the album's file: a copy of the store
/// and the storage in which this test process uploaded it once.
async fn with_album() -> (Fixture, FileRef) {
    static STORED: tokio::sync::OnceCell<(StoreFiles, MemoryCopy, FileRef)> =
        tokio::sync::OnceCell::const_new();
    let (store, storage, file) = STORED
        .get_or_init(|| async {
            let f = Fixture::new(Provenance::AppProvided).await;
            let file = f.uploaded("album", album()).await;
            f.close().await;
            (f.directory.read_files().unwrap(), f.storage.copy().await, file)
        })
        .await;
    let f = Fixture::of(store, Provenance::AppProvided).await;
    f.storage.hold(storage).await;
    (f, file.clone())
}

/// The cache file of the partial download kept for `file`, and how many
/// bytes of it are kept.
async fn partial(f: &Fixture, file: &FileRef) -> Option<(std::path::PathBuf, u64)> {
    let (name, kept) = f.files.inner.database.pin_download_kept(file).await.unwrap()?;
    Some((
        f.directory.area_path(coven_foundation::files::FileArea::Cache).join(name.as_str()),
        kept,
    ))
}

/// The ranges storage was asked for since `from` requests, of `file`.
fn reads_since(f: &Fixture, file: &FileRef, from: usize) -> Vec<MemoryRequest> {
    f.storage
        .request_trace()
        .into_iter()
        .skip(from)
        .filter(|request| matches!(request, MemoryRequest::Read(path, _) if *path == f.path(file)))
        .collect()
}

/// Ask to pin `file` and pause downloads while its second request is held, so
/// the first request's bytes are all that was downloaded; then resume them,
/// with nothing running yet.
async fn stopped_partway(f: &Fixture, file: &FileRef) {
    f.files.stop_background_for_counts().await;
    f.ask_pin(file).await.unwrap();
    f.stopped_at(file, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    f.set_downloads_paused(false).await;
}

/// Ben pauses downloads while an album's pin is partway: once he resumes them
/// the pin fetches only the rest, and then keeps the whole file.
#[tokio::test]
async fn a_stopped_pin_goes_on_from_the_bytes_it_kept() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (_, kept) = partial(&f, &file).await.expect("the stopped pin kept its bytes");
    assert!(kept > REQUEST as u64 / 2, "the first request's bytes are kept: {kept}");

    let before = f.storage.request_trace().len();
    f.pin(&file).await.unwrap();
    assert_eq!(
        reads_since(&f, &file, before).len(),
        1,
        "only the rest is fetched: {:?}",
        reads_since(&f, &file, before)
    );
    assert!(partial(&f, &file).await.is_none(), "the pin made the partial the copy");
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(true)]);
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), album());
    f.close().await;
}

/// A partial whose bytes changed on this device is deleted when the pin's
/// next run checks it, and the file downloads again from the start.
#[tokio::test]
async fn a_partial_that_no_longer_matches_is_deleted_and_the_file_restarts() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (path, _) = partial(&f, &file).await.unwrap();
    let mut kept = std::fs::read(&path).unwrap();
    kept[coven_format::file::FILE_HEADER_LEN + 5] ^= 0xff;
    std::fs::write(&path, kept).unwrap();

    let before = f.storage.request_trace().len();
    f.pin(&file).await.unwrap();
    assert_eq!(reads_since(&f, &file, before).len(), 2, "the whole file is fetched again");
    assert!(!path.exists(), "the damaged partial is deleted");
    assert!(partial(&f, &file).await.is_none());
    assert_eq!(f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(), album());
    f.close().await;
}

/// Cancelling a pin that waits deletes its partial download.
#[tokio::test]
async fn cancelling_a_pin_deletes_its_partial_download() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (path, _) = partial(&f, &file).await.unwrap();
    let name = asked(&file);
    assert!(f.database.write(move |sql| sql.cancel_download(&name)).await.unwrap());
    assert!(partial(&f, &file).await.is_none());
    assert!(!path.exists());
    f.close().await;
}

/// Cancelling a pin while it downloads stops it, records nothing and leaves
/// nothing of the file on the device (§17.8).
#[tokio::test]
async fn cancelling_a_pin_as_it_downloads_leaves_nothing() {
    let (f, file) = with_album().await;
    f.files.stop_background_for_counts().await;
    f.ask_pin(&file).await.unwrap();
    let cancel = async {
        let name = asked(&file);
        assert!(f.database.write(move |sql| sql.cancel_download(&name)).await.unwrap());
    };
    f.stopped_at(&file, REQUEST as u64 + 1, cancel).await;
    assert!(partial(&f, &file).await.is_none());
    assert!(f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    assert_eq!(f.database.files_pinned(vec![file.id()]).await.unwrap(), vec![Some(false)]);
    f.close().await;
}

/// Clearing a namespace's cache leaves the partial download a stopped pin
/// kept, and the next run goes on from it (§17.8).
#[tokio::test]
async fn clearing_the_cache_leaves_a_partial_download() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (path, kept) = partial(&f, &file).await.unwrap();
    f.database.write(|sql| sql.clear_cache("files")).await.unwrap();
    let (still, size) = partial(&f, &file).await.expect("the partial stays");
    assert_eq!((still, size), (path.clone(), kept));
    assert!(path.exists());
    let before = f.storage.request_trace().len();
    f.pin(&file).await.unwrap();
    // The cleared header is read again, and the rest follows the kept bytes.
    let reads = reads_since(&f, &file, before);
    let starts: Vec<u64> = reads
        .iter()
        .map(|read| match read {
            MemoryRequest::Read(_, Some(range)) => range.start(),
            other => panic!("a ranged read: {other:?}"),
        })
        .collect();
    assert_eq!(starts, [0, kept]);
    f.close().await;
}

/// The bytes a stopped pin kept are counted as pinning, apart from the
/// cache's, until the pin's copy replaces them (§17.8).
#[tokio::test]
async fn a_stopped_pins_bytes_are_counted_as_pinning() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (_, kept) = partial(&f, &file).await.unwrap();
    let bytes = f.database.cache_bytes().await.unwrap();
    assert_eq!(bytes.pinning, kept);
    assert!(bytes.namespaces.iter().all(|namespace| namespace.pinned == 0));
    f.pin(&file).await.unwrap();
    let bytes = f.database.cache_bytes().await.unwrap();
    assert_eq!(bytes.pinning, 0);
    assert!(bytes.namespaces.iter().any(|namespace| namespace.pinned > 0));
    f.close().await;
}

/// Once no record here names a file's stored bytes, the partial download of
/// them goes, as the cached copies do.
#[tokio::test]
async fn a_partial_download_goes_with_the_last_record_naming_its_bytes() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (path, _) = partial(&f, &file).await.unwrap();
    f.database
        .write(|sql| {
            sql.execute("DELETE FROM files WHERE id='album'", [])?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(partial(&f, &file).await.is_none());
    assert!(!path.exists());
    f.close().await;
}

/// The files that `coven_pin_downloaded` lists, in a live query of it.
fn downloaded(f: &Fixture) -> coven_database::LiveQuery<Vec<FileId>, DbError> {
    f.database.subscribe(coven_database::test_utils::LiveSql::of(
        "SELECT file FROM coven_pin_downloaded",
        |r| r.get(0),
    ))
}

/// Ben pauses his album's pin with its first track down and its second partway.
/// The app's query lists the first, which isn't pinned yet, and lists neither
/// once the pin has both.
#[tokio::test]
async fn a_live_query_lists_a_stopped_pins_whole_files() {
    let (f, second) = with_album().await;
    let first = f.uploaded("first", vec![5; CHUNK]).await;
    f.files.stop_background_for_counts().await;
    f.files.set_transfer_limits(TransferLimits {
        uploads: std::num::NonZeroUsize::MIN,
        downloads: std::num::NonZeroUsize::MIN,
    });
    let mut rows = downloaded(&f);
    assert!(rows.next_inline().await.unwrap().unwrap().is_empty());
    let work = coven_database::DownloadWork::Pin(vec![first.id(), second.id()]);
    f.database.write(move |sql| sql.ask_download("album", &work)).await.unwrap();
    f.stopped_at(&second, REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    assert_eq!(rows.next_inline().await.unwrap().unwrap(), [first.id()]);
    let both = vec![first.id(), second.id()];
    assert_eq!(f.database.files_pinned(both.clone()).await.unwrap(), [Some(false); 2]);
    f.set_downloads_paused(false).await;
    f.files.inner.run_downloads().await.unwrap();
    assert!(rows.next_inline().await.unwrap().unwrap().is_empty());
    assert_eq!(f.database.files_pinned(both).await.unwrap(), [Some(true); 2]);
    f.close().await;
}

/// A query of the files that are down runs again as a file lands, and not as
/// the bytes of one on its way do.
#[tokio::test]
async fn bytes_that_arrive_rerun_no_query_of_the_files_that_are_down() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("video", vec![7; CHUNK * 60]).await;
    stopped_partway(&f, &file).await;
    let (_, before) = partial(&f, &file).await.unwrap();
    let mut rows = downloaded(&f);
    assert!(rows.next_inline().await.unwrap().unwrap().is_empty());
    f.stopped_at(&file, 2 * REQUEST as u64 + 1, f.set_downloads_paused(true)).await;
    let (_, after) = partial(&f, &file).await.unwrap();
    assert!(after > before, "the second request's bytes are kept: {before}, then {after}");
    assert!(!rows.is_marked_for_rerun());
    f.close().await;
}

/// The first that the download watch tells of a pin that goes on is the bytes
/// it has, so an app that shows a speed doesn't count them as moved.
#[tokio::test]
async fn a_resumed_pins_transfer_starts_at_the_bytes_it_has() {
    let (f, file) = with_album().await;
    stopped_partway(&f, &file).await;
    let (_, kept) = partial(&f, &file).await.unwrap();
    let mut watch = f.database.downloads_in_flight().subscribe();
    let before = watch.next().await.unwrap();
    assert!(
        matches!(&before[..], [coven_database::TransferChange::Reset(files)] if files.is_empty())
    );
    let run = f.files.inner.run_downloads();
    tokio::pin!(run);
    // The watch is asked first, so it hears each step that the run waits after.
    let first = tokio::select! {
        biased;
        told = watch.next() => told.unwrap().remove(0),
        result = &mut run => panic!("the run ended before the watch told of it: {result:?}"),
    };
    let coven_database::TransferChange::Updated { file: moving, progress } = first else {
        panic!("the transfer started: {first:?}");
    };
    assert_eq!((moving, progress.bytes_transferred), (file.id(), kept));
    run.await.unwrap();
    f.close().await;
}
