//! A cached copy that fails its check (§17.8): damage on this device, which
//! says nothing about the stored file, so the stored bytes are fetched and
//! written back over it.
use super::*;
use coven_format::file::FILE_HEADER_LEN;
use coven_foundation::files::FileLease;

/// Change the bytes of the cache file of `size` bytes, as a disk might.
fn damage(f: &Fixture, size: usize, change: impl FnOnce(&mut Vec<u8>)) {
    let folder = f.directory.area_path(coven_foundation::files::FileArea::Cache);
    let path = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| std::fs::metadata(path).unwrap().len() == size as u64)
        .expect("a cache file of that size");
    let mut bytes = std::fs::read(&path).unwrap();
    change(&mut bytes);
    std::fs::write(&path, bytes).unwrap();
}

/// A full chunk with its authentication tag, as a cache file stores it.
const SEALED: usize = CHUNK + 16;

/// A byte of the cached header or chunk changes on disk, in the separate
/// entries a read keeps or in a pin's whole copy. The next read or pin of
/// the file fetches those bytes from storage, records nothing, and writes
/// them back, so a pinned file stays pinned and a later read asks storage
/// for nothing. Refused instead, every later read and pin would fail on a
/// file storage holds intact. `pinned` says whether the copy is a pin's,
/// `size` and `at` name the damaged cache file and its byte, and `pin` says
/// whether a pin rather than a read finds it.
async fn a_damaged_copy_is_fetched_and_written_back(
    pinned: bool,
    size: usize,
    at: usize,
    pin: bool,
) {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("damaged", vec![20; CHUNK]).await;
    if pinned {
        f.files.pin(std::slice::from_ref(&file)).await.unwrap();
    } else {
        assert_eq!(
            f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
            vec![20; CHUNK]
        );
    }
    damage(&f, size, |bytes| bytes[at] ^= 1);
    let requests = f.storage.request_count();
    if pin {
        f.files.pin(std::slice::from_ref(&file)).await.unwrap();
    } else {
        assert_eq!(
            f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
            vec![20; CHUNK]
        );
    }
    assert!(f.storage.request_count() > requests, "the damaged bytes are fetched");
    assert!(f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    let id = file.id();
    assert_eq!(f.database.files_pinned(vec![id]).await.unwrap(), vec![Some(pinned || pin)]);
    let requests = f.storage.request_count();
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        vec![20; CHUNK]
    );
    assert_eq!(f.storage.request_count(), requests, "the copy holds the stored bytes again");
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_damaged_copy_is_fetched_and_written_back;
    a_read_fetches_and_writes_back_a_damaged_header_entry(false, FILE_HEADER_LEN, 3, false);
    a_read_fetches_and_writes_back_a_damaged_chunk_entry(false, SEALED, 3, false);
    a_pin_fetches_and_writes_back_a_damaged_chunk_entry(false, SEALED, 3, true);
    a_read_fetches_and_writes_back_a_pins_copy_with_a_damaged_header(
        true,
        FILE_HEADER_LEN + SEALED,
        3,
        false
    );
    a_read_fetches_and_writes_back_a_pins_copy_with_a_damaged_chunk(
        true,
        FILE_HEADER_LEN + SEALED,
        FILE_HEADER_LEN + 3,
        false
    );
}

/// A cache file loses its end, or gains bytes past it, on disk: in a read's
/// chunk entry or header entry, or in a pin's whole copy. It takes back the
/// size its entry records, and the next read fetches what it lost from
/// storage, records nothing, and writes it back, so a pinned file stays
/// pinned and a later read asks storage for nothing. Taken as a damaged
/// database instead, every later read failed. `pinned` says whether the copy
/// is a pin's, and the cache file of `size` bytes becomes `length` bytes.
async fn a_copy_of_another_size_is_fetched_and_written_back(
    pinned: bool,
    size: usize,
    length: usize,
) {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("shortened", vec![20; CHUNK]).await;
    if pinned {
        f.files.pin(std::slice::from_ref(&file)).await.unwrap();
    } else {
        assert_eq!(
            f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
            vec![20; CHUNK]
        );
    }
    damage(&f, size, |bytes| bytes.resize(length, 9));
    let requests = f.storage.request_count();
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        vec![20; CHUNK]
    );
    // Bytes past the end are no chunk's: a copy that only gained some
    // lost nothing to fetch.
    assert_eq!(f.storage.request_count() > requests, length < size, "what it lost is fetched");
    assert!(f.database.pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    let id = file.id();
    assert_eq!(f.database.files_pinned(vec![id]).await.unwrap(), vec![Some(pinned)]);
    let requests = f.storage.request_count();
    assert_eq!(
        f.files.read_file(&file, &FileLease::for_test().await).await.unwrap(),
        vec![20; CHUNK]
    );
    assert_eq!(f.storage.request_count(), requests, "the copy holds the stored bytes again");
    f.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_copy_of_another_size_is_fetched_and_written_back;
    a_read_restores_a_header_entry_cut_short(false, FILE_HEADER_LEN, 5);
    a_read_restores_a_chunk_entry_cut_short(false, SEALED, 100);
    a_read_restores_a_chunk_entry_with_bytes_past_its_end(false, SEALED, SEALED + 7);
    a_read_restores_a_pins_copy_cut_short(true, FILE_HEADER_LEN + SEALED, FILE_HEADER_LEN + 100);
    a_read_restores_a_pins_copy_cut_to_nothing(true, FILE_HEADER_LEN + SEALED, 0);
}

/// A stream of a stored file holds one place of the caller's lease from its
/// opening until it drops, whether its bytes come from the cache or storage.
#[tokio::test]
async fn a_stream_of_a_stored_file_holds_a_place() {
    let f = Fixture::new(Provenance::AppProvided).await;
    let file = f.uploaded("held", vec![5; 100]).await;
    let budget = coven_foundation::files::FileBudget::new(std::num::NonZeroUsize::MIN);
    let watch = budget.watch();
    let lease = budget.lease(1).await.unwrap();
    let stream = f.files.open_file_stream(&file, &lease).await.unwrap();
    assert_eq!(watch.holding(), 1);
    assert_eq!(stream.read_at(0, 100).await.unwrap(), vec![5; 100]);
    assert_eq!(watch.holding(), 1);
    drop(stream);
    assert_eq!((watch.holding(), watch.most_holding()), (0, 1));
    f.close().await;
}
