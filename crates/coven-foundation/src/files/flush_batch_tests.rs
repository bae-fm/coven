use super::*;
use crate::files::{FileArea, FileName, StoreDirAccess};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Write `bytes` as `name` in `area`, finished into `batch`.
async fn write(store: &crate::files::StoreDir, area: FileArea, name: &str, batch: &mut FlushBatch) {
    store
        .create_writer(area, &FileName::new(name).unwrap())
        .unwrap()
        .write_from(&mut b"bytes".as_slice(), |_| {}, batch)
        .await
        .unwrap();
}

/// Each folder is synced once however many files the batch made there.
/// Until the flush ends, the batch holds the store read lock of a file in
/// each folder: the flush is still part of those files' writes.
#[tokio::test]
async fn a_batch_keeps_each_folder_once_and_the_store_until_it_is_flushed() {
    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared());
    for name in ["one", "two", "three"] {
        write(&store, FileArea::AppProvided, name, &mut batch).await;
    }
    write(&store, FileArea::Cache, "four", &mut batch).await;
    assert_eq!(batch.files, 4);
    #[cfg(unix)]
    {
        assert_eq!(batch.folders.len(), 2);
        assert!(matches!(
            store.lock_for_deletion(),
            Err(crate::files::StoreLockError::AlreadyOpen(_))
        ));
    }
    let _flushed = batch.flush().await.unwrap();
    assert!(store.lock_for_deletion().unwrap().is_some());
}

/// A staging's folder is new in the app-provided files' folder, so its
/// batch syncs that folder too, with the staging's folder its copies are
/// in (Appendix C.3). A folder already there is refused.
#[tokio::test]
async fn a_staging_folder_is_flushed_with_the_folder_holding_it() {
    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let folder = FileName::new("staging").unwrap();
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared());
    let held = store.staging_folder(&folder, &mut batch).unwrap();
    for name in ["one", "two"] {
        held.write_whole(&FileName::new(name).unwrap(), b"bytes", &mut batch).unwrap();
    }
    assert_eq!(batch.files, 2);
    #[cfg(unix)]
    assert_eq!(batch.folders.len(), 2, "the staging's folder and the one holding it");
    assert!(matches!(
        store.staging_folder(&folder, &mut batch),
        Err(crate::files::StagingFolderError::Taken(taken)) if taken == folder
    ));
    let _flushed = batch.flush().await.unwrap();
    let copy = crate::files::StagedName::new(&folder, &FileName::new("one").unwrap());
    assert_eq!(store.staged_file(&copy).read_optional().unwrap().unwrap(), b"bytes");
}

/// The files of one held folder share its single read lock: with the folder
/// let go, the store stays held until the batch they finished into flushes.
#[cfg(unix)]
#[tokio::test]
async fn files_made_in_a_held_folder_keep_the_store_until_their_batch_flushes() {
    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let folder = store.writer_folder(FileArea::AppProvided).unwrap();
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared());
    for name in ["one", "two", "three"] {
        folder
            .create(&FileName::new(name).unwrap())
            .unwrap()
            .write_from(&mut b"bytes".as_slice(), |_| {}, &mut batch)
            .await
            .unwrap();
    }
    drop(folder);
    assert_eq!(batch.files, 3);
    assert!(matches!(store.lock_for_deletion(), Err(crate::files::StoreLockError::AlreadyOpen(_))));
    let _flushed = batch.flush().await.unwrap();
    assert!(store.lock_for_deletion().unwrap().is_some());
}

/// A whole file made in one call is synced, counted in the batch, and never
/// replaces a file already there.
#[tokio::test]
async fn a_whole_file_is_counted_in_the_batch_and_never_replaces_another() {
    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let folder = store.writer_folder(FileArea::AppProvided).unwrap();
    let name = FileName::new("whole").unwrap();
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared());
    folder.write_whole(&name, b"all of it", &mut batch).unwrap();
    assert_eq!(batch.files, 1);
    assert_eq!(
        store.file(FileArea::AppProvided, &name).read_optional().unwrap().unwrap(),
        b"all of it"
    );
    assert!(folder.write_whole(&name, b"other", &mut batch).is_err());
    assert_eq!(batch.files, 1);
    assert_eq!(
        store.file(FileArea::AppProvided, &name).read_optional().unwrap().unwrap(),
        b"all of it"
    );
    let _flushed = batch.flush().await.unwrap();
}

/// A flush that fails fails the batch, so the commit that would record its
/// files never gets the `Flushed` it takes. An empty batch flushes nothing.
#[tokio::test]
async fn a_failed_flush_fails_the_batch_and_an_empty_one_flushes_nothing() {
    let calls = std::sync::Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let hook: FlushHook = std::sync::Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        Err(std::io::Error::other("the drive refused the flush"))
    });
    let _flushed = FlushBatch::new(crate::task::HeardBugs::shared())
        .with_hook(Some(hook.clone()))
        .flush()
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let root = tempfile::tempdir().unwrap();
    let store = test_store(&root);
    let mut batch = FlushBatch::new(crate::task::HeardBugs::shared()).with_hook(Some(hook));
    write(&store, FileArea::AppProvided, "one", &mut batch).await;
    let error = batch.flush().await.unwrap_err();
    assert!(error.to_string().contains("the drive refused the flush"), "{error}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
