use super::*;
use crate::files::{copy_tree, files_under, StoreDirAccess, StoreDirectories, StoreLock};
use crate::id_source::{StoreId, UuidIds};
use crate::task::HeardBugs;

/// A store open for writing, whose storage this computer keeps.
struct Kept {
    _temp: tempfile::TempDir,
    layout: StoreDirectories,
    store: StoreDir,
    lock: StoreLock,
    folder: KeptStorage,
}

async fn kept(n: u128) -> Kept {
    let temp = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(temp.path().into(), HeardBugs::shared());
    let store = layout.create_store_dir(StoreId(uuid::Uuid::from_u128(n)), &UuidIds).unwrap();
    let lock = store.lock_for_open().await.unwrap();
    let folder = lock.kept_storage();
    folder.create().unwrap();
    Kept { _temp: temp, layout, store, lock, folder }
}

impl Kept {
    /// Another folder at `directory` under the store's lock, which shares no
    /// mutex with the store's own.
    fn beside(&self, directory: &Path) -> KeptStorage {
        let lock = self.folder.0.writer.clone().expect("the folder writes");
        KeptStorage(Arc::new(StorageFolder::new(directory, Some(lock), HeardBugs::shared())))
    }
}

/// A flushed file with `bytes` that has no published name.
fn staged(folder: &KeptStorage, name: &str, bytes: &[u8]) -> KeptFile {
    let file = folder.0.enter().unwrap().stage(name).unwrap();
    folder.write_at(&file, 0, bytes).unwrap();
    folder.flush_file(&file).unwrap();
    file
}

fn read(folder: &KeptStorage, name: &str) -> Option<Vec<u8>> {
    let file = folder.with_files(|files| files.open(name)).unwrap();
    file.map(|file| file.read_at(0, file.size() as usize).unwrap())
}

fn publish(folder: &KeptStorage, staged_as: &str, bytes: &[u8], name: &str) -> Publication {
    let file = staged(folder, staged_as, bytes);
    folder.0.enter().unwrap().publish_new(file, name).unwrap()
}

/// The file system refuses an occupied name itself. A second folder over the
/// same path shares no mutex with the first, and publishes the name in the
/// moment before the first one's rename: the name keeps its bytes.
#[tokio::test]
async fn a_name_taken_just_before_the_rename_is_refused() {
    let kept = kept(1).await;
    let folder = &kept.folder;
    let other = kept.beside(&kept.store.path);
    // Settled before either stages a file.
    drop(other.0.enter().unwrap());
    let file = staged(folder, "a", b"second");
    let first = Mutex::new(Some(staged(&other, "b", b"first")));
    folder.test_hook(Some(Arc::new(move |step| {
        if step == KeptStorageStep::Name {
            let file = lock_unpoisoned(&first).take().expect("one rename");
            let named = other.0.enter().unwrap().publish_new(file, "seq/1").unwrap();
            assert_eq!(named, Publication::Published);
        }
        Ok(())
    })));
    let named = folder.0.enter().unwrap().publish_new(file, "seq/1").unwrap();
    assert_eq!(named, Publication::Occupied);
    assert_eq!(read(folder, "seq/1").as_deref(), Some(b"first".as_slice()));
    assert_eq!(files_under(folder.path()).len(), 1);
}

/// A crash before each step of a publication leaves the object whole or
/// absent, and the next writer deletes what never got a name.
#[tokio::test]
async fn a_crash_between_two_steps_leaves_the_whole_object_or_none() {
    let kept = kept(2).await;
    let folder = &kept.folder;
    let crashes = tempfile::tempdir().unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let (from, to, heard) = (kept.store.path.clone(), crashes.path().to_owned(), steps.clone());
    drop(folder.0.enter().unwrap());
    folder.test_hook(Some(Arc::new(move |step| {
        let mut heard = lock_unpoisoned(&heard);
        copy_tree(&from, &to.join(heard.len().to_string()));
        heard.push(step);
        Ok(())
    })));
    publish(folder, "a", b"whole", "seq/1");
    folder.test_hook(None);
    let steps = lock_unpoisoned(&steps).clone();
    use KeptStorageStep::{FlushFile, FlushFolders, Name, Write};
    assert_eq!(steps, [Write, FlushFile, Name, FlushFolders]);
    for (crash, step) in steps.iter().enumerate() {
        let after = kept.beside(&crashes.path().join(crash.to_string()));
        let named = *step == FlushFolders;
        assert_eq!(read(&after, "seq/1"), named.then(|| b"whole".to_vec()), "{step:?}");
        assert_eq!(files_under(after.path()).len(), usize::from(named), "{step:?}");
        assert_eq!(after.size().bytes(), Some(if named { 5 } else { 0 }));
    }
}

/// A flush that fails after the name exists is no answer: neither the name
/// nor its absence is reported until a flush succeeds, and the retry then
/// finds the name taken by its own bytes.
#[tokio::test]
async fn a_name_that_is_not_flushed_is_not_answered() {
    let kept = kept(3).await;
    let folder = &kept.folder;
    let file = staged(folder, "a", b"slot");
    folder.test_hook(Some(Arc::new(|step| match step {
        KeptStorageStep::FlushFolders => Err(io::ErrorKind::StorageFull.into()),
        _ => Ok(()),
    })));
    let named = folder.0.enter().unwrap().publish_new(file, "seq/1");
    assert!(matches!(named, Err(KeptStorageError::Unflushed(_))));
    assert!(folder.path().join("seq/1").is_file());
    for _ in 0..2 {
        assert!(matches!(folder.0.enter().map(drop), Err(KeptStorageError::File(_))));
    }
    folder.test_hook(None);
    assert_eq!(read(folder, "seq/1").as_deref(), Some(b"slot".as_slice()));
    assert_eq!(publish(folder, "a", b"slot", "seq/1"), Publication::Occupied);
}

/// A failure before the name exists leaves nothing behind.
#[tokio::test]
async fn a_failure_before_the_name_deletes_the_unnamed_file() {
    let kept = kept(4).await;
    let folder = &kept.folder;
    let file = staged(folder, "a", b"slot");
    folder.test_hook(Some(Arc::new(|step| match step {
        KeptStorageStep::Name => Err(io::ErrorKind::StorageFull.into()),
        _ => Ok(()),
    })));
    let named = folder.0.enter().unwrap().publish_new(file, "seq/1");
    assert!(matches!(named, Err(KeptStorageError::File(error))
        if error.io_kind() == Some(io::ErrorKind::StorageFull)));
    assert_eq!(files_under(folder.path()), Vec::<PathBuf>::new());
    assert_eq!(read(folder, "seq/1"), None);
}

/// A folder removed under an open store reads as missing, not as empty, and
/// no call makes it again.
#[tokio::test]
async fn a_missing_folder_is_not_an_empty_one() {
    let kept = kept(5).await;
    let folder = &kept.folder;
    publish(folder, "a", b"slot", "seq/1");
    let ready = staged(folder, "b", b"slot");
    fs::remove_dir_all(folder.path()).unwrap();
    let missing = |error: KeptStorageError| matches!(error, KeptStorageError::Missing(_));
    let mut files = folder.0.enter().unwrap();
    assert!(files.open("seq/1").is_err_and(missing));
    assert!(files.entries("seq").is_err_and(missing));
    assert!(files.stage("c").is_err_and(missing));
    assert!(files.create("uploads/1").is_err_and(missing));
    assert!(files.reopen("uploads/1").is_err_and(missing));
    assert!(files.remove("seq/1").is_err_and(missing));
    assert!(files.publish_new(ready, "seq/1").is_err_and(missing));
    drop(files);
    assert!(!folder.path().exists());
    assert_eq!(folder.size().bytes(), Some(0));
    let Kept { layout, store, lock, _temp, .. } = kept;
    drop(lock);
    let lock = layout.store_dir(&store.id()).lock_for_open().await.unwrap();
    assert!(lock.kept_storage().0.enter().is_err_and(missing));
}

/// A setup that is undone deletes the folder, and deleting it again changes
/// nothing. A process that reads can't delete it.
#[tokio::test]
async fn an_undone_setup_deletes_the_folder() {
    let kept = kept(13).await;
    let folder = &kept.folder;
    publish(folder, "a", b"slot", "seq/1");
    let reads = KeptStorage::reading(&kept.store).delete();
    assert!(matches!(reads, Err(KeptStorageError::NotWriting)));
    for _ in 0..2 {
        folder.delete().unwrap();
        assert!(!folder.path().exists());
        assert_eq!(folder.size().bytes(), Some(0));
    }
    folder.create().unwrap();
    assert_eq!(read(folder, "seq/1"), None);
}

/// The next writer deletes the files that never got a name, once, and keeps
/// the ones made under a name of their own.
#[tokio::test]
async fn the_next_writer_deletes_unnamed_files_once() {
    let kept = kept(6).await;
    let folder = &kept.folder;
    let half = folder.0.enter().unwrap().stage("half").unwrap();
    folder.write_at(&half, 0, b"ha").unwrap();
    let session = folder.0.enter().unwrap().create("uploads/1").unwrap();
    folder.write_at(&session, 0, b"part").unwrap();
    drop((half, session));
    assert_eq!(files_under(folder.path()).len(), 2);
    let Kept { layout, store, lock, _temp, .. } = kept;
    drop(lock);
    let lock = layout.store_dir(&store.id()).lock_for_open().await.unwrap();
    let folder = &lock.kept_storage();
    assert_eq!(read(folder, "uploads/1").as_deref(), Some(b"part".as_slice()));
    assert_eq!(files_under(folder.path()), [folder.path().join("uploads/1")]);
    assert_eq!(folder.size().bytes(), Some(4));
    // A later call leaves the unnamed files of writes in progress alone.
    let writing = folder.0.enter().unwrap().stage("now").unwrap();
    drop(folder.0.enter().unwrap());
    folder.write_at(&writing, 0, b"new").unwrap();
    folder.flush_file(&writing).unwrap();
    assert_eq!(
        folder.0.enter().unwrap().publish_new(writing, "seq/1").unwrap(),
        Publication::Published
    );
}

/// The store's lock outlasts the store until the last write in progress
/// ends, and the next open waits for it. A closed store writes nothing.
#[tokio::test]
async fn a_write_in_progress_keeps_the_stores_lock() {
    let Kept { _temp, layout, store, lock, folder } = kept(7).await;
    let writing = staged(&folder, "a", b"slot");
    drop(lock);
    let again = layout.store_dir(&store.id());
    let waits = crate::files::when_reached(&crate::files::writer_lock(&store.path, store.id()));
    let opening = tokio::spawn(async move { again.lock_for_open().await.map(|_| ()) });
    waits.await.unwrap();
    assert_eq!(
        folder.0.enter().unwrap().publish_new(writing, "seq/1").unwrap(),
        Publication::Published
    );
    opening.await.unwrap().unwrap();
    assert!(matches!(folder.0.enter().map(drop), Err(KeptStorageError::NotWriting)));
}

/// A process that reads beside the writer answers what is there and changes
/// nothing.
#[tokio::test]
async fn a_reader_beside_the_writer_changes_nothing() {
    let kept = kept(8).await;
    publish(&kept.folder, "a", b"slot", "seq/1");
    let _writing = staged(&kept.folder, "b", b"next");
    let folder = &KeptStorage::reading(&kept.store);
    assert_eq!(read(folder, "seq/1").as_deref(), Some(b"slot".as_slice()));
    let mut files = folder.0.enter().unwrap();
    assert!(matches!(files.stage("c").map(drop), Err(KeptStorageError::NotWriting)));
    assert!(matches!(files.remove("seq/1"), Err(KeptStorageError::NotWriting)));
    drop(files);
    assert_eq!(files_under(folder.path()).len(), 2);
}

/// The folder's size counts published files and files under a name of their
/// own, and follows each change.
#[tokio::test]
async fn the_size_follows_each_change() {
    let kept = kept(9).await;
    let folder = &kept.folder;
    let mut size = folder.size();
    assert_eq!(size.bytes(), None);
    publish(folder, "a", b"12345", "floor");
    assert_eq!(size.bytes(), Some(5));
    let file = staged(folder, "a", b"123");
    folder.0.enter().unwrap().publish_over(file, "floor").unwrap();
    assert_eq!(size.bytes(), Some(3));
    assert_eq!(publish(folder, "a", b"1234", "floor"), Publication::Occupied);
    let session = folder.0.enter().unwrap().create("uploads/1").unwrap();
    folder.write_at(&session, 0, b"1234").unwrap();
    folder.write_at(&session, 2, b"34").unwrap();
    assert_eq!(size.bytes(), Some(7));
    folder.flush_file(&session).unwrap();
    folder.0.enter().unwrap().publish_new(session, "files/1").unwrap();
    assert_eq!(size.bytes(), Some(7));
    folder.0.enter().unwrap().remove("files/1").unwrap();
    folder.0.enter().unwrap().remove("files/1").unwrap();
    assert_eq!(size.bytes(), Some(3));
}

/// A replacement whose flush fails has replaced the file, so the folder's
/// size no longer counts the old one.
#[tokio::test]
async fn the_size_follows_a_replacement_whose_flush_failed() {
    let kept = kept(11).await;
    let folder = &kept.folder;
    publish(folder, "a", b"12345", "floor");
    let file = staged(folder, "a", b"123");
    folder.test_hook(Some(Arc::new(|step| match step {
        KeptStorageStep::FlushFolders => Err(io::ErrorKind::Other.into()),
        _ => Ok(()),
    })));
    let replaced = folder.0.enter().unwrap().publish_over(file, "floor");
    assert!(matches!(replaced, Err(KeptStorageError::Unflushed(_))));
    assert_eq!(folder.size().bytes(), Some(3));
}

/// A write that fails partway leaves the bytes that it wrote in the file, and
/// the folder's size counts them.
#[tokio::test]
async fn the_size_follows_a_write_that_failed_partway() {
    let kept = kept(12).await;
    let folder = &kept.folder;
    let session = folder.0.enter().unwrap().create("uploads/1").unwrap();
    let path = folder.path().join("uploads/1");
    folder.test_hook(Some(Arc::new(move |step| {
        if step == KeptStorageStep::Write {
            fs::write(&path, b"12")?;
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    })));
    folder.write_at(&session, 0, b"1234").unwrap_err();
    assert_eq!(folder.size().bytes(), Some(2));
    folder.cut(&session, 5).unwrap();
    assert_eq!(folder.size().bytes(), Some(2));
    folder.cut(&session, 1).unwrap();
    assert_eq!((folder.size().bytes(), session.size().unwrap()), (Some(1), 1));
    folder.0.enter().unwrap().remove("uploads/1").unwrap();
    assert_eq!(folder.size().bytes(), Some(0));
}

/// A replacement in place leaves the storage where it is, and both its
/// loading and its swapped-in installation use it.
#[tokio::test]
async fn a_replacement_leaves_the_storage_in_place() {
    use crate::files::{Registration, ReplacedBy};
    let Kept { _temp, layout, store, lock, folder } = kept(10).await;
    publish(&folder, "a", b"slot", "seq/1");
    std::fs::write(store.database_path(), b"old database").unwrap();
    drop(lock);
    let replacement = layout
        .begin_replacement(store.id(), ReplacedBy::Restore, Registration::ReplacesOld, &UuidIds)
        .await
        .unwrap();
    let loading = replacement.directory();
    let loading_lock = loading.lock_for_open().await.unwrap();
    std::fs::write(loading.database_path(), b"new database").unwrap();
    let folder = replacement.kept_storage().expect("the replacement holds the store's lock");
    assert_eq!(read(&folder, "seq/1").as_deref(), Some(b"slot".as_slice()));
    publish(&folder, "a", b"registration", "seq/2");
    drop(loading_lock);
    replacement.swap("Household".into()).unwrap();
    assert!(replacement.kept_storage().is_none());
    assert!(matches!(folder.0.enter().map(drop), Err(KeptStorageError::NotWriting)));
    let lock = replacement.directory().lock_for_open().await.unwrap();
    for (name, bytes) in [("seq/1", b"slot".as_slice()), ("seq/2", b"registration")] {
        assert_eq!(read(&lock.kept_storage(), name).as_deref(), Some(bytes));
    }
    let archive = store.path.join(replacement.discarded_device_name());
    assert!(archive.is_dir() && !archive.join(KEPT_STORAGE).exists());
}
