use super::*;
use crate::clock::HANG_GUARD;
use crate::files::StoreDirAccess;
use crate::files::StoreDirectories;
use crate::files::StoreLockProbe;
use crate::id_source::UuidIds;
use uuid::Uuid;

#[test]
fn deletion_holds_only_sibling_locks_and_removes_them_after_the_directory() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let lock = store.lock_for_deletion().unwrap().unwrap();
    let stores = root.path().join("stores");
    let paths = [
        format!(".{id}.lock"),
        format!(".{id}.readers.lock"),
        format!(".coven-bootstrap-{id}.lock"),
    ]
    .map(|name| stores.join(name));
    for path in &paths {
        assert!(path.is_file(), "the held lock must be beside the store");
        let file = OpenOptions::new().read(true).write(true).open(path).unwrap();
        assert!(matches!(
            FileLock::try_lock(file, LockMode::Exclusive),
            Err(TryLockError::WouldBlock)
        ));
    }
    let mut contents: Vec<_> = std::fs::read_dir(&lock.store.directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    contents.sort();
    assert_eq!(contents, ["cache", "files", "settings.json"]);
    lock.remove_directory(None).unwrap();
    for path in &paths {
        assert!(!path.exists());
    }
    assert_eq!(store_entries(&stores), 0);
}

#[test]
fn a_second_writer_is_refused_until_the_first_guard_drops() {
    let directory = tempfile::tempdir().unwrap();
    let layout =
        StoreDirectories::new(directory.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let guard = store.lock_exclusive().unwrap();
    let second = layout.store_dir(&id);
    assert!(
        matches!(second.lock_exclusive(), Err(StoreLockError::AlreadyOpen(found)) if found == id)
    );
    // The read-only opening path reads settings alongside a writer, without
    // touching or acquiring the exclusive lock.
    assert_eq!(second.settings().unwrap().id, id);
    drop(guard);
    let next_guard = second.lock_exclusive().unwrap();
    assert!(matches!(store.lock_exclusive(), Err(StoreLockError::AlreadyOpen(_))));
    drop(next_guard);
    store.lock_exclusive().unwrap();
}

#[test]
fn a_missing_store_is_an_io_error_and_is_not_created_by_locking() {
    let directory = tempfile::tempdir().unwrap();
    let store =
        StoreDirectories::new(directory.path().to_owned(), crate::task::HeardBugs::shared())
            .store_dir(&StoreId(Uuid::nil()));
    assert!(
        matches!(store.lock_exclusive(), Err(StoreLockError::File(FileError::Io { source, .. })) if source.downcast_ref::<std::io::Error>().unwrap().kind() == std::io::ErrorKind::NotFound)
    );
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn dropping_the_guard_unlocks_even_while_an_inherited_handle_survives() {
    let directory = tempfile::tempdir().unwrap();
    let layout =
        StoreDirectories::new(directory.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let guard = store.lock_exclusive().unwrap();
    // A fork before exec retains a reference to this same open file. Duplicating
    // it makes that descriptor lifetime deterministic without racing a process.
    let inherited = guard.store._file.inherited_file();
    drop(guard);
    let next = store.lock_exclusive().unwrap();
    drop(inherited);
    assert!(matches!(store.lock_exclusive(), Err(StoreLockError::AlreadyOpen(_))));
    drop(next);
    store.lock_exclusive().unwrap();
}

#[test]
fn only_the_matching_lock_can_authorize_open() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let first = layout.create_store_dir(StoreId(Uuid::from_u128(1)), &UuidIds).unwrap();
    let second = layout.create_store_dir(StoreId(Uuid::from_u128(2)), &UuidIds).unwrap();
    let lock = first.lock_exclusive().unwrap();
    crate::files::verify_lock(&first, &lock).unwrap();
    assert!(matches!(
        crate::files::verify_lock(&second, &lock),
        Err(StoreLockError::WrongDirectory(_))
    ));
}

#[test]
fn deletion_requires_the_lock_and_retries_an_unpublished_directory() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let lock = store.lock_exclusive().unwrap();
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_))));
    // An interrupted removal has already unpublished its directory.
    let destination = deletion_path(&lock.store.directory, id);
    std::fs::rename(&lock.store.directory, &destination).unwrap();
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_))));
    assert!(matches!(
        layout.create_store_dir(id, &UuidIds),
        Err(crate::files::DirectoryCreationError::AlreadyExists(_))
    ));
    drop(lock);
    store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
    assert!(store.lock_for_deletion().unwrap().is_none());
    assert!(!destination.exists());
    assert_eq!(store_entries(&root.path().join("stores")), 0);
}

#[test]
fn readers_coexist_with_the_writer_but_all_must_close_before_deletion() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let first = store.lock_read_only().unwrap();
    let second = store.lock_read_only().unwrap();
    let writer = store.lock_exclusive().unwrap();
    drop(writer);
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_))));
    drop(first);
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_))));
    drop(second);
    let deletion = store.lock_for_deletion().unwrap().unwrap();
    assert!(matches!(store.lock_read_only(), Err(StoreLockError::AlreadyOpen(_))));
    assert!(matches!(store.lock_exclusive(), Err(StoreLockError::AlreadyOpen(_))));
    deletion.remove_directory(None).unwrap();
}

fn deletion_retries_with_its_directory_gone_before_id_reuse(removed_locks: usize) {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let deletion = store.lock_for_deletion().unwrap().unwrap();
    let path = deletion.store.directory.clone();
    let paths = deletion_lock_paths(&path, id);
    // Interruption after removing the directory, before removing all locks.
    std::fs::remove_dir_all(&path).unwrap();
    drop(deletion);
    for path in paths.iter().take(removed_locks) {
        std::fs::remove_file(path).unwrap();
    }
    assert!(matches!(
        layout.create_store_dir(id, &UuidIds),
        Err(crate::files::DirectoryCreationError::AlreadyExists(_))
    ));
    store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
    assert!(store.lock_for_deletion().unwrap().is_none());
    assert_eq!(store_entries(&root.path().join("stores")), 0);
    let replacement = layout.create_store_dir(id, &UuidIds).unwrap();
    let writer = replacement.lock_exclusive().unwrap();
    assert!(matches!(store.lock_exclusive(), Err(StoreLockError::AlreadyOpen(_))));
    drop(writer);
}

crate::test_cases! {
    test;
    deletion_retries_with_its_directory_gone_before_id_reuse;
    deletion_retries_with_its_directory_gone_and_both_lock_files_left(0);
    deletion_retries_with_its_directory_and_one_lock_file_gone(1);
    deletion_retries_with_its_directory_and_both_lock_files_gone(2);
}

#[test]
fn failed_unpublication_keeps_the_store_and_its_locks_for_retry() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let deletion = store.lock_for_deletion().unwrap().unwrap();
    let path = deletion.store.directory.clone();
    let destination = deletion_path(&path, id);
    std::fs::create_dir(&destination).unwrap();
    assert!(matches!(
        deletion.remove_directory(None),
        Err(FileError::Io { operation: "unpublish store", .. })
    ));
    assert!(path.is_dir());
    for path in lock_paths(&path, id) {
        assert!(path.is_file());
    }
    std::fs::remove_dir(&destination).unwrap();
    store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
    assert!(store.lock_for_deletion().unwrap().is_none());
}

/// A bootstrap that holds its lock before making the directory refuses
/// deletion before deletion creates any other lock file for its id. Once it
/// stops without making the directory, deletion removes its lock file.
#[test]
fn a_bootstrap_lock_without_its_store_is_refused_while_held_then_removed() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let stores = root.path().join("stores");
    std::fs::create_dir(&stores).unwrap();
    let path = stores.join(id.to_string());
    let bootstrap = lock_bootstrap(&path, id).unwrap();
    let store = layout.store_dir(&id);
    assert!(matches!(
        store.lock_for_deletion(),
        Err(StoreLockError::AlreadyOpen(found)) if found == id
    ));
    assert_eq!(store_entries(&stores), 1);
    drop(bootstrap);
    store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
    assert_eq!(store_entries(&stores), 0);
    assert!(store.lock_for_deletion().unwrap().is_none());
}

#[cfg(unix)]
#[test]
fn deleting_a_store_link_never_removes_its_target() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let stores = root.path().join("stores");
    std::fs::create_dir(&stores).unwrap();
    let path = stores.join(id.to_string());
    std::os::unix::fs::symlink(outside.path(), &path).unwrap();
    let store = layout.store_dir(&id);
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::File(_))));
    assert!(outside.path().exists());
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

/// Lock acquisition and lock-file removal wait for the layout lock, so nobody
/// locks a lock file between its release and its removal (E1).
#[tokio::test]
async fn lock_file_removal_and_new_locks_wait_for_the_layout_lock() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(1));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let stores = root.path().join("stores");
    let paths = [
        format!(".{id}.lock"),
        format!(".{id}.readers.lock"),
        format!(".coven-bootstrap-{id}.lock"),
    ]
    .map(|name| stores.join(name));
    let other = layout.create_store_dir(StoreId(Uuid::from_u128(2)), &UuidIds).unwrap();
    let deletion = store.lock_for_deletion().unwrap().unwrap();

    let layout_lock = lock_layout(&stores).unwrap();
    let removal_waits = crate::files::when_reached(&super::layout_lock(&stores));
    let (removed, finished) = std::sync::mpsc::channel();
    let remover = std::thread::spawn(move || {
        removed.send(deletion.remove_directory(None)).unwrap();
    });
    crate::clock::within(removal_waits).await.unwrap().unwrap();
    // Waiting on the layout lock, the removal has reported nothing and
    // removed nothing.
    assert_eq!(
        finished.try_recv().map(|_| ()),
        Err(std::sync::mpsc::TryRecvError::Empty),
        "removal went ahead of the layout lock"
    );
    for path in &paths {
        assert!(path.is_file(), "{path:?} was removed under the layout lock");
    }
    let opening_waits = crate::files::when_reached(&super::layout_lock(&stores));
    let opening = tokio::spawn(async move { other.lock_for_open().await });
    crate::clock::within(opening_waits).await.unwrap().unwrap();
    assert!(!opening.is_finished(), "a new lock was taken under the layout lock");

    drop(layout_lock);
    finished.recv_timeout(HANG_GUARD).unwrap().unwrap();
    remover.join().unwrap();
    drop(crate::clock::within(opening).await.unwrap().unwrap().unwrap());
    for path in &paths {
        assert!(!path.exists(), "{path:?}");
    }
}
