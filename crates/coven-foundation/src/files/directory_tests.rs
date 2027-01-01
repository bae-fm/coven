use super::*;
use crate::clock::HANG_GUARD;
use crate::files::StoreDirectories;
use crate::id_source::UuidIds;
use uuid::Uuid;

fn a_cancelled_write_retains_the_store_until_its_io_finishes(finish: bool) {
    use std::{future::Future, task::Poll};
    let runtime =
        tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).build().unwrap();
    runtime.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let layout =
            StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
        let store = layout.create_store_dir(StoreId(Uuid::from_u128(123)), &UuidIds).unwrap();
        let name = FileName::new("cancelled").unwrap();
        let mut writer = store.create_writer(FileArea::Cache, &name).unwrap();
        if finish {
            writer.append(b"queued bytes").await.unwrap();
        }
        let (started, ready) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            gate.recv_timeout(HANG_GUARD).unwrap();
        });
        ready.recv_timeout(HANG_GUARD).unwrap();
        let mut write = Box::pin(async move {
            if finish {
                writer.finish().await
            } else {
                writer.append(b"queued bytes").await
            }
        });
        std::future::poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(write);
        let refused = matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_)));
        release.send(()).unwrap();
        blocker.await.unwrap();
        // One blocking thread makes this a completion barrier for the queued write.
        tokio::task::spawn_blocking(|| {}).await.unwrap();
        assert!(refused, "cancelled I/O released the store before its file handle");
        assert_eq!(
            store.file(FileArea::Cache, &name).read_optional().unwrap().unwrap(),
            b"queued bytes"
        );
        store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
    });
}

crate::test_cases! {
    test;
    a_cancelled_write_retains_the_store_until_its_io_finishes;
    a_cancelled_append_retains_the_store_until_blocking_io_finishes(false);
    a_cancelled_finish_retains_the_store_until_blocking_io_finishes(true);
}

async fn a_streaming_writer_prevents_store_deletion(area: FileArea) {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(123));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let name = FileName::new("streamed").unwrap();
    let mut writer = store.create_writer(area, &name).unwrap();
    assert!(matches!(store.lock_for_deletion(), Err(StoreLockError::AlreadyOpen(_))));
    writer.append(b"kept bytes").await.unwrap();
    writer.finish().await.unwrap();
    assert_eq!(store.file(area, &name).read_optional().unwrap().unwrap(), b"kept bytes");
    store.lock_for_deletion().unwrap().unwrap().remove_directory(None).unwrap();
}

crate::test_cases! {
    tokio::test;
    a_streaming_writer_prevents_store_deletion;
    a_writer_of_an_app_provided_file_prevents_store_deletion_until_it_closes(FileArea::AppProvided);
    a_writer_of_a_cached_file_prevents_store_deletion_until_it_closes(FileArea::Cache);
}

#[test]
fn named_file_capabilities_stay_in_their_own_areas() {
    let directory = tempfile::tempdir().unwrap();
    let layout =
        StoreDirectories::new(directory.path().to_owned(), crate::task::HeardBugs::shared());
    let id = StoreId(Uuid::from_u128(123));
    let store = layout.create_store_dir(id, &UuidIds).unwrap();
    let name = FileName::new("attachment.data").unwrap();
    store.file(FileArea::AppProvided, &name).replace(b"app-provided").unwrap();
    store.file(FileArea::Cache, &name).replace(b"cache").unwrap();
    let storage = store.owned_file(StoreFile::StorageSettings);
    assert_eq!(storage.read_optional().unwrap(), None);
    storage.replace(b"provider-owned format").unwrap();
    let store_keys = store.owned_file(StoreFile::StoreKeys);
    let member_keys = store.owned_file(StoreFile::MemberKeys);
    store_keys.replace(b"store keys").unwrap();
    member_keys.replace(b"member keys").unwrap();
    assert_eq!(store_keys.read_optional().unwrap().unwrap(), b"store keys");
    assert_eq!(member_keys.read_optional().unwrap().unwrap(), b"member keys");
    assert_eq!(storage.read_optional().unwrap().unwrap(), b"provider-owned format");
    assert_eq!(
        store.file(FileArea::AppProvided, &name).read_optional().unwrap().unwrap(),
        b"app-provided"
    );
    assert_eq!(store.file(FileArea::Cache, &name).read_optional().unwrap().unwrap(), b"cache");
    assert_eq!(store.settings().unwrap().id, id);
    assert_eq!(store.database_path().file_name().unwrap(), "store.db");
    assert_eq!(store.id(), id);
}

#[test]
fn filenames_reject_path_traversal_and_platform_aliases() {
    for bad in [
        "",
        ".",
        "..",
        "/absolute",
        "../escape",
        "nested/file",
        r"nested\file",
        "C:drive",
        "nul",
        "NUL.txt",
        "com1.log",
        "LPT9",
        "trailing.",
        "trailing ",
        "nul\0byte",
        "with space",
        ".hidden",
    ] {
        assert!(FileName::new(bad).is_err(), "accepted {bad:?}");
    }
    assert_eq!(FileName::new("x".repeat(256)), Err(FileNameError::Length));
    for good in ["attachment", "sha256-0123456789", "chunk_42.data", "COM10", "file.name"] {
        assert!(FileName::new(good).is_ok(), "refused {good}");
    }
}

#[tokio::test]
async fn a_rebuild_directory_is_a_store_of_its_own_with_this_devices_settings() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let store = layout.create_store_dir(StoreId(Uuid::from_u128(5)), &UuidIds).unwrap();
    let scratch = store.rebuild_directory().await.unwrap();
    assert_eq!(scratch.id(), store.id());
    assert_eq!(scratch.settings().unwrap(), store.settings().unwrap());
    assert_ne!(scratch.database_path(), store.database_path());
    for area in FileArea::ALL {
        assert!(scratch.area_path(area).is_dir());
    }
    // The scratch is its own store: locking it leaves the real store's lock free.
    let scratch_lock = scratch.lock_exclusive().unwrap();
    drop(store.lock_exclusive().unwrap());
    drop(scratch_lock);
    store.remove_rebuild_directory().unwrap();
    assert!(!scratch.area_path(FileArea::Cache).exists());
    // Absent is removed.
    store.remove_rebuild_directory().unwrap();
}

#[tokio::test]
async fn a_rebuild_directory_replaces_one_a_crash_left() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let store = layout.create_store_dir(StoreId(Uuid::from_u128(6)), &UuidIds).unwrap();
    let left = store.rebuild_directory().await.unwrap();
    std::fs::write(left.area_path(FileArea::Cache).join("left"), b"left").unwrap();
    let again = store.rebuild_directory().await.unwrap();
    assert!(!again.area_path(FileArea::Cache).join("left").exists());
    store.remove_rebuild_directory().unwrap();
}

/// An earlier open's staging files go, with the files that SQLite keeps beside
/// them, and no other file of the store's folder goes.
#[test]
fn removing_staging_files_leaves_the_store_s_other_files() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreDirectories::new(root.path().to_owned(), crate::task::HeardBugs::shared());
    let store = layout.create_store_dir(StoreId(Uuid::from_u128(1)), &UuidIds).unwrap();
    store.remove_staging_databases().unwrap();
    let names = || {
        let folder = std::fs::read_dir(store.database_path().parent().unwrap()).unwrap();
        folder.map(|entry| entry.unwrap().file_name()).collect::<std::collections::BTreeSet<_>>()
    };
    std::fs::write(store.database_path(), b"the library").unwrap();
    std::fs::write(store.audience_database_path(), b"an index").unwrap();
    let kept = names();
    for number in [1, 12] {
        let path = store.staging_database_path(number);
        std::fs::write(&path, b"records").unwrap();
        std::fs::write(path.with_extension("db-journal"), b"a batch").unwrap();
    }
    store.remove_staging_database(1).unwrap();
    assert!(!store.staging_database_taken(1).unwrap());
    assert!(store.staging_database_taken(12).unwrap());
    // One that can't be deleted, as a folder can't, stays alone.
    let stuck = store.staging_database_path(3);
    std::fs::create_dir(&stuck).unwrap();
    std::fs::write(store.staging_database_path(4), b"records").unwrap();
    store.remove_staging_databases().unwrap_err();
    std::fs::remove_dir(&stuck).unwrap();
    assert_eq!(names(), kept);
}
