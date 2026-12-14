//! What the store keeps on this device, read from coven's tables (§17.8,
//! §19.3): the store's database files, the declared namespaces with their
//! budgets, and the archives resets kept, as one read and as they change.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_database::Namespace;
use coven_foundation::clock::FixedClock;
use coven_foundation::files::StoreDirAccess;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::Storage;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

struct Fixture {
    app: Coven,
    clock: Arc<FixedClock>,
    connector: Arc<Connector>,
    storage: Arc<MemoryStorage>,
    directory: StoreDir,
    _root: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let storage = Arc::new(MemoryStorage::builder().clock(clock.clone()).build().unwrap());
        let directory = app.create_closed_store("Kept", Arc::new(UuidIds)).await.unwrap();
        let connector = Connector::new(storage.clone());
        Self { app, clock, connector, storage, directory, _root: root }
    }

    fn builder(&self) -> CovenBuilder {
        self.app
            .builder()
            .clock(self.clock.clone())
            .storage_connector(self.connector.clone())
            .namespaces(vec![Namespace::new("files", Provenance::AppProvided, 123)])
            .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
            .migrations(vec![Migration::addition(
                1,
                "notes",
                "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,body TEXT NOT NULL)",
            )])
    }

    /// Set the store up on the fixture's storage, as a reset needs, and
    /// close it.
    async fn connect(&self) {
        let handle = self.open().await;
        handle
            .setup_s3_storage(
                self.storage.config(),
                "member-key".into(),
                SecretText::new("secret".into()),
                |_| {},
            )
            .await
            .unwrap();
        handle.close().await.unwrap();
    }

    async fn open(&self) -> CovenHandle {
        self.builder().open(self.directory.id(), |_| ()).await.unwrap()
    }

    /// Reset the store's device, which moves the installation it had into an
    /// archive, and return the open replacement.
    async fn reset(&self) -> CovenHandle {
        self.builder().reset_device(self.directory.id(), "Replacement", |_| ()).await.unwrap()
    }

    fn folder(&self) -> PathBuf {
        self.directory.database_path().parent().unwrap().to_owned()
    }

    fn archives(&self) -> Vec<PathBuf> {
        let folder = self.directory.database_path().parent().unwrap().to_owned();
        let mut found: Vec<PathBuf> = std::fs::read_dir(folder)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name().unwrap().to_str().unwrap().starts_with("discarded-device-")
            })
            .collect();
        found.sort();
        found
    }
}

/// The live query's next value, failing the test if it doesn't come in time
/// or comes as an error.
async fn next(bytes: &mut LiveQuery<LocalBytes, CovenError>) -> LocalBytes {
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, bytes.next_inline())
        .await
        .expect("the live query answers in time")
        .expect("the live query is open")
        .unwrap()
}

/// The sizes of every file under `path`.
fn tree(path: &std::path::Path) -> u64 {
    let metadata = std::fs::symlink_metadata(path).unwrap();
    if metadata.is_file() {
        return metadata.len();
    }
    std::fs::read_dir(path).unwrap().map(|entry| tree(&entry.unwrap().path())).sum()
}

/// The sizes of the store's two database files on disk, without their WALs.
fn library(folder: &std::path::Path) -> u64 {
    ["store.db", "inputs.db"].iter().map(|file| tree(&folder.join(file))).sum()
}

#[tokio::test]
async fn the_library_is_the_database_files_as_their_checkpoints_left_them() {
    let f = Fixture::new().await;
    let handle = f.open().await;
    std::fs::write(f.folder().join("cache").join("cached"), vec![0; 1000]).unwrap();
    let measured = handle.local_bytes().await.unwrap();
    assert_eq!(measured.library, library(&f.folder()));
    assert!(measured.library > 0);
    assert_eq!(
        measured.namespaces,
        [NamespaceBytes { namespace: "files".into(), budget: 123, cached: 0, pinned: 0 }]
    );
    assert_eq!(measured.pinning, 0);
    assert_eq!(measured.before_reset, None);
    handle.close().await.unwrap();
}

#[tokio::test]
async fn the_archives_a_reset_kept_are_measured_until_they_are_deleted() {
    let f = Fixture::new().await;
    f.connect().await;
    f.reset().await.close().await.unwrap();
    let handle = f.reset().await;
    let kept: u64 = f.archives().iter().map(|archive| tree(archive)).sum();
    assert!(kept > 0);
    let measured = handle.local_bytes().await.unwrap();
    assert_eq!(measured.before_reset, Some(kept));
    assert_eq!(measured.library, library(&f.folder()), "the archives are not the library");
    let mut bytes = handle.subscribe_local_bytes();
    let first = next(&mut bytes).await;
    assert_eq!(first.before_reset, Some(kept));
    handle.delete_discarded_devices().await.unwrap();
    let after = next(&mut bytes).await;
    assert_eq!(after.before_reset, None);
    assert_eq!(handle.local_bytes().await.unwrap().before_reset, None);
    handle.close().await.unwrap();
}

#[tokio::test]
async fn a_budget_change_reaches_the_live_query() {
    let f = Fixture::new().await;
    let handle = f.open().await;
    let mut bytes = handle.subscribe_local_bytes();
    assert_eq!(next(&mut bytes).await.namespaces[0].budget, 123);
    handle.set_cache_budget("files", 77).await.unwrap();
    assert_eq!(next(&mut bytes).await.namespaces[0].budget, 77);
    handle.close().await.unwrap();
}
