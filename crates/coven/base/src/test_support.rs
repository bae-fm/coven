//! What tests of one store's storage owners are built from: a database alone
//! for a test of one part, and every owner of one store on in-memory storage
//! for a test of the storage connections.

use coven_database::{
    DatabaseBuilder, FileColumn, Migration, Namespace, Provenance, RowIdentity, StoreDatabase,
    SyncedTable,
};
use coven_foundation::clock::within;
use coven_foundation::files::{StoreDir, StoreDirectories, StoreFiles};
use coven_foundation::id_source::{SequentialIds, StoreId};
use coven_foundation::task::HeardBugs;
use coven_storage::{DropboxLocation, FolderLabel, StorageConfig};
use coven_sync::{LastPass, RetryAnswer, RetryOutcome};
use std::sync::Arc;

mod connector;
mod setup_probes;
mod store_fixture;
pub use connector::{Clients, TrackingConnector};
pub use store_fixture::{fixture_clock, memory_storage, ClosedStore, StoreFixture};

/// What a retry came to, within the test's patience.
pub async fn answer(answer: RetryAnswer) -> RetryOutcome {
    within(answer).await.expect("the retry was answered")
}

/// Whether the last pass is one that failed or reached no provider.
pub fn failed(last: &Option<LastPass>) -> bool {
    matches!(last, Some(LastPass::Failed { .. } | LastPass::Offline { .. }))
}

/// The synced tables of a store on in-memory storage.
pub fn synced_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("covers", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
    ]
}

/// The file namespaces of a store on in-memory storage.
pub fn namespaces() -> Vec<Namespace> {
    vec![Namespace::new("covers", Provenance::AppProvided, 1 << 30)]
}

/// The migrations of a store on in-memory storage.
pub fn migrations() -> Vec<Migration> {
    vec![
        Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,body TEXT NOT NULL)",
        ),
        Migration::addition(
            2,
            "covers",
            "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        ),
    ]
}

/// `location` recording the account `label`.
pub fn labelled(mut location: StorageConfig, label: &str) -> StorageConfig {
    match &mut location {
        StorageConfig::Dropbox { account_label, .. }
        | StorageConfig::OneDrive { account_label, .. } => *account_label = Some(label.into()),
        _ => panic!("OAuth location"),
    }
    location
}

/// `location` as setup records it, with the account and folder it read; the
/// folder opens where the memory provider says it does.
pub fn recorded(location: StorageConfig, account: &str, folder: &str) -> StorageConfig {
    let mut location = labelled(location, account);
    let id = match &location {
        StorageConfig::Dropbox { location: DropboxLocation::AppFolder, .. } => None,
        StorageConfig::Dropbox {
            location: DropboxLocation::SharedFolder { namespace_id }, ..
        } => Some(namespace_id),
        StorageConfig::OneDrive { folder_id, .. } => Some(folder_id),
        _ => panic!("an OAuth location"),
    };
    let label = id.map(|id| FolderLabel {
        name: folder.into(),
        web_url: format!("https://storage.example.test/folders/{id}")
            .parse()
            .expect("a folder's address"),
    });
    match &mut location {
        StorageConfig::Dropbox { folder_label, .. }
        | StorageConfig::OneDrive { folder_label, .. } => *folder_label = label,
        _ => panic!("an OAuth location"),
    }
    location
}

/// One store's database alone, for a test of a part of the storage
/// connections.
pub struct TestStore {
    _root: tempfile::TempDir,
    /// The store's directory.
    pub directory: StoreDir,
    /// The store's id.
    pub id: StoreId,
    /// The open database.
    pub database: StoreDatabase,
    /// The app's bug sink, which keeps every bug it hears of.
    pub bugs: Arc<HeardBugs>,
}

impl TestStore {
    /// A store with one local table and no sync history: a copy of the one
    /// this test process made.
    pub async fn new() -> Self {
        static MADE: tokio::sync::OnceCell<StoreFiles> = tokio::sync::OnceCell::const_new();
        let id = StoreId(uuid::Uuid::from_u128(1));
        let made = MADE
            .get_or_init(|| async {
                let root = tempfile::tempdir().unwrap();
                let directory = StoreDirectories::new(root.path().to_owned(), HeardBugs::shared())
                    .create_store_dir(id, &SequentialIds::new())
                    .unwrap();
                open_local(directory.clone()).await.close().await.unwrap();
                directory.read_files().unwrap()
            })
            .await;
        let root = tempfile::tempdir().unwrap();
        let bugs = HeardBugs::shared();
        let directory = StoreDirectories::new(root.path().to_owned(), bugs.clone())
            .publish_store_files(id, made)
            .unwrap();
        let database = open_local(directory.clone()).await;
        Self { _root: root, directory, id, database, bugs }
    }

    /// Close the database and open it again, as the app's next launch does.
    pub async fn reopen(self) -> Self {
        let Self { _root, directory, id, database, bugs } = self;
        database.close().await.unwrap();
        let database = open_local(directory.clone()).await;
        Self { _root, directory, id, database, bugs }
    }
}

async fn open_local(directory: StoreDir) -> StoreDatabase {
    DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .synced_tables(vec![])
        .migrations(vec![Migration::addition(1, "local", "SELECT 1")])
        .open()
        .await
        .unwrap()
}
