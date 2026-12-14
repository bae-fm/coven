//! What a test of one part of the storage connections builds from: one
//! store's database alone.

use coven_database::{DatabaseBuilder, Migration, StoreDatabase};
use coven_foundation::files::{StoreDir, StoreDirectories};
use coven_foundation::id_source::{SequentialIds, StoreId};
use coven_foundation::task::HeardBugs;
use std::sync::Arc;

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
    /// A new store with one local table and no sync history.
    pub async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let bugs = HeardBugs::shared();
        let id = StoreId(uuid::Uuid::from_u128(1));
        let directory = StoreDirectories::new(root.path().to_owned(), bugs.clone())
            .create_store_dir(id, &SequentialIds::new())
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
