//! Ana's computer, which keeps the Household store, for tests of a store that
//! a computer keeps.

use crate::photo_storage::builder;
use coven::*;
use coven_builder::test_support::*;
use tokio::sync::OnceCell;

/// Ana's computer, which keeps the Household store.
pub(crate) struct Computer {
    pub(crate) app: Coven,
    pub(crate) directory: StoreDir,
    pub(crate) _root: tempfile::TempDir,
}

impl Computer {
    /// The store, created and closed, with no storage set up.
    pub(crate) async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let directory = closed_store(&app).await;
        Self { app, directory, _root: root }
    }

    /// The store, set up to be kept here, and closed: a copy of one that this
    /// process sets up once, whose files include the storage folder.
    pub(crate) async fn kept() -> Self {
        static MADE: OnceCell<InstallationCopy> = OnceCell::const_new();
        let made = MADE
            .get_or_init(|| async {
                let computer = Self::new().await;
                let handle = computer.open().await;
                handle.setup_own_computer_storage(|_| {}).await.unwrap();
                handle.close().await.unwrap();
                computer.app.copy().await.unwrap()
            })
            .await;
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        app.add_copy(made).unwrap();
        let stores = app.stores().await.unwrap();
        let [store] = stores.as_slice() else { panic!("one store was made: {stores:?}") };
        let directory = app.store_dir(&store.id());
        Self { app, directory, _root: root }
    }

    /// The store, set up to be kept here, open and syncing.
    pub(crate) async fn keeping() -> (Self, CovenHandle) {
        let computer = Self::kept().await;
        let handle = computer.open().await;
        handle.start_sync().await.unwrap();
        (computer, handle)
    }

    pub(crate) async fn open(&self) -> CovenHandle {
        builder(&self.app).open(self.directory.id(), |_| ()).await.unwrap()
    }
}
