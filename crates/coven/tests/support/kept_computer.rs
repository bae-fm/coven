//! Ana's computer, which keeps the Household store, for tests of a store that
//! a computer keeps.

use crate::photo_rows::with_photos;
use coven::*;
use coven_builder::test_support::*;
use tokio::sync::OnceCell;

/// What opens a store with a table of photos, on the storage its location
/// names.
pub(crate) fn builder(app: &Coven) -> CovenBuilder {
    with_photos(app.builder())
}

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

/// The photo `id` as the store's storage has it, read with no copy of it in
/// the cache.
pub(crate) async fn read_from_storage(handle: &CovenHandle, id: &'static str) -> Vec<u8> {
    let file: FileId = handle
        .read(move |sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT file FROM photos WHERE id=?1",
                [id],
                |row| row.get(0),
            )?)
        })
        .await
        .unwrap();
    handle.evict_file(file).await.unwrap();
    let file = handle.file_ref(file).await.unwrap();
    handle.read_file(&file, &FileLease::for_test().await).await.unwrap()
}
