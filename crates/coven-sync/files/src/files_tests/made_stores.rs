//! The stores a test process makes once, which the fixtures copy.

use super::*;

/// The files of a new device's store with `namespaces`, closed once its
/// creation applied, at the Unix epoch, which no fixture's clock is before:
/// every write reads through slot 1 (§7.1).
async fn made_store(namespaces: Vec<Namespace>) -> StoreFiles {
    let root = tempfile::tempdir().unwrap();
    let ids: IdSourceRef = Arc::new(UuidIds);
    let clock: ClockRef = Arc::new(ClosureClock(|| SystemTime::UNIX_EPOCH));
    let directory =
        StoreDirectories::new(root.path().to_owned(), coven_foundation::task::HeardBugs::shared())
            .create_store_dir(STORE, ids.as_ref())
            .unwrap();
    let database = builder(&directory, &ids, &clock, &namespaces).open().await.unwrap();
    coven_sync_base::test_support::apply_creation(
        &database,
        directory.id(),
        directory.settings().unwrap().device_id,
        &coven_format::test_utils::identity(),
    )
    .await;
    database.close().await.unwrap();
    directory.read_files().unwrap()
}

/// One device's store for each provenance its `files` can hold, which a test
/// process makes the first time a fixture copies it.
pub(super) struct MadeStores {
    app_provided: tokio::sync::OnceCell<StoreFiles>,
    user_provided: tokio::sync::OnceCell<StoreFiles>,
}
impl MadeStores {
    pub(super) const fn new() -> Self {
        Self {
            app_provided: tokio::sync::OnceCell::const_new(),
            user_provided: tokio::sync::OnceCell::const_new(),
        }
    }
    /// The closed store whose `files` hold files of `provenance`.
    pub(super) async fn of(&self, provenance: &Provenance) -> &StoreFiles {
        let made = match provenance {
            Provenance::AppProvided => &self.app_provided,
            Provenance::UserProvided => &self.user_provided,
        };
        made.get_or_init(|| made_store(namespaces(provenance.clone()))).await
    }
}
