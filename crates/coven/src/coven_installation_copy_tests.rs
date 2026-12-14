use super::*;
use crate::{CovenError, UuidIds};
use std::sync::Arc;

/// A store created in `installation` and closed.
async fn closed_store(installation: &Coven) -> StoreId {
    installation.create_closed_store("Household", Arc::new(UuidIds)).await.unwrap().id()
}

async fn open(installation: &Coven, store: StoreId) -> Result<crate::CovenHandle, CovenError> {
    installation
        .builder()
        .synced_tables(Vec::new())
        .migrations(Vec::new())
        .open(store, |_| ())
        .await
}

/// Another installation opens each store of the installation its copy was
/// taken of, with that installation's keys (api.md E1).
#[tokio::test]
async fn a_copy_s_stores_open_in_the_installation_it_is_written_into() {
    let (source_dir, copy_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let source = Coven::in_memory(source_dir.path().into());
    let store = closed_store(&source).await;

    let installation = Coven::in_memory(copy_dir.path().into());
    assert!(open(&installation, store).await.is_err());
    installation.add_copy(&source.copy().await.unwrap()).unwrap();

    let handle = open(&installation, store).await.unwrap();
    assert_eq!(handle.store_id(), store);
    handle.close().await.unwrap();
    open(&source, store).await.unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_copy_refuses_a_store_the_installation_holds() {
    let root = tempfile::tempdir().unwrap();
    let installation = Coven::in_memory(root.path().into());
    let store = closed_store(&installation).await;
    let copy = installation.copy().await.unwrap();

    let refused = installation.add_copy(&copy).unwrap_err();

    assert!(matches!(
        refused,
        InstallationCopyError::Directory(DirectoryCreationError::AlreadyExists(held)) if held == store
    ));
}

#[tokio::test]
async fn a_copy_refuses_an_installation_whose_store_is_open() {
    let root = tempfile::tempdir().unwrap();
    let installation = Coven::in_memory(root.path().into());
    let store = closed_store(&installation).await;
    let handle = open(&installation, store).await.unwrap();

    let refused = installation.copy().await.err().unwrap();

    assert!(matches!(
        refused,
        InstallationCopyError::Lock(StoreLockError::AlreadyOpen(held)) if held == store
    ));
    handle.close().await.unwrap();
}
