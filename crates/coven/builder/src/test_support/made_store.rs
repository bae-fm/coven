//! A store on its storage that a test process makes once and copies for each
//! test that starts from it.
use super::*;
use coven_storage::test_utils::MemoryCopy;
use std::future::Future;

/// One closed store with what its storage held, a static of the tests that
/// start from it: the first copy makes it, and a copy asked for meanwhile
/// waits for it. Every copy is the same store: the same ids and the same
/// keys.
pub struct MadeStore(tokio::sync::OnceCell<(InstallationCopy, MemoryCopy)>);

impl MadeStore {
    /// A store no test has asked for yet.
    pub const fn new() -> Self {
        Self(tokio::sync::OnceCell::const_new())
    }

    /// Write a copy of this store into `app` and of what its storage held into
    /// `storage`, both new, and return the closed store's directory. The first
    /// call makes the store with `make`, which closes it and copies its
    /// installation and its storage.
    pub async fn copy<F: Future<Output = (InstallationCopy, MemoryCopy)>>(
        &self,
        app: &Coven,
        storage: &MemoryStorage,
        make: impl FnOnce() -> F,
    ) -> StoreDir {
        let (installation, held) = self.0.get_or_init(|| Box::pin(make())).await;
        app.add_copy(installation).unwrap();
        storage.hold(held).await;
        let stores = app.stores().await.unwrap();
        let [store] = stores.as_slice() else { panic!("one store was made: {stores:?}") };
        app.store_dir(&store.id())
    }
}
