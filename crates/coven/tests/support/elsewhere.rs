//! A device of the store on another installation, for tests of a store that
//! several devices reach over a network.

use coven::*;
use coven_builder::test_support::*;

/// Another device of the store.
pub(crate) struct Elsewhere {
    pub(crate) app: Coven,
    pub(crate) handle: CovenHandle,
    pub(crate) _root: tempfile::TempDir,
}

/// An installation of the app with no store yet.
pub(crate) fn installation() -> (Coven, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    (Coven::in_memory(root.path().into()), root)
}

impl Elsewhere {
    pub(crate) async fn syncing(app: Coven, root: tempfile::TempDir, handle: CovenHandle) -> Self {
        handle.start_sync().await.unwrap();
        passed(&handle).await;
        Self { app, handle, _root: root }
    }

    /// Ana's phone, restored from the code that her Mac shows, where `builder`
    /// opens the store.
    pub(crate) async fn restored_with(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
    ) -> Self {
        let code = mac.restore_code().await.unwrap();
        let (app, root) = installation();
        let (builder, cancel) = (builder(&app), uncancelled());
        let handle =
            restore_from_code(builder, &code, None, "Ana’s phone", |_| {}, &cancel).await.unwrap();
        Self::syncing(app, root, handle).await
    }

    /// Close the store, and then delete the installation.
    pub(crate) async fn close(self) {
        let Self { app, handle, _root } = self;
        handle.close().await.unwrap();
        drop((app, _root));
    }
}
