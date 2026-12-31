//! A store on in-memory S3 with a table of photos, for tests of what moves
//! their files.

use coven::*;
use coven_builder::test_support::*;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::Storage;
use std::sync::Arc;

#[path = "photo_rows.rs"]
mod photo_rows;
use photo_rows::with_photos;
pub(crate) use photo_rows::{photo, stored};

/// A store on in-memory S3 that takes one request up to `single_limit`
/// bytes and parts of `part_size`, with uploads paused and passes held: a copy
/// of the store the test process makes once.
pub(crate) async fn paused_store(
    single_limit: u64,
    part_size: usize,
) -> (tempfile::TempDir, Coven, Arc<MemoryStorage>, CovenHandle) {
    static MADE: MadeStore = MadeStore::new();
    let root = tempfile::tempdir().unwrap();
    let app = Coven::in_memory(root.path().into());
    let memory = Arc::new(
        MemoryStorage::builder()
            .clock(Arc::new(SystemClock))
            .transfer_limits(single_limit, part_size)
            .build()
            .unwrap(),
    );
    let make = || async {
        let root = tempfile::tempdir().unwrap();
        let app = Coven::in_memory(root.path().into());
        let memory =
            Arc::new(MemoryStorage::builder().clock(Arc::new(SystemClock)).build().unwrap());
        let handle = open(&app, &memory, &closed_store(&app).await).await;
        handle
            .setup_s3_storage(
                memory.config(),
                "key".into(),
                SecretText::new("secret".into()),
                |_| {},
            )
            .await
            .unwrap();
        handle.set_uploads_paused(true).await.unwrap();
        handle.close().await.unwrap();
        (app.copy().await.unwrap(), memory.copy().await)
    };
    let directory = MADE.copy(&app, &memory, make).await;
    let handle = open(&app, &memory, &directory).await;
    handle.start_sync().await.unwrap();
    passed(&handle).await;
    handle.test_hold_passes(true).await;
    (root, app, memory, handle)
}

pub(crate) async fn open(
    app: &Coven,
    memory: &Arc<MemoryStorage>,
    directory: &StoreDir,
) -> CovenHandle {
    builder(app, memory).open(directory.id(), |_| ()).await.unwrap()
}

/// What opens the store on `memory`.
pub(crate) fn builder(app: &Coven, memory: &Arc<MemoryStorage>) -> CovenBuilder {
    with_photos(app.builder().storage_connector(Connector::new(memory.clone())))
}
