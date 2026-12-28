//! A store on in-memory S3 with a table of photos, for tests of what moves
//! their files.

use coven::*;
use coven_builder::test_support::*;
use coven_database::Namespace;
use coven_storage::test_utils::MemoryStorage;
use coven_storage::ObjectPath;
use coven_storage::Storage;
use std::sync::Arc;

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
    app.builder()
        .storage_connector(Connector::new(memory.clone()))
        .synced_tables(vec![
            SyncedTable::new("photos", RowIdentity::SharedKey).file_column(FileColumn::new("file"))
        ])
        .namespaces(vec![Namespace::new("photos", Provenance::AppProvided, 1 << 30)])
        .migrations(vec![Migration::addition(
            1,
            "photos",
            "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
        )])
}

/// Stage `bytes` for a new photo row and return its file.
pub(crate) async fn photo(handle: &CovenHandle, id: &str, bytes: Vec<u8>) -> FileRef {
    let key = id.to_string();
    let file = handle
        .test_staged_write(
            move |batch| Ok::<_, CovenError>(batch.put_file("photos", bytes, coven::Place::Cloud)),
            move |sql, file| {
                sql.execute("INSERT INTO photos(id,file) VALUES(?1,?2)", (key, file))?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    handle.file_ref(file).await.unwrap()
}

/// Let uploads go until the queue is empty, and return the file as stored,
/// with the path of its stored object.
pub(crate) async fn stored(handle: &CovenHandle, file: &FileRef) -> (FileRef, ObjectPath) {
    handle.set_uploads_paused(false).await.unwrap();
    let mut queue: coven::LiveQuery<_, coven::CovenError> = handle.subscribe(
        coven_database::test_utils::LiveSql::of("SELECT count(*) FROM coven_uploads", |r| {
            r.get::<_, i64>(0)
        })
        .one(),
    );
    while queue.next_inline().await.unwrap().unwrap() != 0 {}
    let file = handle.file_ref(file.id()).await.unwrap();
    let FilePlace::Cloud { location, .. } = file.place() else {
        panic!("the upload stored the photo");
    };
    let object = location.path(handle.store_id());
    (file, object)
}
