//! A table of photos whose rows name their files, each shared or in a circle,
//! for tests of a store that has files.

use coven::*;
use coven_database::Namespace;
use coven_storage::ObjectPath;

/// `builder` with a table of photos, and one of gifts whose rows each name
/// their audience, declared and made. App bytes go in the namespace `photos`,
/// and a person's originals in `tracks`.
pub(crate) fn with_photos(builder: CovenBuilder) -> CovenBuilder {
    builder
        .synced_tables(vec![
            SyncedTable::new("photos", RowIdentity::SharedKey).file_column(FileColumn::new("file")),
            SyncedTable::new("gifts", RowIdentity::IndependentUuid)
                .audience_column("audience")
                .file_column(FileColumn::new("file")),
        ])
        .namespaces(vec![
            Namespace::new("photos", Provenance::AppProvided, 1 << 30),
            Namespace::new("tracks", Provenance::UserProvided, 1 << 30),
        ])
        .migrations(vec![Migration::addition(
            1,
            "photos",
            "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT);
             CREATE TABLE gifts(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL)",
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
