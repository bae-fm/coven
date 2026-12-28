//! A store whose rows each reference one file, the staged copies it leaves, and
//! the uploads that complete them.

use crate::test_support::TestStore;
use crate::StoreDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, FileColumn, Namespace, Provenance, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_foundation::id_source::FileId;

/// A synced table whose rows reference one file each, by id.
pub const SCHEMA: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT); CREATE INDEX files_file ON files(file)";

pub fn tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("files", RowIdentity::SharedKey).file_column(FileColumn::new("file"))]
}

pub fn namespaces(kind: Provenance) -> Vec<Namespace> {
    vec![Namespace::new("files", kind, 1 << 30)]
}

/// A store with `tables()` and one namespace, `files`, of this kind.
pub async fn open(store: &TestStore, kind: Provenance) -> StoreDatabase {
    store
        .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
        .namespaces(namespaces(kind))
        .open()
        .await
        .unwrap()
}

/// Stage `bytes` and point row `7` at it, inserting the row or updating it.
pub async fn stage(db: &StoreDatabase, bytes: Vec<u8>, insert: bool) -> Result<FileId, DbError> {
    db.staged_write::<_, _, _, _, coven_database_base::DbError>(
        move |batch| Ok(batch.put_file("files", bytes, coven_database_base::Place::Cloud)),
        move |sql, file| {
            sql.execute(
                if insert {
                    "INSERT INTO files(id,file) VALUES('7',?1)"
                } else {
                    "UPDATE files SET file=?1 WHERE id='7'"
                },
                [file],
            )?;
            Ok(file)
        },
    )
    .await
}

/// Every staged copy in the store's `files` folder, and every staging's
/// folder that holds none, which nothing should leave behind.
pub fn owned_paths(store: &TestStore) -> Vec<std::path::PathBuf> {
    let mut owned = Vec::new();
    for folder in std::fs::read_dir(store.database_path().parent().unwrap().join("files")).unwrap()
    {
        let folder = folder.unwrap().path();
        let copies: Vec<_> =
            std::fs::read_dir(&folder).unwrap().map(|copy| copy.unwrap().path()).collect();
        if copies.is_empty() {
            owned.push(folder);
        }
        owned.extend(copies);
    }
    owned
}

/// Complete every queued upload as confirmed storage would: its files switch
/// to the cloud, and the queue's owned copies are released.
pub async fn complete_uploads(db: &StoreDatabase) {
    let owner = crate::FileDatabase::new(db.clone());
    // Uploads no file waits for too: their attempts end the same way.
    let uploads = "SELECT id FROM _coven_file_uploads ORDER BY id";
    let ids = db.inspect_writer(|c, _| c.query(uploads, [], |r| r.get::<_, i64>(0)).unwrap());
    for id in ids {
        owner.complete_upload(id, ()).await.unwrap();
    }
}

/// Whether this device has a record of `file`.
pub fn has_record(db: &StoreDatabase, file: FileId) -> bool {
    let record = "SELECT EXISTS(SELECT 1 FROM main.coven_files WHERE id=?1)";
    db.inspect_writer(|c, _| c.query_row(record, [file], |r| r.get(0)).unwrap())
}

/// Record a cache entry of `size` bytes at `path`, for chunk 0 of the stored
/// object at `object_path` in the `files` namespace, last read at `read`.
pub fn cached(
    db: &StoreSql,
    object_path: &str,
    path: &str,
    size: i64,
    read: i64,
) -> Result<usize, coven_database_base::DbError> {
    coven_database_domains::files::cache_records::insert_fixture_entry(
        db,
        object_path,
        path,
        size,
        read,
    )
}

/// The file `photos` row `row` names.
pub async fn photo_file(db: &StoreDatabase, row: &'static str) -> FileId {
    db.read(move |sql| {
        Ok::<_, DbError>(sql.query_row("SELECT file FROM photos WHERE id=?1", [row], |r| r.get(0))?)
    })
    .await
    .unwrap()
}

/// Coven refuses, for the reason `expected`, a migration that declares
/// `trigger` on one of the tables the app may follow, in a store whose app's
/// tables `schema` makes.
pub async fn trigger_is_refused(schema: &'static str, trigger: &'static str, expected: DbError) {
    let store = TestStore::new();
    let error = store
        .builder(
            tables(),
            vec![
                Migration::addition(1, "files", schema),
                Migration::addition(2, "follow", trigger),
            ],
        )
        .open()
        .await
        .err()
        .expect("coven refuses the trigger");
    let error = crate::test_support::database_error(error);
    assert_eq!(error.to_string(), expected.to_string(), "{trigger}");
}

/// The refusal of the trigger `skip` on `table`, which runs before its change.
pub fn runs_too_early(table: &str) -> DbError {
    DbError::Schema(coven_database_base::SchemaError::TriggerTiming {
        trigger: "skip".into(),
        table: table.into(),
    })
}

/// The refusal of `trigger`, which writes the synced table `files`.
pub fn writes_a_synced_table(trigger: &str) -> DbError {
    DbError::TriggerTarget { trigger: trigger.into(), table: "files".into() }
}

/// The refusal of a trigger that reads or writes coven's `table`.
pub fn reaches_an_internal_table(table: &str) -> DbError {
    DbError::InternalTable { table: table.into() }
}

/// Whether `coven_upload_queue` holds exactly the files `coven_uploads` lists,
/// each with whether its upload's bytes are stored.
pub(crate) fn upload_queue_agrees(db: &crate::StoreDatabase) -> bool {
    db.inspect_writer(|writer, _| {
        writer
            .query_row(
                "SELECT NOT EXISTS(SELECT file,position FROM coven_upload_queue
                                   EXCEPT SELECT file,position FROM coven_uploads)
                    AND NOT EXISTS(SELECT file,position FROM coven_uploads
                                   EXCEPT SELECT file,position FROM coven_upload_queue)
                    AND NOT EXISTS(SELECT 1 FROM coven_upload_queue AS q
                                   JOIN _coven_file_uploads AS u ON u.id=q.position
                                   WHERE q.stored<>u.stored)",
                [],
                |r| r.get(0),
            )
            .unwrap()
    })
}

/// Whether `coven_pins` holds exactly what its source says.
pub(crate) fn pins_agree(db: &crate::StoreDatabase) -> bool {
    db.inspect_writer(|writer, _| {
        writer
            .query_row(
                "SELECT NOT EXISTS(SELECT * FROM coven_pins EXCEPT SELECT * FROM _coven_pin_source)
                    AND NOT EXISTS(SELECT * FROM _coven_pin_source EXCEPT SELECT * FROM coven_pins)",
                [],
                |r| r.get(0),
            )
            .unwrap()
    })
}
