//! An app whose `pictures` rows name one file each, before and after a
//! breaking migration, on a store that the migration raises.

use crate::test_support::files::namespaces;
use crate::test_support::TestStore;
use crate::StoreDatabase;
use coven_database_base::{
    DbError, FileColumn, OldWrites, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;
use coven_foundation::id_source::FileId;

/// The tables of version 1.
pub const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT);
    CREATE TABLE pictures(id TEXT NOT NULL PRIMARY KEY,file TEXT,caption TEXT);
    CREATE INDEX pictures_file ON pictures(file)";

/// The synced table `notes`, which names no file.
pub fn notes() -> SyncedTable {
    SyncedTable::new("notes", RowIdentity::SharedKey)
}

/// The tables the app declares at version 1.
pub fn tables() -> Vec<SyncedTable> {
    let pictures =
        SyncedTable::new("pictures", RowIdentity::SharedKey).file_column(FileColumn::new("file"));
    vec![notes(), pictures]
}

/// The migration to version 1.
pub fn first() -> Migration {
    Migration::addition(1, "tables", SCHEMA)
}

/// The store opened by the app of version 1.
pub async fn not_migrated(store: &TestStore) -> StoreDatabase {
    store
        .builder(tables(), vec![first()])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// The store opened by the app after a breaking migration to version 2 that
/// runs `sql`, leaves it syncing `after` and handles old writes as
/// `old_writes` says. The store is raised to the migration.
pub async fn migrated(
    store: &TestStore,
    sql: &'static str,
    after: Vec<SyncedTable>,
    old_writes: OldWrites,
) -> StoreDatabase {
    let breaking = Migration::breaking(2, "change", sql, old_writes, tables());
    let db = store
        .builder(after, vec![first(), breaking])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    db.exclude_later_writes(2).await;
    db
}

/// Stage a file and point the rows that `sql` names at it.
pub async fn point(db: &StoreDatabase, sql: &'static str) -> FileId {
    db.staged_write::<_, _, _, _, DbError>(
        |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
        move |app, file| {
            app.execute(sql, [file])?;
            Ok(file)
        },
    )
    .await
    .unwrap()
}

/// The files this device lists for its own write to delete their records.
pub fn listed(db: &StoreDatabase) -> Vec<FileId> {
    db.inspect_writer(|db, _| {
        db.query("SELECT file FROM _coven_unreferenced_files ORDER BY file", [], |r| r.get(0))
            .unwrap()
    })
}
