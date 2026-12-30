//! A write made before a breaking migration can bring a file's record that no
//! row of the migrated device names. That device lists the file, and its own
//! write deletes the record (§17.2).

use coven_database::test_support::files::{has_record, namespaces};
use coven_database::test_support::{records, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::{
    ChangeOp, DbError, FileColumn, OldWrites, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;
use coven_foundation::id_source::{FileId, SequentialIds};
use std::sync::Arc;

const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT);
    CREATE TABLE pictures(id TEXT NOT NULL PRIMARY KEY,file TEXT,caption TEXT);
    CREATE INDEX pictures_file ON pictures(file)";

fn notes() -> SyncedTable {
    SyncedTable::new("notes", RowIdentity::SharedKey)
}

/// The tables of the app before the migration.
fn before() -> Vec<SyncedTable> {
    let pictures =
        SyncedTable::new("pictures", RowIdentity::SharedKey).file_column(FileColumn::new("file"));
    vec![notes(), pictures]
}

fn first() -> Migration {
    Migration::addition(1, "tables", SCHEMA)
}

async fn not_migrated(store: &TestStore) -> StoreDatabase {
    store
        .builder(before(), vec![first()])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// The app after a breaking migration that runs `sql`, leaves it syncing
/// `tables` and converts old writes. The converter takes an old update's value
/// out of the file column. The store is raised to the migration.
async fn migrated(store: &TestStore, sql: &'static str, tables: Vec<SyncedTable>) -> StoreDatabase {
    let convert = OldWrites::Convert(Arc::new(|change| {
        if change.table == "pictures" && change.op == ChangeOp::Update {
            change.columns.retain(|column| column.name != "file");
        }
        Ok(())
    }));
    let breaking = Migration::breaking(2, "change", sql, convert, before());
    let db = store
        .builder(tables, vec![first(), breaking])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    db.exclude_later_writes(2).await;
    db
}

/// Stage a file and point the rows that `sql` names at it.
async fn point(db: &StoreDatabase, sql: &'static str) -> FileId {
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

fn listed(db: &StoreDatabase) -> Vec<FileId> {
    db.inspect_writer(|db, _| {
        db.query("SELECT file FROM _coven_unreferenced_files", [], |r| r.get(0)).unwrap()
    })
}

/// `db` lists `file`, whose record it has, and its own write deletes it.
async fn lists_and_deletes(db: &StoreDatabase, file: FileId) {
    assert!(has_record(db, file));
    assert_eq!(listed(db), [file]);
    db.settle_files().await.unwrap();
    assert!(!has_record(db, file));
    assert_eq!(listed(db), []);
}

/// Ana's app migrates and stops syncing `pictures`. Ben's app, which hasn't
/// migrated, stores a file that a new row of `pictures` names.
#[tokio::test]
async fn an_old_write_of_a_stopped_table_leaves_its_file_listed() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    not_migrated(&a_store).await.close().await.unwrap();
    let a = migrated(&a_store, "", vec![notes()]).await;
    let b = not_migrated(&b_store).await;
    let file = point(&b, "INSERT INTO pictures(id,file) VALUES('one',?1)").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    lists_and_deletes(&a, file).await;
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Ana's app migrates. Ben's, which hasn't, points one of two rows that share
/// a file at a new one, and Ana's converter takes that value out of his write:
/// the new file's record arrives, and both rows keep naming the first.
#[tokio::test]
async fn an_old_write_that_loses_its_file_value_leaves_the_file_listed() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = not_migrated(&a_store).await;
    let b = not_migrated(&b_store).await;
    let first = point(&b, "INSERT INTO pictures(id,file) VALUES('one',?1),('two',?1)").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    a.close().await.unwrap();
    let a = migrated(&a_store, "CREATE INDEX notes_title ON notes(title)", before()).await;
    let second = point(&b, "UPDATE pictures SET file=?1,caption='new' WHERE id='one'").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    lists_and_deletes(&a, second).await;
    assert!(has_record(&a, first));
    a.close().await.unwrap();
    b.close().await.unwrap();
}
