//! A write made before a breaking migration can bring a file's record that no
//! row of the migrated device names. That device lists the file, and its own
//! write deletes the record (§17.2).

use coven_database::test_support::files::has_record;
use coven_database::test_support::pictures::{
    listed, migrated, not_migrated, notes, point, tables,
};
use coven_database::test_support::{records, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::{ChangeOp, OldWrites};
use coven_foundation::id_source::{FileId, SequentialIds};
use std::sync::Arc;

/// An old update's value is taken out of the file column.
fn without_the_file() -> OldWrites {
    OldWrites::Convert(Arc::new(|change| {
        if change.table == "pictures" && change.op == ChangeOp::Update {
            change.columns.retain(|column| column.name != "file");
        }
        Ok(())
    }))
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
    let a = migrated(&a_store, "", vec![notes()], without_the_file()).await;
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
    let index = "CREATE INDEX notes_title ON notes(title)";
    let a = migrated(&a_store, index, tables(), without_the_file()).await;
    let second = point(&b, "UPDATE pictures SET file=?1,caption='new' WHERE id='one'").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    lists_and_deletes(&a, second).await;
    assert!(has_record(&a, first));
    a.close().await.unwrap();
    b.close().await.unwrap();
}
