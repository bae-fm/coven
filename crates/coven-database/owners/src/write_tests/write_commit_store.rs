//! How many statements a write's merge state takes, and what the
//! multi-row ones return.

use crate::test_support::TestStore;
use crate::write::tests::{count, sql};
use crate::StoreDatabase;
use coven_database_base::SyncedTable;

/// A write's merge state is stored in a statement for each kind of record,
/// not one for each row or column. A generation just inserted has no written
/// values to clear; one a write updates may. A generation's id is never read
/// back: storing it returns the id, and recording its removal state uses that.
#[tokio::test]
async fn a_row_stores_its_cells_in_one_statement() {
    let store = TestStore::new();
    let db = store
        .schema(
            vec![SyncedTable::new("notes", coven_database_base::RowIdentity::SharedKey)],
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, body TEXT)",
        )
        .await
        .unwrap();
    crate::write::tests::sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<50)
         INSERT INTO notes SELECT 'note ' || i, 'title', 'body' FROM n",
    )
    .await
    .unwrap();
    let statements = db.inspect_writer(|writer, _| writer.profiled_statements());
    let runs = |text: &str| statements.iter().filter(|s| s.sql.contains(text)).count();
    assert_eq!(runs(coven_database_domains::merge::write_commit_store::STORES_CELLS), 1);
    assert_eq!(runs(coven_database_domains::merge::write_commit_store::STORES_ROWS), 1);
    assert_eq!(runs(coven_database_domains::merge::written_values::CLEARED), 0);
    assert_eq!(runs("SELECT constraint_id,value FROM _coven_claims"), 0);
    assert_eq!(runs("SELECT DISTINCT table_name,key,audience FROM _coven_rows"), 0);
    assert_eq!(runs("SELECT id FROM _coven_rows WHERE"), 0);
    assert_eq!(count(&db, "_coven_cells"), 150);
    crate::write::tests::sql(&db, "UPDATE notes SET title='again' WHERE id<'note 2'")
        .await
        .unwrap();
    let statements = db.inspect_writer(|writer, _| writer.profiled_statements());
    let updated = count(&db, "notes WHERE title='again'") as usize;
    let cleared = statements
        .iter()
        .filter(|s| s.sql.contains(coven_database_domains::merge::written_values::CLEARED))
        .count();
    let claims = statements
        .iter()
        .filter(|s| s.sql.contains("SELECT constraint_id,value FROM _coven_claims"))
        .count();
    assert!(updated > 0);
    assert_eq!((cleared, claims), (updated, updated));
    db.close().await.unwrap();
}

/// A write's references are upserted in a statement for the write, not one
/// for each reference: a row naming another parent takes the conflict path
/// and keeps its identity, and a write that leaves every reference alone
/// upserts none.
#[tokio::test]
async fn a_write_upserts_its_references_in_one_statement() {
    let store = TestStore::new();
    let db = store
        .schema(
            vec![
                SyncedTable::new("notes", coven_database_base::RowIdentity::SharedKey),
                SyncedTable::new("tags", coven_database_base::RowIdentity::SharedKey),
            ],
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT);
             CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, note TEXT REFERENCES notes(id), label TEXT)",
        )
        .await
        .unwrap();
    sql(&db, "INSERT INTO notes VALUES('a','one'),('b','two'),('c','three')").await.unwrap();
    let upserts = |db: &StoreDatabase| {
        db.inspect_writer(|writer, _| writer.profiled_statements())
            .iter()
            .filter(|s| {
                s.sql.contains(coven_database_domains::merge::write_commit_store::STORES_REFERENCES)
            })
            .count()
    };
    assert_eq!(upserts(&db), 0, "notes name no parent");
    let parents = |db: &StoreDatabase| {
        db.inspect_writer(|writer, _| {
            writer.query(
                "SELECT r.key,f.parent_key FROM _coven_references f JOIN _coven_rows r ON r.id=f.row_id ORDER BY r.key",
                [],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
        })
        .unwrap()
    };
    sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<60)
         INSERT INTO tags SELECT 'tag ' || printf('%02d', i), CASE WHEN i%2 THEN 'a' ELSE 'b' END, 'x' FROM n",
    )
    .await
    .unwrap();
    assert_eq!(upserts(&db), 1);
    let first = parents(&db);
    assert_eq!(first.len(), 60);
    sql(&db, "UPDATE tags SET note='c' WHERE id<'tag 31'").await.unwrap();
    assert_eq!(upserts(&db), 1);
    let second = parents(&db);
    assert_eq!(second.len(), 60);
    let moved = second.iter().zip(&first).filter(|(now, before)| now.1 != before.1).count();
    assert_eq!(moved, 30);
    assert_eq!(second[30..], first[30..]);
    assert!(second[..30].iter().all(|(_, parent)| *parent == second[0].1));
    sql(&db, "UPDATE tags SET label='y'").await.unwrap();
    assert_eq!(upserts(&db), 0, "no reference changed");
    sql(&db, "UPDATE notes SET title='again'").await.unwrap();
    assert_eq!(upserts(&db), 0, "a parent's own change leaves its children's references");
    assert_eq!(parents(&db), second);
    db.close().await.unwrap();
}
