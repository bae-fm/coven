use crate::{
    test_support::{database_error, TestStore},
    *,
};
use coven_database_base::*;
use coven_database_transactions::*;

/// Coven refuses to open the database when an app migration runs `attack`,
/// because the statement reaches an internal object. A domain's tests show
/// that coven refuses its own tables this way.
pub(crate) async fn refused_as_internal(attack: &'static str) {
    let store = TestStore::new();
    let error = store
        .builder(vec![], vec![Migration::addition(1, "attack", attack)])
        .open()
        .await
        .err()
        .unwrap();
    assert!(matches!(database_error(error), DbError::InternalTable { .. }), "{attack}");
}

#[tokio::test]
async fn rowid_policy_refreshes_for_migrations_and_reopening() {
    fn migrations() -> Vec<Migration> {
        vec![
            Migration::addition(
                1,
                "integer key",
                "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES(1)",
            ),
            Migration::addition_with(2, "rebuild key", |sql| {
                sql.execute_batch("ALTER TABLE items RENAME TO old_items; CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY); INSERT INTO items(rowid,id) VALUES(7,'a'); DROP TABLE old_items")?;
                let error = DbError::from(sql.execute("UPDATE items SET rowid=8", []).unwrap_err());
                assert!(matches!(
                    error,
                    DbError::StatementForbidden { operation: "changing a hidden rowid" }
                ));
                // SQLite refuses to add, rename or drop a column that a rowid
                // table's address uses, so the migration rebuilds the table
                // with an `oid` column, then again with it renamed.
                sql.execute_batch("CREATE TABLE items_oid(id TEXT NOT NULL PRIMARY KEY, oid INTEGER); INSERT INTO items_oid(_rowid_,id) SELECT rowid,id FROM items; DROP TABLE items; ALTER TABLE items_oid RENAME TO items; UPDATE items SET oid=4; CREATE TABLE items_saved(id TEXT NOT NULL PRIMARY KEY, saved_oid INTEGER); INSERT INTO items_saved(rowid,id,saved_oid) SELECT _rowid_,id,oid FROM items; DROP TABLE items; ALTER TABLE items_saved RENAME TO items")?;
                let error = DbError::from(sql.execute("UPDATE items SET rowid=8", []).unwrap_err());
                assert!(matches!(
                    error,
                    DbError::StatementForbidden { operation: "changing a hidden rowid" }
                ));
                sql.execute_batch("CREATE TEMP TABLE items(id INTEGER PRIMARY KEY); INSERT INTO temp.items VALUES(1); UPDATE temp.items SET rowid=2; DROP TABLE temp.items")?;
                let error = DbError::from(sql.execute("UPDATE items SET rowid=8", []).unwrap_err());
                assert!(matches!(
                    error,
                    DbError::StatementForbidden { operation: "changing a hidden rowid" }
                ));
                Ok(())
            }),
        ]
    }
    let store = TestStore::new();
    let mut initial = migrations();
    initial.truncate(1);
    store.builder(vec![], initial).open().await.unwrap().close().await.unwrap();
    for _ in 0..2 {
        let db = store.builder(vec![], migrations()).open().await.unwrap();
        let error = db
            .write(|sql| {
                sql.execute("UPDATE items SET _rowid_=8", [])?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            DbError::StatementForbidden { operation: "changing a hidden rowid" }
        ));
        assert_eq!(
            db.read(|sql| Ok::<_, DbError>(
                sql.query_row("SELECT rowid FROM items", [], |r| r.get::<_, i64>(0))?
            ))
            .await
            .unwrap(),
            7
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn shadowed_rowid_guards_follow_schema_changes_nested_triggers_and_reopening() {
    fn migrations() -> Vec<Migration> {
        vec![Migration::addition_with(1, "shadowed addresses", |sql| {
            // SQLite refuses to add, rename or drop a `rowid` or `_rowid_`
            // column, so `items` declares both from the start, and renaming
            // either one rebuilds the table.
            sql.execute_batch("CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER, _rowid_ INTEGER); INSERT INTO items(oid,id) VALUES(1,'a'); UPDATE items SET rowid=2,_rowid_=3; CREATE TABLE source(id INTEGER PRIMARY KEY); CREATE TABLE middle(id INTEGER PRIMARY KEY); INSERT INTO middle VALUES(1); CREATE TRIGGER parent AFTER INSERT ON source BEGIN UPDATE middle SET id=2; END; CREATE TRIGGER child AFTER UPDATE ON middle BEGIN UPDATE items SET oid=8; END;")?;
            let error = DbError::from(sql.execute("INSERT INTO source VALUES(1)", []).unwrap_err());
            assert!(matches!(
                error,
                DbError::StatementForbidden { operation: "changing a hidden rowid" }
            ));
            assert_eq!(
                sql.query_row("SELECT count(*) FROM source", [], |r| r.get::<_, i64>(0))?,
                0
            );
            assert_eq!(sql.query_row("SELECT id FROM middle", [], |r| r.get::<_, i64>(0))?, 1);
            // Renaming a table checks every trigger that names it, so the
            // migration drops the trigger that names `items` while it
            // rebuilds `items`.
            const CHILD: &str =
                "CREATE TRIGGER child AFTER UPDATE ON middle BEGIN UPDATE items SET oid=8; END;";
            sql.execute_batch(&format!("DROP TRIGGER child; CREATE TABLE items_saved(id TEXT NOT NULL PRIMARY KEY, saved_rowid INTEGER, _rowid_ INTEGER); INSERT INTO items_saved(oid,id,saved_rowid,_rowid_) SELECT oid,id,rowid,_rowid_ FROM items; DROP TABLE items; ALTER TABLE items_saved RENAME TO items; {CHILD}"))?;
            let error = DbError::from(sql.execute("UPDATE items SET rowid=8", []).unwrap_err());
            assert!(matches!(
                error,
                DbError::StatementForbidden { operation: "changing a hidden rowid" }
            ));
            sql.execute_batch(&format!("DROP TRIGGER child; CREATE TABLE items_back(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER, _rowid_ INTEGER); INSERT INTO items_back(oid,id,rowid,_rowid_) SELECT oid,id,saved_rowid,_rowid_ FROM items; DROP TABLE items; ALTER TABLE items_back RENAME TO items; {CHILD}"))?;
            Ok(())
        })]
    }
    let store = TestStore::new();
    for _ in 0..2 {
        let db = store.builder(vec![], migrations()).open().await.unwrap();
        let error = db
            .write(|sql| {
                sql.execute("UPDATE items SET oid=9", [])?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            DbError::StatementForbidden { operation: "changing a hidden rowid" }
        ));
        assert_eq!(
            db.read(|sql| Ok::<_, DbError>(sql.query_row(
                "SELECT oid,rowid,_rowid_ FROM items",
                [],
                |r| { Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?)) }
            )?))
            .await
            .unwrap(),
            (1, 2, 3)
        );
        db.commit_writer(|sql, _| {
            let error = coven_database_domains::apply::removal::applying(sql, |sql| {
                Ok(sql.app_execute("UPDATE items SET oid=8", [])?)
            })
            .unwrap_err();
            assert!(matches!(
                error,
                DbError::StatementForbidden { operation: "changing a hidden rowid" }
            ));
        });
        db.close().await.unwrap();
    }
}

/// A synced notes table beside three device-local tables: `queue`, which a
/// bulk write fills from the notes, `other`, which a bulk write writes before
/// the statement the policy refuses, and `inbox`, whose trigger writes a
/// note.
const BULK_SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);
CREATE TABLE queue(position INTEGER PRIMARY KEY, track TEXT NOT NULL);
CREATE TABLE other(id INTEGER PRIMARY KEY);
CREATE TABLE inbox(id TEXT NOT NULL PRIMARY KEY);
CREATE TRIGGER inbox_note AFTER INSERT ON inbox
BEGIN INSERT INTO notes VALUES(new.id, 'from the inbox'); END;";

async fn bulk(db: &StoreDatabase, sql: &'static str) -> Result<(), DbError> {
    db.write_bulk(move |context| {
        context.execute_batch(sql)?;
        Ok(())
    })
    .await
}

/// A bulk write may read a synced table, but writing one fails the whole
/// write: nothing it did commits, and coven queues no write record.
#[tokio::test]
async fn a_bulk_write_to_a_synced_table_is_refused() {
    let store = TestStore::new();
    let db = store
        .schema(vec![SyncedTable::new("notes", RowIdentity::SharedKey)], BULK_SCHEMA)
        .await
        .unwrap();
    crate::write::tests::sql(&db, "INSERT INTO notes VALUES('n1', 'Groceries')").await.unwrap();
    let records = crate::test_support::records(&db).len();
    bulk(&db, "INSERT INTO queue(position, track) SELECT 0, title FROM notes").await.unwrap();
    let error = bulk(&db, "INSERT INTO other VALUES(1); UPDATE notes SET title = 'Shopping'")
        .await
        .unwrap_err();
    assert!(
        matches!(&error, DbError::SyncedTableInBulkWrite { table } if table == "notes"),
        "{error:?}"
    );
    assert_eq!(crate::write::tests::count(&db, "other"), 0);
    assert_eq!(crate::write::tests::count(&db, "queue"), 1);
    assert_eq!(crate::test_support::records(&db).len(), records);
    db.close().await.unwrap();
}

/// The policy refuses a trigger that would write a synced table as SQLite
/// prepares the statement that fires it, and the bulk write rolls back.
#[tokio::test]
async fn a_bulk_writes_trigger_writing_a_synced_table_is_refused() {
    let store = TestStore::new();
    let db = store
        .schema(vec![SyncedTable::new("notes", RowIdentity::SharedKey)], BULK_SCHEMA)
        .await
        .unwrap();
    let error =
        bulk(&db, "INSERT INTO other VALUES(1); INSERT INTO inbox VALUES('n1')").await.unwrap_err();
    assert!(
        matches!(&error, DbError::TriggerTarget { trigger, table }
            if trigger == "inbox_note" && table == "notes"),
        "{error:?}"
    );
    assert_eq!(crate::write::tests::count(&db, "other"), 0);
    assert_eq!(crate::write::tests::count(&db, "notes"), 0);
    db.close().await.unwrap();
}
