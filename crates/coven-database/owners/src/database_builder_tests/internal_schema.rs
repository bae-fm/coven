use crate::test_support::TestStore;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::value::Value;

fn declarations() -> Vec<SyncedTable> {
    vec![SyncedTable::new("notes", RowIdentity::IndependentUuid)
        .key_columns(["id", "number"])
        .audience_column("audience")]
}

fn migrations() -> Vec<Migration> {
    vec![Migration::addition(1, "notes", "CREATE TABLE notes(id TEXT NOT NULL, number INTEGER NOT NULL, audience TEXT NOT NULL, title TEXT, body BLOB, PRIMARY KEY(id,number))")]
}

#[tokio::test]
async fn migrations_change_present_values_without_a_second_copy() {
    let store = TestStore::new();
    let db = store.builder(declarations(), migrations()).open().await.unwrap();
    crate::write::tests::sql(&db, "INSERT INTO notes VALUES('f47ac10b-58cc-4372-a567-0e02b2c3d479',1,'store','before',x'00ff2a')").await.unwrap();
    let original = crate::test_support::records(&db).remove(0);
    db.close().await.unwrap();
    let mut migrations = migrations();
    migrations.push(Migration::breaking(
        2,
        "rewrite title",
        "UPDATE notes SET title='migrated'",
        coven_database_base::OldWrites::Drop,
        declarations(),
    ));
    let db = store.builder(declarations(), migrations).open().await.unwrap();
    let migration = crate::test_support::records(&db).pop().unwrap();
    db.inspect_writer_schema(|sql, call, schema| {
        let visible = coven_database_base::write_rows::AppView::after(sql, schema);
        let merge =
            coven_database_domains::merge::merge_store::MergeStore::new(sql, call, &visible);
        let state = merge.row(&original.parts[0].rows[0].row).unwrap().state;
        assert_eq!(state.cells()["title"].value.value, Value::Text("migrated".into()));
        assert_eq!(state.cells()["title"].write, migration.header.position);
        assert_eq!(state.cells()["body"].write, original.header.position);
        assert_eq!(state.cells()["body"].value.value, Value::Blob(vec![0, 255, 42]));
        assert!(state.lost().is_empty());
        let cells = sql
            .query("SELECT name FROM pragma_table_info('_coven_cells') ORDER BY cid", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap();
        assert_eq!(cells, ["column_id", "row_id", "write_id"]);
    });
    db.close().await.unwrap();
}

// EXPLAIN QUERY PLAN checks every internal statement against a populated
// schema, allowing only the scans these reasons name; its tests are theirs.
#[path = "../internal_schema_scan_reasons.rs"]
mod scans;
