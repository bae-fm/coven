use coven_database_base::declaration::*;

use crate::test_support::{database_error, TestStore};
use coven_database_base::{DbError, SchemaError};
use coven_database_transactions::Migration;

const SCHEMA: &str = "CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT)";

fn table(columns: &[&str]) -> Vec<SyncedTable> {
    let mut table = SyncedTable::new("attachments", RowIdentity::SharedKey);
    for column in columns {
        table = table.file_column(FileColumn::new(*column));
    }
    vec![table]
}

async fn open(store: &TestStore, tables: Vec<SyncedTable>, read_only: bool) -> Result<(), DbError> {
    let builder = store.builder(tables, vec![Migration::addition(1, "files", SCHEMA)]);
    let result = if read_only {
        builder.open_read_only().await.map(|_| ())
    } else {
        builder.open().await.map(|_| ())
    };
    result.map_err(database_error)
}

#[tokio::test]
async fn a_missing_file_column_names_its_table_on_open_and_after_migration() {
    let store = TestStore::new();
    let error = store.schema(table(&["missing"]), SCHEMA).await.err().unwrap();
    assert!(
        matches!(database_error(error), DbError::Schema(SchemaError::FileColumn { table, column }) if table == "attachments" && column == "missing")
    );
    let db = store.schema(table(&["file"]), SCHEMA).await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 1);
    db.close().await.unwrap();
    for read_only in [false, true] {
        let error = open(&store, table(&["missing"]), read_only).await.unwrap_err();
        assert!(
            matches!(&error, DbError::Schema(SchemaError::FileColumn { table, column }) if table == "attachments" && column == "missing"),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn final_file_columns_validate_after_all_migrations_and_failure_rolls_them_back() {
    let store = TestStore::new();
    store.schema(table(&["file"]), SCHEMA).await.unwrap().close().await.unwrap();
    let migrations = || {
        vec![
            Migration::addition(1, "files", SCHEMA),
            Migration::breaking(
                2,
                "rename file",
                "ALTER TABLE attachments RENAME COLUMN file TO original",
                coven_database_base::OldWrites::Drop,
                table(&["file"]),
            ),
        ]
    };
    let error = store.builder(table(&["file"]), migrations()).open().await.err().unwrap();
    assert!(
        matches!(database_error(error), DbError::Schema(SchemaError::FileColumn { table, column }) if table == "attachments" && column == "file")
    );
    let db = store.schema(table(&["file"]), SCHEMA).await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 1);
    db.close().await.unwrap();
    let db = store.builder(table(&["original"]), migrations()).open().await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 2);
    db.close().await.unwrap();
}

/// A migration that leaves a file column also referencing another table is
/// refused, and then leaves the earlier schema in place.
#[tokio::test]
async fn a_migration_that_makes_a_file_column_a_key_is_refused() {
    let referencing = "CREATE TABLE tokens(id TEXT NOT NULL PRIMARY KEY); \
         CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,file TEXT REFERENCES tokens(id))";
    let tables = |files: bool| {
        let mut tables = table(if files { &["file"] } else { &[] });
        tables.push(SyncedTable::new("tokens", RowIdentity::SharedKey));
        tables
    };
    let fresh = TestStore::new();
    fresh.schema(table(&["file"]), SCHEMA).await.unwrap().close().await.unwrap();
    let error = fresh
        .builder(
            tables(true),
            vec![
                Migration::addition(1, "files", SCHEMA),
                Migration::breaking_with(
                    2,
                    "file reference",
                    move |sql| {
                        sql.execute_batch(&format!("DROP TABLE attachments; {referencing}"))?;
                        Ok(())
                    },
                    coven_database_base::OldWrites::Drop,
                    table(&["file"]),
                ),
            ],
        )
        .open()
        .await
        .err()
        .unwrap();
    assert!(
        matches!(database_error(error), DbError::Schema(SchemaError::FileColumnForeignKey { table, column }) if table == "attachments" && column == "file")
    );
    let db = fresh.schema(table(&["file"]), SCHEMA).await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 1);
    db.close().await.unwrap();
}

/// §18.1: which columns hold file references changes only with a breaking
/// migration, since every device's rows must agree on it.
#[tokio::test]
async fn file_columns_change_only_with_a_migration() {
    let store = TestStore::new();
    store.schema(table(&["file"]), SCHEMA).await.unwrap().close().await.unwrap();
    for (tables, read_only) in [
        (table(&[]), false),
        (table(&[]), true),
        (
            vec![SyncedTable::new("attachments", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file").write_once())],
            false,
        ),
    ] {
        let error = open(&store, tables, read_only).await.unwrap_err();
        assert!(
            matches!(&error, DbError::Schema(SchemaError::FileColumnsChanged { table }) if table == "attachments"),
            "{error:?}"
        );
    }
    let db = store
        .builder(
            table(&[]),
            vec![
                Migration::addition(1, "files", SCHEMA),
                Migration::breaking(
                    2,
                    "plain ids",
                    "UPDATE attachments SET file=NULL",
                    coven_database_base::OldWrites::Drop,
                    table(&["file"]),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    assert_eq!(db.schema_version().await.unwrap(), 2);
    db.close().await.unwrap();
}
