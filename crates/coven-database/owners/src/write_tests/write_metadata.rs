use crate::test_support::TestStore;
use crate::write::tests::{notes, sql, NOTES};
use coven_database_base::migration_names::MigrationMatch;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_merge::Audience;
use std::collections::BTreeMap;

/// A store whose one counted note is captured as published state, with the write
/// metadata table moved away so reading a write's metadata fails in SQLite.
/// `check` runs inside a savepoint that is rolled back afterwards.
async fn unreadable_metadata(
    check: impl FnOnce(&StoreSql, &StoreCall<'_>, &coven_database_base::write_schema::WriteSchema),
) {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    sql(&database, "INSERT INTO notes(id,title) VALUES('a','A')").await.unwrap();
    crate::test_support::remote_update(
        &database,
        "notes",
        "a",
        &[("title", Value::Text("B".into()))],
    )
    .await;
    database.inspect_writer_schema(|db, call, schema| {
        db.batch("SAVEPOINT unreadable").unwrap();
        let store = coven_database_domains::merge::merge_store::MergeStore::from_schema(
            db,
            call,
            &schema.schema,
        );
        let rows = db
            .query(
                "SELECT table_name,key,audience FROM _coven_rows",
                [],
                coven_database_base::row_queries::read_identity,
            )
            .unwrap();
        coven_database_domains::history::published::capture_rows(db, call, &store, &rows).unwrap();
        coven_database_domains::history::snapshot_view::gather(db, call, &Audience::Store, None)
            .unwrap();
        db.batch("ALTER TABLE _coven_writes RENAME TO _coven_writes_moved").unwrap();
        check(db, call, schema);
        db.batch("ROLLBACK TO unreadable; RELEASE unreadable").unwrap();
    });
}

fn is_sqlite_failure(error: &DbError) -> bool {
    matches!(error, DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(..)))
}

#[tokio::test]
async fn reading_the_snapshot_view_fails_with_the_metadata_read_error() {
    unreadable_metadata(|db, call, schema| {
        let error = coven_database_domains::history::snapshot_view::rows(
            db,
            call,
            schema,
            &Audience::Store,
            |_| Ok::<_, DbError>(()),
        )
        .unwrap_err();
        assert!(is_sqlite_failure(&error), "{error:?}");
    })
    .await;
}

#[tokio::test]
async fn carrying_published_rows_fails_with_the_metadata_read_error() {
    unreadable_metadata(|db, _, schema| {
        let names = MigrationMatch {
            tables: BTreeMap::from([("notes".to_owned(), "notes".to_owned())]),
            columns: ["id", "title", "body"]
                .into_iter()
                .map(|c| (("notes".to_owned(), c.to_owned()), c.to_owned()))
                .collect(),
        };
        let error = coven_database_transactions::migrations::published_migration::carry(
            db,
            1,
            &schema.schema,
            &names,
            schema,
            &[],
        )
        .unwrap_err();
        assert!(is_sqlite_failure(&error), "{error:?}");
    })
    .await;
}
