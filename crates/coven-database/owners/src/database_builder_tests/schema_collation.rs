use crate::database::tests::builder::schema::shared;
use crate::test_support::{database_error, TestStore};
use coven_database_base::{DbError, SchemaError};

/// Schema validation refuses a key in an order of the app's by name, like
/// any collation other than BINARY, whether or not the app registered it:
/// it reads the name SQLite's schema declares, and compares nothing.
#[tokio::test]
async fn an_app_defined_key_collation_is_refused_on_open() {
    let store = TestStore::new();
    store.builder(vec![], vec![]).open().await.unwrap().close().await.unwrap();
    let raw = sqlive::rusqlite::Connection::open(store.database_path()).unwrap();
    raw.create_collation("reverse", |a, b| b.cmp(a)).unwrap();
    raw.execute_batch("CREATE TABLE notes(id TEXT COLLATE reverse NOT NULL PRIMARY KEY)").unwrap();
    drop(raw);
    let expected = SchemaError::KeyCollation {
        table: "notes".into(),
        column: "id".into(),
        collation: "reverse".into(),
    };
    for functions in [
        coven_database_domains::SqlFunctions::default(),
        coven_database_domains::SqlFunctions::default().collation(
            "reverse",
            1,
            |a: &str, b: &str| b.cmp(a),
        ),
    ] {
        let error = store
            .builder(vec![shared("notes")], vec![])
            .sql_functions(functions)
            .open()
            .await
            .err()
            .expect("a key collation must be refused");
        match database_error(error) {
            DbError::Schema(error) => assert_eq!(error, expected),
            error => panic!("expected {expected:?}, received {error:?}"),
        }
    }
}
