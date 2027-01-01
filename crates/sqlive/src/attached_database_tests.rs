use crate::test_database::{TestDatabase, TestError};

/// A database file of its own with one row, which no connection has open.
fn other_database(name: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(name);
    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("CREATE TABLE staged(value TEXT); INSERT INTO staged VALUES('a')").unwrap();
    other.close().unwrap();
    (directory, path)
}

#[test]
fn a_transaction_reads_an_attached_database_until_it_is_detached() {
    let db = TestDatabase::open("CREATE TABLE items(value TEXT PRIMARY KEY)");
    let (_directory, path) = other_database("a name with 'quotes' and ?mode=ro");
    db.host(|writer| {
        writer.attach(&path, "other 1").unwrap();
        writer
            .transaction(|writer| {
                writer.execute("INSERT INTO items SELECT value FROM \"other 1\".staged", [])?;
                assert!(writer.detach("other 1").is_err(), "the transaction has read it");
                Ok::<_, TestError>(())
            })
            .unwrap();
        writer.detach("other 1").unwrap();
        let attached: Vec<String> =
            writer.query("SELECT name FROM pragma_database_list", [], |r| r.get(0)).unwrap();
        assert!(!attached.contains(&"other 1".to_owned()), "{attached:?}");
        let copied: String = writer.query_row("SELECT value FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(copied, "a");
    });
    db.close();
}

#[test]
fn a_database_that_sqlite_cannot_open_is_not_attached() {
    let db = TestDatabase::open("");
    let directory = tempfile::tempdir().unwrap();
    db.host(|writer| {
        let failed = writer.attach(&directory.path().join("missing").join("other.db"), "other");
        assert!(
            matches!(
                &failed,
                Err(crate::Error::Sqlite(rusqlite::Error::SqliteFailure(failure, _)))
                    if failure.code == rusqlite::ErrorCode::CannotOpen
            ),
            "{failed:?}"
        );
        assert!(writer.detach("other").is_err());
    });
    db.close();
}
