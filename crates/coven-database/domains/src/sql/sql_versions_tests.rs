use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::SqliteSettings;

/// The SQLite library the store records as the one that built its indexes.
fn recorded_library_in(connection: &StoreSql) -> Vec<i64> {
    connection
        .query(
            "SELECT version FROM _coven_sql_versions WHERE kind='library' AND name='sqlite'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// A new database records the SQLite that creates its tables, in the same
/// transaction: its indexes are all built by that SQLite, so its first
/// open has nothing to rebuild.
#[test]
fn a_new_database_records_the_sqlite_that_created_it() {
    let directory = tempfile::tempdir().unwrap();
    let mut connection = StoreSql::open(
        &directory.path().join("new.db"),
        false,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&crate::SqlFunctions::default(), None),
    )
    .unwrap();
    let connection = &mut connection;
    crate::sql::sql_versions::prepare_internal_schema(connection).unwrap();
    assert_eq!(recorded_library_in(connection), [i64::from(sqlive::rusqlite::version_number())]);
}
