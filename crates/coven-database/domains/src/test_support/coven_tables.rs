//! A lone connection with coven's setup, to a database of coven's own tables
//! or of none, for a test of one module's statements.

use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::SqliteSettings;

/// Open a new database at `path` with coven's setup and no tables.
pub fn coven_connection(path: &std::path::Path) -> StoreSql {
    let functions = crate::SqlFunctions::default();
    let connection = StoreSql::open(
        path,
        false,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&functions, None),
    )
    .unwrap();
    connection
}

/// Open a new database at `path` with coven's setup and coven's tables.
pub fn coven_tables(path: &std::path::Path) -> StoreSql {
    let mut connection = coven_connection(path);
    crate::sql::sql_versions::prepare_internal_schema(&mut connection).unwrap();
    connection
}

/// Coven refuses `attack` as app SQL on its tables, because the statements
/// reach an internal object.
pub fn refused_as_internal(attack: &str) {
    let directory = tempfile::tempdir().unwrap();
    let mut sql = coven_tables(&directory.path().join("store.db"));
    let error = sql
        .transaction(|db| Ok::<_, coven_database_base::DbError>(db.app_batch(attack)?))
        .expect_err(attack);
    assert!(
        matches!(error, coven_database_base::DbError::InternalTable { .. }),
        "{attack}: {error:?}"
    );
}
