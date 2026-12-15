//! A lone connection to a database of coven's own tables, for a test of one
//! module's statements.

use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::SqliteSettings;

/// Open a new database at `path` with coven's setup and coven's tables.
pub fn coven_tables(path: &std::path::Path) -> StoreSql {
    let functions = crate::SqlFunctions::default();
    let mut connection = StoreSql::open(
        path,
        false,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&functions, None),
    )
    .unwrap();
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
