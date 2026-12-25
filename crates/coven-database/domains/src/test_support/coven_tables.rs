//! A lone connection with coven's setup, to a database of coven's own tables
//! or of none, for a test of one module's statements.

use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::made_database::MadeDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::SqliteSettings;

/// Open the database at `path`, new and empty when there is none, with coven's
/// setup.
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

/// Open a new database at `path`, where no file is yet, with coven's setup
/// and coven's tables.
pub fn coven_tables(path: &std::path::Path) -> StoreSql {
    copy_coven_tables(path);
    coven_connection(path)
}

/// Write at `path`, where no file is yet, a closed database of coven's tables
/// alone, as a store's first open leaves them before the app's migrations: a
/// copy of the one the test process makes once. An open of the copy creates
/// none of them.
pub fn copy_coven_tables(path: &std::path::Path) {
    static MADE: MadeDatabase = MadeDatabase::new();
    MADE.copy(path, |path| {
        let mut connection = coven_connection(path);
        crate::sql::sql_versions::prepare_internal_schema(&mut connection).unwrap();
        connection
    });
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
