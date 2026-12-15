use super::ProcessFacts;
use coven_database_base::app_host_tables::AppHostTables;
use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::{DbError, SqliteSettings};

/// The app's host table of what each of its players plays now.
const PLAYING: &str = "CREATE TABLE now_playing (
    player TEXT NOT NULL PRIMARY KEY,
    note TEXT NOT NULL
) STRICT, WITHOUT ROWID";

/// The error of `statement`, run as a write on a connection whose app
/// declares `now_playing`, with a notes table of its own.
fn written(statement: &str) -> DbError {
    let directory = tempfile::tempdir().unwrap();
    let app = AppHostTables::check(&[PLAYING]).unwrap();
    let observer = StoreHandle::recording_all(coven_foundation::task::HeardBugs::shared());
    let facts = ProcessFacts::new(observer, &app).unwrap();
    let functions = crate::SqlFunctions::default();
    let mut sql = StoreSql::open(
        &directory.path().join("store.db"),
        false,
        CovenPolicy::new(&[]).reading_host_tables(&app),
        &SqliteSettings::default(),
        &|setup, policy| {
            crate::sql::connection_setup::setup(&functions, None)(setup, policy)?;
            facts.register(setup)
        },
    )
    .unwrap();
    sql.batch("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)").unwrap();
    sql.transaction(|db| {
        let _scope = db.write_scope();
        db.app_execute(statement, [])?;
        Ok::<_, DbError>(())
    })
    .expect_err(statement)
}

/// No SQL writes an app's host table: only the handle's change does.
#[test]
fn sql_writes_no_apps_host_table() {
    let error = written("INSERT INTO now_playing VALUES('main', 'n1')");
    assert!(error.to_string().contains("now_playing"), "{error}");
}

/// SQLite runs no trigger on an app's host table, so none can be made.
#[test]
fn no_trigger_follows_an_apps_host_table() {
    let error = written("CREATE TRIGGER played AFTER INSERT ON now_playing BEGIN SELECT 1; END");
    assert!(error.to_string().contains("virtual table"), "{error}");
}

/// A table or view of an app's host table's name would take its place in
/// every read, so app SQL can make none, in a migration or later.
#[test]
fn no_table_or_view_takes_an_apps_host_tables_name() {
    let error = written("CREATE TABLE Now_Playing (player TEXT NOT NULL PRIMARY KEY)");
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

#[test]
fn no_temporary_view_takes_an_apps_host_tables_name() {
    let error = written("CREATE TEMP VIEW now_playing AS SELECT 1 AS player");
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

#[test]
fn no_table_is_renamed_to_an_apps_host_tables_name() {
    let error = written("ALTER TABLE notes RENAME TO now_playing");
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}
