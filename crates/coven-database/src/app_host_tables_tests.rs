use super::AppHostTables;
use crate::test_utils::{notes_migrations, notes_tables};
use crate::tests::{next, TestStore};
use crate::{DbError, OpenError, SchemaError};
use sqlive::rusqlite::types::Value;

/// The app's host table of what each of its players plays now, by the note
/// it plays.
const PLAYING: &str = "CREATE TABLE now_playing (
    player TEXT NOT NULL PRIMARY KEY,
    note TEXT NOT NULL
) STRICT, WITHOUT ROWID";

/// The id of the note the tests play.
const NOTE: &str = "00000000-0000-4000-8000-000000000001";

fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}

/// The title of the note each player plays, as a live query reads it.
const PLAYED: &str = "SELECT p.player, n.title FROM now_playing AS p
    JOIN notes AS n ON n.id = p.note ORDER BY p.player";

fn played(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<(String, String)> {
    Ok((row.get(0)?, row.get(1)?))
}

/// Why `declarations` are refused.
fn refused(declarations: &[&'static str]) -> String {
    match AppHostTables::check(declarations) {
        Err(SchemaError::HostTableDeclaration { why, .. }) => why,
        other => panic!("{declarations:?}: {other:?}"),
    }
}

#[test]
fn a_declared_table_without_a_primary_key_is_refused() {
    let why = refused(&["CREATE TABLE volume (level INTEGER)"]);
    assert!(why.contains("declares no primary key"), "{why}");
}

/// coven's prefix is refused in any letter case, as for the app's objects.
#[test]
fn a_declared_table_with_covens_prefix_is_refused() {
    let why = refused(&["CREATE TABLE _Coven_playing (player TEXT PRIMARY KEY)"]);
    assert!(why.contains("coven's prefix"), "{why}");
}

#[test]
fn a_declared_view_is_refused() {
    let why = refused(&["CREATE VIEW playing AS SELECT 1"]);
    assert!(why.contains("not a table"), "{why}");
}

/// A temporary table is no table of the main schema, which SQL reads by name.
#[test]
fn a_declared_temporary_table_is_refused() {
    let why = refused(&["CREATE TEMP TABLE playing (player TEXT PRIMARY KEY)"]);
    assert!(why.contains("makes 0 objects"), "{why}");
}

#[test]
fn a_declaration_of_two_tables_is_refused() {
    let why = refused(&[
        "CREATE TABLE a (id INTEGER PRIMARY KEY); CREATE TABLE b (id INTEGER PRIMARY KEY)",
    ]);
    assert!(why.contains("makes 2 objects"), "{why}");
}

/// A declaration SQLite fails is refused with SQLite's error.
#[test]
fn a_declaration_sqlite_fails_is_refused() {
    let why = refused(&["CREATE TABLE playing (player PRIMARY KEY, player)"]);
    assert!(why.contains("duplicate column name"), "{why}");
}

#[test]
fn a_table_declared_twice_is_refused() {
    let why = refused(&[PLAYING, PLAYING]);
    assert!(why.contains("already exists"), "{why}");
}

/// An open with an unusable declaration fails before the store opens.
#[tokio::test]
async fn an_unusable_declaration_fails_the_open() {
    let store = TestStore::new();
    let opened = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&["CREATE TABLE volume (level INTEGER)"])
        .open()
        .await;
    assert!(
        matches!(
            opened,
            Err(OpenError::Database(DbError::Schema(SchemaError::HostTableDeclaration { .. })))
        ),
        "{:?}",
        opened.err()
    );
}

/// App SQL reads an app's host table and joins it with the app's own
/// tables, and a live query of the join runs again as a change puts or
/// deletes a row it reads, with no write.
#[tokio::test]
async fn a_live_query_follows_an_apps_host_table() {
    let store = TestStore::new();
    let db = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&[PLAYING])
        .open()
        .await
        .unwrap();
    crate::write::tests::sql(
        &db,
        "INSERT INTO notes(id, title) VALUES('00000000-0000-4000-8000-000000000001', 'Scales')",
    )
    .await
    .unwrap();
    let mut playing: crate::LiveQuery<_, DbError> =
        db.subscribe(crate::test_utils::LiveSql::of(PLAYED, played));
    assert_eq!(next(&mut playing).await, Vec::new());
    let replaced = db
        .change_host_tables(|rows| rows.put("now_playing", vec![text("main"), text(NOTE)]))
        .await
        .unwrap();
    assert!(!replaced);
    assert_eq!(next(&mut playing).await, vec![("main".to_owned(), "Scales".to_owned())]);
    db.change_host_tables(|rows| rows.delete("now_playing", &[text("main")])).await.unwrap();
    assert_eq!(next(&mut playing).await, Vec::new());
    db.close().await.unwrap();
}

/// The error of `statement`, run as a write on a store whose app declares
/// `now_playing`.
async fn written(statement: &'static str) -> DbError {
    let store = TestStore::new();
    let db = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&[PLAYING])
        .open()
        .await
        .unwrap();
    let error = crate::write::tests::sql(&db, statement).await.unwrap_err();
    db.close().await.unwrap();
    error
}

/// No SQL writes an app's host table: only the handle's change does.
#[tokio::test]
async fn sql_writes_no_apps_host_table() {
    let error = written("INSERT INTO now_playing VALUES('main', 'n1')").await;
    assert!(error.to_string().contains("now_playing"), "{error}");
}

/// SQLite runs no trigger on an app's host table, so none can be made.
#[tokio::test]
async fn no_trigger_follows_an_apps_host_table() {
    let error =
        written("CREATE TRIGGER played AFTER INSERT ON now_playing BEGIN SELECT 1; END").await;
    assert!(error.to_string().contains("virtual table"), "{error}");
}

/// A change names the app's own host tables alone: a put of coven's fails
/// the call as a bug and changes nothing.
#[tokio::test]
async fn a_change_reaches_no_table_of_covens() {
    let store = TestStore::new();
    let db = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&[PLAYING])
        .open()
        .await
        .unwrap();
    let changed = db
        .change_host_tables(|rows| {
            rows.put("now_playing", vec![text("main"), text(NOTE)]);
            rows.put("_coven_network", vec![Value::Integer(1), Value::Null, Value::Integer(0)]);
        })
        .await;
    assert!(matches!(changed, Err(DbError::Bug(_))), "{changed:?}");
    let rows = db
        .read(|sql| {
            Ok::<_, DbError>(
                sql.query_row("SELECT count(*) FROM now_playing", [], |r| r.get::<_, i64>(0))?,
            )
        })
        .await
        .unwrap();
    assert_eq!(rows, 0);
    db.close().await.unwrap();
}

/// A read-only handle reads the app's host tables with rows of its own,
/// empty as it opens, whatever the writable handle put.
#[tokio::test]
async fn a_read_only_handle_has_its_own_rows() {
    let store = TestStore::new();
    let db = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&[PLAYING])
        .open()
        .await
        .unwrap();
    db.change_host_tables(|rows| rows.put("now_playing", vec![text("main"), text(NOTE)]))
        .await
        .unwrap();
    let reading = store
        .builder(notes_tables(), notes_migrations())
        .host_tables(&[PLAYING])
        .open_read_only()
        .await
        .unwrap();
    let players = |handle_rows: &'static str| {
        move |sql: crate::SqlReadContext<'_>| {
            Ok::<_, DbError>(sql.query(handle_rows, [], |r| r.get::<_, String>(0))?)
        }
    };
    const PLAYERS: &str = "SELECT player FROM now_playing ORDER BY player";
    assert_eq!(reading.read(players(PLAYERS)).await.unwrap(), Vec::<String>::new());
    reading
        .change_host_tables(|rows| rows.put("now_playing", vec![text("widget"), text("n2")]))
        .await
        .unwrap();
    assert_eq!(reading.read(players(PLAYERS)).await.unwrap(), vec!["widget".to_owned()]);
    assert_eq!(db.read(players(PLAYERS)).await.unwrap(), vec!["main".to_owned()]);
    reading.close().await.unwrap();
    db.close().await.unwrap();
}

/// A table or view of an app's host table's name would take its place in
/// every read, so app SQL can make none, in a migration or later.
#[tokio::test]
async fn no_table_or_view_takes_an_apps_host_tables_name() {
    let error = written("CREATE TABLE Now_Playing (player TEXT NOT NULL PRIMARY KEY)").await;
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

#[tokio::test]
async fn no_temporary_view_takes_an_apps_host_tables_name() {
    let error = written("CREATE TEMP VIEW now_playing AS SELECT 1 AS player").await;
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

#[tokio::test]
async fn no_table_is_renamed_to_an_apps_host_tables_name() {
    let error = written("ALTER TABLE notes RENAME TO now_playing").await;
    assert!(matches!(error, DbError::StatementForbidden { .. }), "{error:?}");
}

/// A migration that makes a table of an app's host table's name fails the
/// open.
#[tokio::test]
async fn a_migration_that_takes_an_apps_host_tables_name_fails_the_open() {
    let store = TestStore::new();
    let mut migrations = notes_migrations();
    migrations.push(crate::Migration::addition(
        2,
        "playing",
        "CREATE TABLE now_playing (player TEXT NOT NULL PRIMARY KEY)",
    ));
    let opened = store.builder(notes_tables(), migrations).host_tables(&[PLAYING]).open().await;
    let error = opened.err().expect("the migration fails the open").to_string();
    assert!(error.contains("naming a table or view after a host table"), "{error}");
}
