use crate::test_support::{next, TestStore};
use crate::test_utils::{notes_migrations, notes_tables};
use coven_database_base::{DbError, OpenError, SchemaError};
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
    let mut playing: coven_database_base::LiveQuery<_, DbError> =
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
            rows.put(
                "_coven_network",
                vec![Value::Integer(1), Value::Null, Value::Integer(0), Value::Integer(1)],
            );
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

/// A migration that makes a table of an app's host table's name fails the
/// open.
#[tokio::test]
async fn a_migration_that_takes_an_apps_host_tables_name_fails_the_open() {
    let store = TestStore::new();
    let mut migrations = notes_migrations();
    migrations.push(coven_database_transactions::Migration::addition(
        2,
        "playing",
        "CREATE TABLE now_playing (player TEXT NOT NULL PRIMARY KEY)",
    ));
    let opened = store.builder(notes_tables(), migrations).host_tables(&[PLAYING]).open().await;
    let error = opened.err().expect("the migration fails the open").to_string();
    assert!(error.contains("naming a table or view after a host table"), "{error}");
}
