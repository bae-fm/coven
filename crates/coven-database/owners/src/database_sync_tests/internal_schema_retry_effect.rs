use crate::test_support::{database_error, TestStore};
use crate::test_utils::notes_tables;
use coven_database_base::internal_schema::retry_effect::{RetryState, RetrySync};
use coven_database_base::DbError;
use coven_database_transactions::Migration;
use std::time::{Duration, SystemTime};

/// The app's notes.
const NOTES: &str = "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)";

type Row = (String, Option<i64>);

const EFFECT: &str = "SELECT effect,cooling_until FROM coven_retry_effect";

fn effect_row(sql: crate::SqlReadContext<'_>) -> Result<Row, DbError> {
    Ok(sql.query_row(EFFECT, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

/// The row `effect_row` reads, as a live query follows it.
fn followed_effect() -> crate::test_utils::LiveSql<Row, Row> {
    crate::test_utils::LiveSql::of(EFFECT, |r| Ok((r.get(0)?, r.get(1)?))).one()
}

/// Write `state` and return it as committed.
async fn change(db: &crate::StoreDatabase, state: RetryState) -> RetryState {
    db.change_retry_state(move |_| state, |committed| committed).await.unwrap()
}

fn syncing(held: bool, cooling_until: Option<SystemTime>) -> RetryState {
    RetryState { sync: RetrySync::Started { cooling_until }, held }
}

fn stopped(held: bool) -> RetryState {
    RetryState { sync: RetrySync::Stopped, held }
}

/// The effect is computed from the row's state as each change commits, and
/// a live query of the view sees each one in order: not syncing, a pass, a
/// cooldown with its end, a held failure over the cooldown, and stopping,
/// which drops the cooldown and keeps the failure (E4, E5).
#[tokio::test]
async fn a_live_query_follows_each_retry_effect_as_it_changes() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let mut row = crate::test_utils::Followed::<_, DbError>::new(db.subscribe(followed_effect()));
    assert_eq!(row.next().await, ("not_syncing".into(), None));
    change(&db, syncing(false, None)).await;
    assert_eq!(row.next().await, ("pass".into(), None));
    let until = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_000);
    change(&db, syncing(false, Some(until))).await;
    assert_eq!(row.next().await, ("cooling_down".into(), Some(1_700_000_000_000)));
    change(&db, syncing(true, Some(until))).await;
    assert_eq!(row.next().await, ("failed".into(), Some(1_700_000_000_000)));
    let committed = change(&db, stopped(true)).await;
    assert_eq!(committed, stopped(true));
    assert_eq!(row.next().await, ("not_syncing".into(), None));
    db.close().await.unwrap();
}

/// The retry state is the process's own: a store that a writer closed while
/// syncing opens with sync stopped and nothing held, since no row outlasts
/// the process, and no connection plans until sync starts there.
#[tokio::test]
async fn a_reopened_store_shows_sync_not_running() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    change(&db, syncing(true, None)).await;
    db.close().await.unwrap();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    assert_eq!(db.read(effect_row).await.unwrap(), ("not_syncing".into(), None));
    let seen = db.change_retry_state(|state| state, |state| state).await.unwrap();
    assert_eq!(seen, stopped(false));
    db.close().await.unwrap();
}

/// `coven_retry_effect` is a view of coven's: the app can't write it, and
/// can't follow it with a trigger (§9.4).
#[tokio::test]
async fn the_app_cant_write_the_retry_effect_or_follow_it() {
    let store = TestStore::new();
    let error = store
        .builder(
            notes_tables(),
            vec![
                Migration::addition(1, "notes", NOTES),
                Migration::addition(
                    2,
                    "follow",
                    "CREATE TRIGGER effect_logged INSTEAD OF UPDATE ON coven_retry_effect BEGIN
                         SELECT 1;
                     END",
                ),
            ],
        )
        .open()
        .await
        .err()
        .expect("the trigger is refused");
    let expected = DbError::InternalTable { table: "coven_retry_effect".into() };
    assert_eq!(database_error(error).to_string(), expected.to_string());
    let db = store
        .builder(notes_tables(), vec![Migration::addition(1, "notes", NOTES)])
        .open()
        .await
        .unwrap();
    let error =
        crate::write::tests::sql(&db, "UPDATE coven_retry_effect SET syncing=1").await.unwrap_err();
    assert!(
        matches!(
            &error,
            DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(_, Some(message)))
                if message == "cannot modify coven_retry_effect because it is a view"
        ),
        "{error:?}"
    );
    db.close().await.unwrap();
}

/// A read-only handle reads `coven_retry_effect` as any handle does, and it
/// shows the sync of the handle's own process, which runs none there: not
/// syncing, while the writer syncs (E5).
#[tokio::test]
async fn a_read_only_handle_reads_its_own_retry_effect() {
    let store = TestStore::new();
    let migrations = || vec![Migration::addition(1, "notes", NOTES)];
    let writer = store.builder(notes_tables(), migrations()).open().await.unwrap();
    change(&writer, syncing(false, None)).await;
    let reader = store.builder(notes_tables(), migrations()).open_read_only().await.unwrap();
    assert_eq!(writer.read(effect_row).await.unwrap(), ("pass".into(), None));
    assert_eq!(reader.read(effect_row).await.unwrap(), ("not_syncing".into(), None));
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}
