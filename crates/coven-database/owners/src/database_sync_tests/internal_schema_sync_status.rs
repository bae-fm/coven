use crate::test_support::{database_error, TestStore};
use crate::test_utils::notes_tables;
use coven_database_base::internal_schema::sync_status::{read as row, status};
use coven_database_base::{
    DbError, PassMove, RecordedLocation, RelayFacts, StoredLocation, SyncStatusRow, VouchFacts,
};
use coven_database_transactions::Migration;
use std::time::{Duration, SystemTime};

/// The app's notes.
const NOTES: &str = "CREATE TABLE notes (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)";

fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(millis)
}

/// A location on `provider`, as sync stores it.
fn stored(provider: &str) -> StoredLocation {
    StoredLocation { provider: provider.into(), location: format!("{{\"{provider}\":{{}}}}") }
}

fn connected() -> RecordedLocation<StoredLocation> {
    RecordedLocation::Connected(stored("S3"))
}

/// A new store has its row from its creation on, saying no storage is set
/// up, no pass has ended and sync never finished, so a live query on it has
/// one before any open writes it (E4, E5).
#[tokio::test]
async fn a_new_store_reads_no_storage_set_up() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let mut rows = db.subscribe::<_, DbError>(status());
    assert_eq!(
        rows.next_inline().await.unwrap().unwrap(),
        SyncStatusRow {
            location: RecordedLocation::None,
            last_pass: None,
            moved: None,
            last_synced: None,
        }
    );
    db.record_location(RecordedLocation::SignedOut(stored("Dropbox")), None).await.unwrap();
    assert_eq!(
        rows.next_inline().await.unwrap().unwrap().location,
        RecordedLocation::SignedOut("Dropbox".into())
    );
    db.close().await.unwrap();
}

/// The location as the row holds it, as a live query follows it.
fn location() -> coven_database_base::CovenRead<Option<String>, Option<String>> {
    let sql = "SELECT location FROM coven_sync_status";
    coven_database_base::CovenRead::new(sql, coven_database_base::unbound, |r| r.get(0)).one()
}

/// Ben renames Household's folder to Family. Ana's laptop records the new
/// label as it connects, and her app's live query of the location hears it,
/// though the provider and the credentials stay as they were (§20.2, E4).
#[tokio::test]
async fn a_new_label_rewrites_the_location() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let labelled = |folder: &str| {
        RecordedLocation::Connected(StoredLocation {
            provider: "Dropbox".into(),
            location: format!("{{\"Dropbox\":{{\"folder\":\"{folder}\"}}}}"),
        })
    };
    let mut locations = db.subscribe::<_, DbError>(location());
    assert_eq!(locations.next_inline().await.unwrap().unwrap(), None);
    db.record_location(labelled("Household"), None).await.unwrap();
    let household = locations.next_inline().await.unwrap().unwrap();
    assert_eq!(household.as_deref(), Some("{\"Dropbox\":{\"folder\":\"Household\"}}"));
    db.record_location(labelled("Family"), None).await.unwrap();
    let family = locations.next_inline().await.unwrap().unwrap();
    assert_eq!(family.as_deref(), Some("{\"Dropbox\":{\"folder\":\"Family\"}}"));
    db.close().await.unwrap();
}

/// Another computer keeps Household, and Ana's phone comes home: a live query
/// of the route hears each kind of address that carries the connection. The
/// route belongs to the process, so the store opens again with none known.
#[tokio::test]
async fn a_live_query_of_the_route_runs_again_as_it_changes() {
    let route = || {
        let sql = "SELECT route FROM coven_sync_status";
        coven_database_base::CovenRead::new(sql, coven_database_base::unbound, |row| {
            row.get::<_, Option<String>>(0)
        })
        .one()
    };
    let store = TestStore::new();
    let open = || store.builder(notes_tables(), crate::test_utils::notes_migrations()).open();
    let db = open().await.unwrap();
    let mut routes = db.subscribe::<_, DbError>(route());
    assert_eq!(routes.next_inline().await.unwrap().unwrap(), None);
    for shown in ["none", "external", "local"] {
        db.record_route(shown);
        assert_eq!(routes.next_inline().await.unwrap().unwrap().as_deref(), Some(shown));
    }
    db.close().await.unwrap();
    let db = open().await.unwrap();
    assert_eq!(db.subscribe::<_, DbError>(route()).next_inline().await.unwrap().unwrap(), None);
    db.close().await.unwrap();
}

/// What the app's relay tells an installation reaches a live query as it changes,
/// with the time where the relay told one (§20.2). Like the route, it belongs to
/// the process.
#[tokio::test]
async fn a_live_query_of_the_relay_runs_again_as_it_changes() {
    type Shown = (Option<String>, Option<String>, Option<i64>);
    let relay = || {
        let sql = "SELECT relay_serving,relay_limit,relay_until FROM coven_sync_status";
        coven_database_base::CovenRead::new(sql, coven_database_base::unbound, |row| {
            Ok::<Shown, sqlive::rusqlite::Error>((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .one()
    };
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let mut shown = db.subscribe::<_, DbError>(relay());
    assert_eq!(shown.next_inline().await.unwrap().unwrap(), (None, None, None));
    for (facts, expected) in [
        (RelayFacts::Serving("open", None), (Some("open".into()), None, None)),
        (
            RelayFacts::Serving("over_limit", Some(9_000)),
            (Some("over_limit".into()), None, Some(9_000)),
        ),
        (
            RelayFacts::Limit("day_bytes", Some(9_000)),
            (None, Some("day_bytes".into()), Some(9_000)),
        ),
        (
            RelayFacts::Limit("too_many_devices", None),
            (None, Some("too_many_devices".into()), None),
        ),
        (RelayFacts::Silent, (None, None, None)),
    ] {
        db.record_relay(facts);
        assert_eq!(shown.next_inline().await.unwrap().unwrap(), expected);
    }
    db.close().await.unwrap();
}

/// How the device stands as the one that vouches at the relay reaches a live query
/// as it changes, and belongs to the process like the relay's facts (§20.2).
#[tokio::test]
async fn a_live_query_of_the_vouch_runs_again_as_it_changes() {
    type Shown = (Option<String>, Option<i64>, Option<i64>);
    let vouch = || {
        let sql = "SELECT relay_vouch,relay_vouch_until,relay_vouch_next FROM coven_sync_status";
        coven_database_base::CovenRead::new(sql, coven_database_base::unbound, |row| {
            Ok::<Shown, sqlive::rusqlite::Error>((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .one()
    };
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let mut shown = db.subscribe::<_, DbError>(vouch());
    assert_eq!(shown.next_inline().await.unwrap().unwrap(), (None, None, None));
    for (standing, until, next) in [
        ("asking", None, None),
        ("valid", Some(9_000), None),
        ("unanswered", Some(9_000), Some(7_000)),
        ("cannot_attest", None, None),
    ] {
        db.record_vouch(VouchFacts { standing, until, next });
        let expected = (Some(standing.into()), until, next);
        assert_eq!(shown.next_inline().await.unwrap().unwrap(), expected);
    }
    db.close().await.unwrap();
}

/// The last synced time never goes backward: a write keeps the later of
/// the kept time and its own, so a clock set back moves nothing, and a pass
/// that didn't reach the end leaves it. Ending a pass records that no pass
/// moves (§19.1).
#[tokio::test]
async fn the_last_synced_time_never_goes_backward() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    db.record_location(connected(), Some(at(5_000))).await.unwrap();
    db.record_moved(PassMove::Read).await.unwrap();
    assert_eq!(db.read_committed(row).await.unwrap().moved, Some(PassMove::Read));
    db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(4_000))).await.unwrap();
    let read = db.read_committed(row).await.unwrap();
    assert_eq!((read.moved, read.last_synced), (None, Some(at(5_000))));
    db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(9_000))).await.unwrap();
    assert_eq!(db.read_committed(row).await.unwrap().last_synced, Some(at(9_000)));
    let offline = br#"{"Offline":{"failure":"Network","error":"one"}}"#.to_vec();
    db.record_pass_end(offline.clone(), None).await.unwrap();
    assert_eq!(
        db.read_committed(row).await.unwrap(),
        SyncStatusRow {
            location: RecordedLocation::Connected("S3".into()),
            last_pass: Some(offline),
            moved: None,
            last_synced: Some(at(9_000)),
        }
    );
    db.record_location(connected(), Some(at(7_000))).await.unwrap();
    assert_eq!(db.read_committed(row).await.unwrap().last_synced, Some(at(9_000)));
    db.close().await.unwrap();
}

/// How the running pass ended and that it moves no more become readable in
/// one commit: a read made as soon as SQLite has committed the end, before
/// the write returns, shows both (§19.1).
#[tokio::test]
async fn a_pass_end_and_its_last_move_change_in_one_commit() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    db.record_moved(PassMove::Claimed).await.unwrap();
    let (committed, mut commits) = tokio::sync::mpsc::unbounded_channel();
    let (go_on, held) = std::sync::mpsc::channel::<()>();
    db.test_on_write_checkpoint(move |point| {
        if point == coven_database_base::store_call::WriteCheckpoint::Committed {
            committed.send(()).unwrap();
            held.recv().unwrap();
        }
    })
    .await
    .unwrap();
    let ending = tokio::spawn({
        let db = db.clone();
        async move { db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(9_000))).await }
    });
    commits.recv().await.unwrap();
    let read = db.read_committed(row).await.unwrap();
    go_on.send(()).unwrap();
    ending.await.unwrap().unwrap();
    assert_eq!((read.last_synced, read.moved), (Some(at(9_000)), None));
    drop(go_on);
    db.close().await.unwrap();
}

/// The facts of the sync a process runs end with it, and the others stay:
/// a store that its writer closed mid-pass, with a location recorded, opens
/// with nothing moving and no location until its open records one, and
/// keeps how the last pass ended and when sync last finished (§19.1).
#[tokio::test]
async fn a_reopened_store_keeps_only_the_last_pass_and_sync_time() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    db.record_location(connected(), Some(at(5_000))).await.unwrap();
    db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(6_000))).await.unwrap();
    db.record_moved(PassMove::Claimed).await.unwrap();
    db.close().await.unwrap();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    assert_eq!(
        db.read_committed(row).await.unwrap(),
        SyncStatusRow {
            location: RecordedLocation::None,
            last_pass: Some(b"\"Synced\"".to_vec()),
            moved: None,
            last_synced: Some(at(6_000)),
        }
    );
    db.close().await.unwrap();
}

/// Once a store-wide worker's panic halts sync, its failure stands until
/// the store reopens: no pass end, last pass or move writes over it, and
/// the status shows the halt (E15).
#[tokio::test]
async fn a_halt_keeps_its_failure_until_the_store_reopens() {
    let store = TestStore::new();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    let halted = |db: &coven_database_base::sqlite::StoreSql| {
        Ok::<_, DbError>(
            db.query_row("SELECT halted FROM coven_sync_status", [], |r| r.get::<_, bool>(0))?,
        )
    };
    db.record_moved(PassMove::Read).await.unwrap();
    let failed = br#"{"Failed":{"error":"WorkerFailed"}}"#.to_vec();
    db.record_halt(failed.clone()).await.unwrap();
    db.record_moved(PassMove::Claimed).await.unwrap();
    db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(9_000))).await.unwrap();
    db.record_last_pass(b"\"Synced\"".to_vec()).await.unwrap();
    let read = db.read_committed(row).await.unwrap();
    assert_eq!((read.last_pass, read.moved, read.last_synced), (Some(failed), None, None));
    assert!(db.read_committed(halted).await.unwrap());
    db.close().await.unwrap();
    let db =
        store.builder(notes_tables(), crate::test_utils::notes_migrations()).open().await.unwrap();
    assert!(!db.read_committed(halted).await.unwrap());
    db.record_pass_end(b"\"Synced\"".to_vec(), Some(at(9_000))).await.unwrap();
    assert_eq!(db.read_committed(row).await.unwrap().last_synced, Some(at(9_000)));
    db.close().await.unwrap();
}

/// `coven_sync_status` is a view of coven's: the app can't write it, and
/// can't follow it with a trigger (§9.4).
#[tokio::test]
async fn the_app_cant_write_the_sync_status_or_follow_it() {
    let store = TestStore::new();
    let error = store
        .builder(
            notes_tables(),
            vec![
                Migration::addition(1, "notes", NOTES),
                Migration::addition(
                    2,
                    "follow",
                    "CREATE TRIGGER titled INSTEAD OF UPDATE ON coven_sync_status BEGIN
                         UPDATE notes SET title=NEW.storage;
                     END",
                ),
            ],
        )
        .open()
        .await
        .err()
        .expect("the trigger is refused");
    let expected = DbError::InternalTable { table: "coven_sync_status".into() };
    assert_eq!(database_error(error).to_string(), expected.to_string());
    let db = store
        .builder(notes_tables(), vec![Migration::addition(1, "notes", NOTES)])
        .open()
        .await
        .unwrap();
    let error = crate::write::tests::sql(&db, "UPDATE coven_sync_status SET moved='read'")
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(_, Some(message)))
                if message == "cannot modify coven_sync_status because it is a view"
        ),
        "{error:?}"
    );
    db.close().await.unwrap();
}

/// A read-only handle reads `coven_sync_status` as any handle does,
/// directly and through the app's view. It shows the sync of its own
/// process, which runs none there: nothing moves while the writer's pass
/// moves a slot, with the location its open recorded, and the last pass
/// the writer committed (E5).
#[tokio::test]
async fn a_read_only_handle_reads_its_own_sync_status() {
    let store = TestStore::new();
    let migrations = || {
        vec![
            Migration::addition(1, "notes", NOTES),
            Migration::addition(
                2,
                "view",
                "CREATE VIEW sync_state AS SELECT storage,moved,last_pass FROM coven_sync_status",
            ),
        ]
    };
    let writer = store.builder(notes_tables(), migrations()).open().await.unwrap();
    writer.record_location(connected(), None).await.unwrap();
    writer.record_last_pass(b"\"Synced\"".to_vec()).await.unwrap();
    writer.record_moved(PassMove::Read).await.unwrap();
    assert_eq!(writer.read_committed(row).await.unwrap().moved, Some(PassMove::Read));
    let reader = store.builder(notes_tables(), migrations()).open_read_only().await.unwrap();
    reader.record_location(RecordedLocation::SignedOut(stored("S3")));
    for statement in [
        "SELECT storage,moved,last_pass FROM coven_sync_status",
        "SELECT storage,moved,last_pass FROM sync_state",
    ] {
        let read = reader
            .read(move |sql| {
                Ok::<_, DbError>(sql.query_row(statement, [], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                })?)
            })
            .await
            .unwrap();
        assert_eq!(read, ("signed_out".into(), None, Some(b"\"Synced\"".to_vec())), "{statement}");
    }
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}
