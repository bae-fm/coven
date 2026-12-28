//! Test support for the published merge state's tables: filling them for the
//! plan audit, and the full scans their statements' plans may contain.

use coven_database::test_support::records;
use coven_database::test_support::sql;
use coven_database::test_support::TestStore;
use coven_database_base::{DbError, OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::value::Value;
use coven_merge::Audience;

fn synced(tables: &[&str]) -> Vec<SyncedTable> {
    tables.iter().map(|t| SyncedTable::new(*t, RowIdentity::SharedKey)).collect()
}

/// Count every write this device has made so far, as its slots coming back would.
async fn count_own(database: &coven_database::StoreDatabase) {
    for record in records(database) {
        database.receive(record.into()).await.unwrap();
    }
}

fn published(database: &coven_database::StoreDatabase, table: &str) -> i64 {
    database.inspect_writer(|db, _| {
        db.query_row(
            "SELECT count(*) FROM _coven_published_rows WHERE table_name=?1",
            [table],
            |r| r.get(0),
        )
        .unwrap()
    })
}

/// Ana's library holds a hundred counted tracks and one note she edited on
/// this device, not yet counted. A migration of `notes` keeps the counted
/// state of only the rows it changes beside the queue: the note, never the
/// tracks it doesn't touch.
#[tokio::test]
async fn a_migration_keeps_the_counted_state_of_only_the_rows_it_changes() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT);
         CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let tables = || synced(&["notes", "tracks"]);
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100)
           INSERT INTO tracks SELECT printf('t%03d',i),'Track' FROM n;
         INSERT INTO notes VALUES('n','Title')",
    )
    .await
    .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE notes SET title='Queued' WHERE id='n'").await.unwrap();
    assert_eq!((published(&db, "notes"), published(&db, "tracks")), (1, 0));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(
        2,
        "name",
        "ALTER TABLE notes RENAME COLUMN title TO name",
        OldWrites::Drop,
        tables(),
    ));
    let db = store.builder(tables(), migrations).open().await.unwrap();
    assert_eq!(published(&db, "tracks"), 0, "the migration kept untouched tracks");
    assert_eq!(published(&db, "notes"), 1);
    db.close().await.unwrap();
}

/// Ana wrote 10 notes on this device while it was offline, and none is
/// counted yet. Then two slots from Ben's device arrive, each editing a
/// counted note of his that none of hers touches. Applying a slot puts back
/// and keeps aside again only the rows it reaches, so none of her 10.
#[tokio::test]
async fn slots_beside_unsent_rows_put_back_only_the_rows_they_reach() {
    const UNSENT: i64 = 10;
    const SLOTS: usize = 2;
    let store = TestStore::new();
    let migrations = vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    )];
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<1)
           INSERT INTO notes SELECT 'counted '||i,'Ben' FROM n",
    )
    .await
    .unwrap();
    count_own(&db).await;
    sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<9)
           INSERT INTO notes SELECT 'unsent '||i,'Ana' FROM n",
    )
    .await
    .unwrap();
    assert_eq!(published(&db, "notes"), UNSENT);
    let counter = coven_database::test_utils::WorkCounter::new();
    db.test_track_work(counter.clone()).await.unwrap();
    for slot in 0..SLOTS {
        let title = [("title", Value::Text(format!("edit {slot}")))];
        coven_database::test_support::remote_update_beside_queue(
            &db,
            "notes",
            &format!("counted {slot}"),
            &title,
        )
        .await;
    }
    let rebuilt = counter.take().published_rows;
    assert_eq!(published(&db, "notes"), UNSENT);
    let titles: Vec<(String, String)> = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT id,title FROM notes WHERE id IN ('counted 0','counted 1','unsent 0','unsent 9') ORDER BY id",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(
        titles,
        [
            ("counted 0".into(), "edit 0".into()),
            ("counted 1".into(), "edit 1".into()),
            ("unsent 0".into(), "Ana".into()),
            ("unsent 9".into(), "Ana".into()),
        ]
    );
    assert_eq!(rebuilt, 0);
    db.close().await.unwrap();
}

/// The merge state of `albums` row `id` the counted projection a snapshot
/// reads shows, or `None` while it shows no such row.
fn counted_state(
    database: &coven_database::StoreDatabase,
    id: &str,
) -> Option<coven_merge::RowState<Value>> {
    let key = coven_database::test_support::text_key(id);
    let album = |row: &coven_merge::RowId| row.table == "albums" && row.key == key;
    database.inspect_writer_schema(|db, call, schema| {
        let mut state = None;
        coven_database_domains::history::snapshot_view::rows(
            db,
            call,
            schema,
            &Audience::Store,
            |row| {
                if album(row.state.row()) {
                    state = Some(row.state);
                }
                Ok::<_, DbError>(())
            },
        )
        .unwrap();
        let removals = coven_database_domains::history::published::removals(
            db,
            call,
            &schema.schema,
            &schema.rules,
        )
        .unwrap();
        let mut taken_out = false;
        coven_database_domains::history::snapshot_view::losses(
            db,
            call,
            schema,
            &removals,
            &Audience::Store,
            |loss| {
                taken_out |= album(&loss.row)
                    && matches!(loss.cause, coven_format::loss::LossCause::Rules(_));
                Ok::<_, DbError>(())
            },
        )
        .unwrap();
        let state = state.expect("the album has merge state");
        (state.present() && !taken_out).then_some(state)
    })
}

/// Whether the counted projection a snapshot reads shows `albums` row `id`.
fn counted_visible(database: &coven_database::StoreDatabase, id: &str) -> bool {
    counted_state(database, id).is_some()
}

/// The counted projection a snapshot reads of `albums` row `id`: its
/// `artist`, or `None` while it shows no such row.
fn counted_artist(database: &coven_database::StoreDatabase, id: &str) -> Option<Value> {
    counted_state(database, id).map(|state| state.cells()["artist"].value.value.clone())
}

/// Open a store whose counted album `first` is by counted artist Ana, then
/// run `migration` as version 2 over it.
async fn migrate_counted_album(
    schema: &'static str,
    migration: &'static str,
) -> (TestStore, coven_database::StoreDatabase) {
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", schema)];
    let tables = || synced(&["artists", "albums"]);
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(&db, "INSERT INTO artists VALUES('ana','Ana'); INSERT INTO albums VALUES('first','ana')")
        .await
        .unwrap();
    count_own(&db).await;
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(2, "parents", migration, OldWrites::Drop, tables()));
    let db = store.builder(tables(), migrations).open().await.unwrap();
    assert_eq!(published(&db, "albums"), 1, "the migration kept the album aside");
    (store, db)
}

/// Apply a slot from another device that renames counted artist Ana, ahead
/// of the migration's write still in the queue.
async fn rename_ana(database: &coven_database::StoreDatabase) {
    let name = [("name", Value::Text("Ana B".into()))];
    coven_database::test_support::remote_update_beside_queue(database, "artists", "ana", &name)
        .await;
    let waiting = database.inspect_writer(|db, _| {
        coven_database_transactions::slots::queued_writes::present(db).unwrap()
    });
    assert!(waiting, "the migration's write still waits for its slot");
}

/// A migration that deletes a parent row deletes its children too, through
/// their foreign key's ON DELETE CASCADE. Those children keep their counted
/// state beside the queue as the parent does: until the migration's write is
/// counted, a snapshot shows Ana's album as the slots left it (§18.1).
#[tokio::test]
async fn a_migrations_cascading_delete_keeps_the_childrens_counted_state() {
    let (_store, db) = migrate_counted_album(
        "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY, name TEXT);
         CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,
           artist TEXT REFERENCES artists(id) ON DELETE CASCADE)",
        "DELETE FROM artists WHERE id='ana'",
    )
    .await;
    let shown: Vec<String> =
        db.inspect_writer(|db, _| db.query("SELECT id FROM albums", [], |r| r.get(0)).unwrap());
    assert!(shown.is_empty(), "the cascade deleted the album");
    assert_eq!(counted_artist(&db, "first"), Some(Value::Text("ana".into())));
    // A slot puts the counted state back, applies over it, and folds the
    // migration's write over the result again.
    rename_ana(&db).await;
    assert_eq!(counted_artist(&db, "first"), Some(Value::Text("ana".into())));
    let shown: Vec<String> =
        db.inspect_writer(|db, _| db.query("SELECT id FROM albums", [], |r| r.get(0)).unwrap());
    assert!(shown.is_empty(), "the migration's write deletes the album again");
    db.close().await.unwrap();
}

/// A migration that rebuilds a parent table drops the old one, and SQLite
/// deletes its rows first, setting each child's reference to NULL through
/// ON DELETE SET NULL. The children keep their counted state as the parent
/// does (§18.1).
#[tokio::test]
async fn a_migrations_dropped_parent_keeps_the_childrens_counted_state() {
    let (_store, db) = migrate_counted_album(
        "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY, name TEXT);
         CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,
           artist TEXT REFERENCES artists(id) ON DELETE SET NULL)",
        "CREATE TABLE artists_new(id TEXT NOT NULL PRIMARY KEY, name TEXT, born INTEGER);
         INSERT INTO artists_new SELECT id,name,NULL FROM artists;
         DROP TABLE artists;
         ALTER TABLE artists_new RENAME TO artists",
    )
    .await;
    let artist: Option<String> = db.inspect_writer(|db, _| {
        db.query_row("SELECT artist FROM albums WHERE id='first'", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(artist, None, "dropping the parent table set the reference to NULL");
    assert_eq!(counted_artist(&db, "first"), Some(Value::Text("ana".into())));
    rename_ana(&db).await;
    assert_eq!(counted_artist(&db, "first"), Some(Value::Text("ana".into())));
    let artist: Option<String> = db.inspect_writer(|db, _| {
        db.query_row("SELECT artist FROM albums WHERE id='first'", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(artist, None, "the migration's write sets the reference to NULL again");
    db.close().await.unwrap();
}

/// Ana's counted album `first` holds a count another device set below the
/// CHECK that version 1 declares, so the slots take it out (§9.3), while her
/// own edit of its title waits in the queue and keeps its counted state
/// aside. Version 2 drops that CHECK. The counted projection is the slots'
/// state under the schema the database has now, so a snapshot shows the
/// album again: whether a kept row shows is worked out under the current
/// rules, never kept from the rules it was captured under.
#[tokio::test]
async fn a_kept_row_shows_under_the_rules_a_migration_leaves() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT,
           count INTEGER CHECK(count > 0))";
    const UNCHECKED: &str =
        "CREATE TABLE albums_new(id TEXT NOT NULL PRIMARY KEY, title TEXT, count INTEGER);
         INSERT INTO albums_new SELECT id,title,count FROM albums;
         DROP TABLE albums;
         ALTER TABLE albums_new RENAME TO albums";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let tables = || synced(&["albums"]);
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('first','First',1)").await.unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET title='Queued' WHERE id='first'").await.unwrap();
    coven_database::test_support::remote_update_beside_queue(
        &db,
        "albums",
        "first",
        &[("count", Value::Integer(-1))],
    )
    .await;
    assert!(!counted_visible(&db, "first"), "the CHECK takes the counted album out");
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(2, "unchecked", UNCHECKED, OldWrites::Drop, tables()));
    let db = store.builder(tables(), migrations).open().await.unwrap();
    assert_eq!(published(&db, "albums"), 1, "the album is still kept aside");
    assert!(counted_visible(&db, "first"), "no rule takes the counted album out now");
    db.close().await.unwrap();
}

/// The counted losses a snapshot of the store reads.
fn counted_losses(database: &coven_database::StoreDatabase) -> Vec<coven_format::loss::Loss> {
    database.inspect_writer_schema(|db, call, schema| {
        let removals = coven_database_domains::history::published::removals(
            db,
            call,
            &schema.schema,
            &schema.rules,
        )
        .unwrap();
        let mut losses = Vec::new();
        coven_database_domains::history::snapshot_view::losses(
            db,
            call,
            schema,
            &removals,
            &Audience::Store,
            |loss| {
                losses.push(loss);
                Ok::<_, DbError>(())
            },
        )
        .unwrap();
        losses
    })
}

/// The `title` a whole-row loss holds.
fn lost_title(loss: &coven_format::loss::Loss) -> &Value {
    match &loss.values {
        coven_format::loss::LossValues::Row(cells) => &cells["title"].value.value,
        values => panic!("a whole-row loss, not {values:?}"),
    }
}

/// The losses the app shows.
fn app_losses(database: &coven_database::StoreDatabase) -> Vec<coven_format::loss::Loss> {
    database.inspect_writer(|db, _| {
        let mut losses = Vec::new();
        coven_database_domains::merge::loss_record::visit(db, &Audience::Store, |loss| {
            losses.push(loss);
            Ok::<_, DbError>(())
        })
        .unwrap();
        losses
    })
}

/// The `title` of the one frozen whole-row loss `losses` holds, taken out by
/// the CHECK `count > 0`.
fn frozen_title(losses: &[coven_format::loss::Loss]) -> &Value {
    let [loss] = losses else { panic!("one frozen loss, not {losses:?}") };
    assert!(loss.frozen);
    assert!(matches!(&loss.cause, coven_format::loss::LossCause::Rules(rules)
        if *rules == [coven_merge::Rule::Check("count > 0".into())].into()));
    lost_title(loss)
}

/// Ana's counted album `first` is taken out by its CHECK while her queued
/// title edit keeps it aside, and a slot shows it as the counted removal it
/// is. Then version 2 drops `albums`. A dropped table keeps its rows'
/// removal losses frozen (§18.7). The counted state's is the migration over
/// the slots so far: the counted title. The app's is the migration over her
/// whole queue, which her migration write records: her queued title. Each
/// state holds one, and once her edit and her migration write count, the
/// counted state holds the migration write's, as the raise's snapshot does
/// (§18.5).
#[tokio::test]
async fn a_dropped_table_freezes_a_kept_rows_counted_removal() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT,
           count INTEGER CHECK(count > 0)); CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(synced(&["albums", "notes"]), initial()).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('first','First',1); INSERT INTO notes VALUES('n','Note')")
        .await
        .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET title='Queued' WHERE id='first'").await.unwrap();
    coven_database::test_support::remote_update_beside_queue(
        &db,
        "albums",
        "first",
        &[("count", Value::Integer(-1))],
    )
    .await;
    let [counted] = &counted_losses(&db)[..] else { panic!("one counted removal loss") };
    assert!(!counted.frozen);
    assert_eq!(lost_title(counted), &Value::Text("First".into()));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(
        2,
        "drop",
        "DROP TABLE albums",
        OldWrites::Drop,
        synced(&["albums", "notes"]),
    ));
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    let first = Value::Text("First".into());
    let queued = Value::Text("Queued".into());
    assert_eq!(frozen_title(&counted_losses(&db)), &first);
    assert_eq!(frozen_title(&app_losses(&db)), &queued);
    // The next slot puts the counted state back and folds the queue again:
    // the migration write's freeze replaces the counted one in the app.
    let note = [("title", Value::Text("Ben's note".into()))];
    coven_database::test_support::remote_update_beside_queue(&db, "notes", "n", &note).await;
    assert_eq!(frozen_title(&counted_losses(&db)), &first);
    assert_eq!(frozen_title(&app_losses(&db)), &queued);
    // Her edit and her migration write count.
    count_own(&db).await;
    assert_eq!(frozen_title(&counted_losses(&db)), &queued);
    assert_eq!(frozen_title(&app_losses(&db)), &queued);
    db.close().await.unwrap();
}

/// Ana's album `first` passes its CHECK `a > 0 OR b > 0` through `b`. She
/// sets `a` on this device, and Ben clears `b`: the slots alone take the
/// album out, while her queued edit keeps it showing in the app. Version 2
/// drops `albums`. Freezing the kept state freezes the counted removal; the
/// app's album has none to freeze, so her migration write puts no lost value
/// of it, and removes the counted one once it counts (§18.7). The write's
/// slot changes the album's lost values, so it reaches the album: once her
/// queue is empty, nothing kept is left to put the counted removal back.
#[tokio::test]
async fn a_migration_write_reaches_the_counted_removal_it_replaces_with_none() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, a INTEGER, b INTEGER,
           CHECK(a > 0 OR b > 0)); CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(synced(&["albums", "notes"]), initial()).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('first',0,1); INSERT INTO notes VALUES('n','Note')")
        .await
        .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET a=1 WHERE id='first'").await.unwrap();
    coven_database::test_support::remote_update_beside_queue(
        &db,
        "albums",
        "first",
        &[("b", Value::Integer(0))],
    )
    .await;
    let [counted] = &counted_losses(&db)[..] else { panic!("one counted removal loss") };
    assert!(!counted.frozen);
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(
        2,
        "drop",
        "DROP TABLE albums",
        OldWrites::Drop,
        synced(&["albums", "notes"]),
    ));
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    let [counted] = &counted_losses(&db)[..] else { panic!("one counted removal loss") };
    assert!(counted.frozen);
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    // Her edit and her migration write count.
    count_own(&db).await;
    assert!(counted_losses(&db).is_empty(), "{:?}", counted_losses(&db));
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    db.close().await.unwrap();
}

/// Ana and Ben rename the album `first` at once, and once both count, one
/// title is a lost value. Ana, having seen it, retitles the album on this
/// device, which replaces the lost value: the app shows none, and the kept
/// album keeps it. Version 2 drops `title`. Freezing the kept state freezes
/// the counted lost value; the app's album has none to freeze, so her
/// migration write puts no lost value of it (§18.7). Ben's next slot sets
/// the album's `year`, which puts the kept album back, and the queued writes
/// that change it fold again: her retitle, which no longer sets a column
/// the album has, and her migration write, which replaces the counted lost
/// value with none.
#[tokio::test]
async fn a_slot_reaching_a_kept_row_folds_the_migration_write_that_replaces_its_lost_value() {
    const SCHEMA: &str =
        "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT, year INTEGER);
         CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let tables = || synced(&["albums", "notes"]);
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(
        &db,
        "INSERT INTO albums VALUES('first','First',1990); INSERT INTO notes VALUES('n','Note')",
    )
    .await
    .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET title='Ana' WHERE id='first'").await.unwrap();
    let rename = [("title", Value::Text("Ben".into()))];
    coven_database::test_support::remote_update_concurrent_with_queue(
        &db, "albums", "first", &rename,
    )
    .await;
    count_own(&db).await;
    assert_eq!(db.lost_values().await.unwrap().len(), 1);
    sql(&db, "UPDATE albums SET title='Ana again' WHERE id='first'").await.unwrap();
    assert_eq!(counted_losses(&db).len(), 1);
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(
        2,
        "drop title",
        "ALTER TABLE albums DROP COLUMN title",
        OldWrites::Drop,
        tables(),
    ));
    let db = store.builder(tables(), migrations).open().await.unwrap();
    let [counted] = &counted_losses(&db)[..] else { panic!("one counted lost value") };
    assert!(counted.frozen);
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    let year = [("year", Value::Integer(1991))];
    coven_database::test_support::remote_update_beside_queue(&db, "albums", "first", &year).await;
    let [counted] = &counted_losses(&db)[..] else { panic!("one counted lost value") };
    assert!(counted.frozen);
    assert!(app_losses(&db).is_empty(), "{:?}", app_losses(&db));
    db.close().await.unwrap();
}

/// Ana renames her counted album `first` on this device while Ben, who
/// hasn't seen that, renames it too. Folding her unsent rename over Ben's
/// leaves her title as a lost value the app shows, but the slots alone hold
/// only Ben's rename, so the counted projection has no loss. Version 2 drops
/// `albums`, freezing the app's lost value with the table (§18.7); the
/// counted projection still has none, before the next slot and after it.
#[tokio::test]
async fn a_dropped_table_keeps_a_kept_row_without_the_queues_losses() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT);
         CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(synced(&["albums", "notes"]), initial()).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('first','First'); INSERT INTO notes VALUES('n','Note')")
        .await
        .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET title='Queued' WHERE id='first'").await.unwrap();
    coven_database::test_support::remote_update_concurrent_with_queue(
        &db,
        "albums",
        "first",
        &[("title", Value::Text("Ben".into()))],
    )
    .await;
    assert_eq!(db.lost_values().await.unwrap().len(), 1, "the app shows Ana's title as lost");
    assert!(counted_losses(&db).is_empty());
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(
        2,
        "drop",
        "DROP TABLE albums",
        OldWrites::Drop,
        synced(&["albums", "notes"]),
    ));
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    assert_eq!(db.lost_values().await.unwrap().len(), 1, "the app keeps it frozen");
    assert!(counted_losses(&db).is_empty(), "{:?}", counted_losses(&db));
    // The next slot puts the counted state back and folds the queue again,
    // its migration's frozen loss included; the counted state still keeps
    // none.
    let note = [("title", Value::Text("Ben's note".into()))];
    coven_database::test_support::remote_update_beside_queue(&db, "notes", "n", &note).await;
    assert_eq!(db.lost_values().await.unwrap().len(), 1);
    assert!(counted_losses(&db).is_empty(), "{:?}", counted_losses(&db));
    db.close().await.unwrap();
}

/// Another device's insert of `albums` row `id`, titled `title`, at
/// generation 1.
fn album_insert(id: &str, title: &str) -> coven_format::write::RowChange {
    use coven_merge::{Change, ColumnValue, Operation};
    let value =
        |value: &str| ColumnValue { value: Value::Text(value.into()), parents: Default::default() };
    coven_format::write::RowChange {
        row: coven_database::test_support::store_row("albums", id),
        change: Change {
            generation: 0,
            operation: Operation::Insert(
                [("id".to_owned(), value(id)), ("title".to_owned(), value(title))].into(),
            ),
        },
        old: Default::default(),
        sources: Default::default(),
        creator: None,
        execution: Default::default(),
    }
}

/// Ana's queued rename of `first`, folded over Ben's concurrent one, keeps
/// it aside with her title as a lost value when version 2 drops `albums`;
/// version 3 makes a new `albums`, and Ben's device inserts its own `first`
/// there while her writes still wait. Kept rows go by table name and key, so
/// her dropped row's frozen lost value names Ben's new row too, and folding
/// her queue keeps that row aside: what is kept is the state the slots gave
/// it, so the next slot puts Ben's row back as it was, and the counted state
/// holds no lost value of it.
#[tokio::test]
async fn a_recreated_tables_row_keeps_its_counted_state_under_a_dropped_rows_name() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT);
         CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)";
    let store = TestStore::new();
    let mut migrations = vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(synced(&["albums", "notes"]), migrations.clone()).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('first','First'); INSERT INTO notes VALUES('n','Note')")
        .await
        .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET title='Queued' WHERE id='first'").await.unwrap();
    let rename = [("title", Value::Text("Ben".into()))];
    coven_database::test_support::remote_update_concurrent_with_queue(
        &db, "albums", "first", &rename,
    )
    .await;
    db.close().await.unwrap();
    migrations.push(Migration::breaking(
        2,
        "drop",
        "DROP TABLE albums",
        OldWrites::Drop,
        synced(&["albums", "notes"]),
    ));
    let db = store.builder(synced(&["notes"]), migrations.clone()).open().await.unwrap();
    db.close().await.unwrap();
    migrations.push(Migration::addition(
        3,
        "albums again",
        "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    ));
    let db = store.builder(synced(&["albums", "notes"]), migrations).open().await.unwrap();
    coven_database::test_support::remote_write_beside_queue(&db, album_insert("first", "Ben's"))
        .await;
    let shown = |db: &coven_database::StoreDatabase| -> Vec<(String, String)> {
        db.inspect_writer(|db, _| {
            db.query("SELECT id,title FROM albums", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
        })
    };
    assert_eq!(shown(&db), [("first".to_owned(), "Ben's".to_owned())]);
    let note = [("title", Value::Text("Ben's note".into()))];
    coven_database::test_support::remote_update_beside_queue(&db, "notes", "n", &note).await;
    assert_eq!(shown(&db), [("first".to_owned(), "Ben's".to_owned())]);
    assert!(counted_visible(&db, "first"));
    assert!(counted_losses(&db).is_empty(), "{:?}", counted_losses(&db));
    assert_eq!(db.lost_values().await.unwrap().len(), 1, "the app keeps Ana's title frozen");
    db.close().await.unwrap();
}

/// The notes the app shows, by id, with their titles.
fn note_titles(database: &coven_database::StoreDatabase) -> Vec<(String, String)> {
    database.inspect_writer(|db, _| {
        db.query("SELECT id,title FROM notes ORDER BY id", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
    })
}

/// Ana's queued rename of note `n`, folded over Ben's concurrent one, leaves
/// a lost value, and she dismisses it in a second unsent write that changes
/// no row of its own. Ben's next slot edits the note's body: it reaches the
/// note, so both her writes fold again, the dismissal with them, and the
/// lost value stays gone (§6.2).
#[tokio::test]
async fn a_slot_reaching_a_dismissed_row_keeps_the_queued_dismissal() {
    let store = TestStore::new();
    let migrations = vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT, body TEXT)",
    )];
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','Note','')").await.unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE notes SET title='Ana' WHERE id='n'").await.unwrap();
    let ben = [("title", Value::Text("Ben".into()))];
    coven_database::test_support::remote_update_concurrent_with_queue(&db, "notes", "n", &ben)
        .await;
    let lost = db.lost_values().await.unwrap();
    assert_eq!(lost.len(), 1, "{lost:?}");
    db.dismiss_lost_values(&lost).await.unwrap();
    assert!(db.lost_values().await.unwrap().is_empty());
    let shown = note_titles(&db);
    let body = [("body", Value::Text("Ben's body".into()))];
    coven_database::test_support::remote_update_beside_queue(&db, "notes", "n", &body).await;
    assert!(db.lost_values().await.unwrap().is_empty(), "{:?}", db.lost_values().await);
    assert_eq!(note_titles(&db), shown);
    db.close().await.unwrap();
}

/// Ana's device writes note `x` under her member key, and an admin slot
/// replaces that key before the write gets a slot: the write still shows,
/// folded over the slots, until its own slot comes back and is refused as
/// signed with the old key (§14.1). Her later rename of another note still
/// waits, so the queue stays; the refused slot reaches note `x` and takes
/// her write off it.
#[tokio::test]
async fn a_refused_queued_write_comes_off_its_rows() {
    let store = TestStore::new();
    let migrations = vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    )];
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    TestStore::register(&db, store.device(), 1);
    sql(&db, "INSERT INTO notes VALUES('counted','Counted')").await.unwrap();
    count_own(&db).await;
    sql(&db, "INSERT INTO notes VALUES('x','Ana')").await.unwrap();
    let ana = coven_database::test_support::member(1);
    let mut state = db.store_state().await.unwrap();
    state.members.get_mut(&ana).unwrap().keys = coven_database::test_support::keys(8);
    db.admin_fixture(
        coven_format::admin::StoreChange::ReplaceMemberKeys {
            member: ana,
            expected: coven_crypto::MemberPublicKeys {
                signing: coven_database::test_utils::signer(),
                sealing: coven_database::test_support::keys(1).sealing,
            },
            keys: coven_database::test_support::keys(8),
        },
        state,
        None,
    )
    .await
    .unwrap();
    let queued = records(&db).pop().unwrap();
    sql(&db, "UPDATE notes SET title='Later' WHERE id='counted'").await.unwrap();
    assert_eq!(
        note_titles(&db),
        [("counted".to_owned(), "Later".to_owned()), ("x".to_owned(), "Ana".to_owned())]
    );
    db.receive(queued.into()).await.unwrap();
    let refused: bool = db.inspect_writer(|db, _| {
        db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_write_refusals)", [], |r| r.get(0))
            .unwrap()
    });
    assert!(refused, "the write's slot is refused");
    assert_eq!(note_titles(&db), [("counted".to_owned(), "Later".to_owned())]);
    db.close().await.unwrap();
}

/// The counted losses of releases and their tracks a snapshot reads, after
/// Ana moves release `r`, which `insert` puts under one album, to another with
/// `moving` on this device, unsent, and Ben's slot deletes album `a` without
/// having seen the move.
/// Her move changes what `r` references and leaves it shown or taken out as
/// the delete leaves album `a`, so it keeps aside `r` alone, never its track
/// `t`. Returns those losses' tables, with the tracks the app shows.
async fn moved_release_beside_a_deleted_album(
    insert: &'static str,
    moving: &'static str,
) -> (Vec<String>, Vec<String>) {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY,
           album TEXT REFERENCES albums(id) ON DELETE CASCADE);
         CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
           release TEXT REFERENCES releases(id) ON DELETE CASCADE)";
    let tables = || synced(&["albums", "releases", "tracks"]);
    let store = TestStore::new();
    let migrations = vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(tables(), migrations).open().await.unwrap();
    sql(&db, "INSERT INTO albums VALUES('a'),('b')").await.unwrap();
    sql(&db, insert).await.unwrap();
    sql(&db, "INSERT INTO tracks VALUES('t','r')").await.unwrap();
    count_own(&db).await;
    sql(&db, moving).await.unwrap();
    assert_eq!((published(&db, "releases"), published(&db, "tracks")), (1, 0));
    let ben = coven_foundation::id_source::DeviceId(10_000 + db.applied_slot().await.unwrap());
    TestStore::register(&db, ben, 2);
    coven_database::test_support::remote_write_beside_queue(&db, album_delete("a")).await;
    let mut counted: Vec<String> =
        counted_losses(&db).into_iter().map(|loss| loss.row.table).collect();
    counted.sort();
    let shown = db.inspect_writer(|db, _| {
        db.query("SELECT id FROM tracks ORDER BY id", [], |r| r.get(0)).unwrap()
    });
    db.close().await.unwrap();
    (counted, shown)
}

/// Another device's delete of `albums` row `id` at generation 1.
fn album_delete(id: &str) -> coven_format::write::RowChange {
    use coven_merge::{Change, Operation};
    coven_format::write::RowChange {
        row: coven_database::test_support::store_row("albums", id),
        change: Change { generation: 1, operation: Operation::Delete },
        old: [("id".to_owned(), Value::Text(id.into()))].into(),
        sources: Default::default(),
        creator: None,
        execution: Default::default(),
    }
}

#[tokio::test]
async fn a_snapshot_takes_out_the_rows_below_a_row_moved_off_a_deleted_parent() {
    let (counted, shown) = moved_release_beside_a_deleted_album(
        "INSERT INTO releases VALUES('r','a')",
        "UPDATE releases SET album='b' WHERE id='r'",
    )
    .await;
    assert_eq!(shown, ["t"], "the app shows the queue's state: the release is under `b`");
    assert_eq!(counted, ["releases", "tracks"]);
}

#[tokio::test]
async fn a_snapshot_shows_the_rows_below_a_row_moved_under_a_deleted_parent() {
    let (counted, shown) = moved_release_beside_a_deleted_album(
        "INSERT INTO releases VALUES('r','b')",
        "UPDATE releases SET album='a' WHERE id='r'",
    )
    .await;
    assert!(shown.is_empty(), "the app shows the queue's state: the release is under `a`");
    assert!(counted.is_empty(), "{counted:?}");
}

/// Ana moves release `r` from album `a` to album `b` on this device, unsent,
/// and Ben's slot deletes `a` without having seen the move. Her move keeps
/// aside `r` alone. The app shows its track `t` under `b`, while the slots
/// alone take `t` out under `a`. Version 2 drops `tracks`, which freezes that
/// counted removal of a row her writes never changed (§18.7). Both tables
/// below `albums` hold unique values, so who claims them is looked up in the
/// app's `releases`, which the migration leaves, and not in its `tracks`,
/// which it drops.
#[tokio::test]
async fn a_dropped_table_freezes_the_counted_removal_of_a_row_below_a_kept_row() {
    const SCHEMA: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY,
           album TEXT REFERENCES albums(id) ON DELETE CASCADE, code TEXT UNIQUE);
         CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
           release TEXT REFERENCES releases(id) ON DELETE CASCADE, number INTEGER UNIQUE)";
    let tables = || synced(&["albums", "releases", "tracks"]);
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(
        &db,
        "INSERT INTO albums VALUES('a'),('b'); INSERT INTO releases VALUES('r','a','code');
         INSERT INTO tracks VALUES('t','r',1)",
    )
    .await
    .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE releases SET album='b' WHERE id='r'").await.unwrap();
    let ben = coven_foundation::id_source::DeviceId(10_000 + db.applied_slot().await.unwrap());
    TestStore::register(&db, ben, 2);
    coven_database::test_support::remote_write_beside_queue(&db, album_delete("a")).await;
    assert_eq!((published(&db, "releases"), published(&db, "tracks")), (1, 0));
    assert!(app_losses(&db).iter().all(|loss| loss.row.table != "tracks"));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(2, "drop", "DROP TABLE tracks", OldWrites::Drop, tables()));
    let db = store.builder(synced(&["albums", "releases"]), migrations).open().await.unwrap();
    let frozen: Vec<_> =
        counted_losses(&db).into_iter().filter(|loss| loss.row.table == "tracks").collect();
    let [track] = &frozen[..] else { panic!("one frozen loss of the track, not {frozen:?}") };
    assert!(track.frozen, "{track:?}");
    assert!(matches!(&track.cause, coven_format::loss::LossCause::Rules(rules)
        if matches!(rules.iter().collect::<Vec<_>>()[..], [coven_merge::Rule::ForeignKey(_)])));
    db.close().await.unwrap();
}

/// Rebuilds `artists` by filling a table of a new name, then drops `tracks`.
const REBUILT_UNDER_A_NEW_NAME: &str =
    "CREATE TABLE artists_new(id TEXT NOT NULL PRIMARY KEY, born INTEGER);
     INSERT INTO artists_new SELECT id,NULL FROM artists;
     DROP TABLE artists;
     ALTER TABLE artists_new RENAME TO artists;
     DROP TABLE tracks";

/// Renames `artists` aside, which SQLite follows in `albums`' reference, and
/// rebuilds `albums` over a new `artists` before dropping the old one: the
/// table it drops has its name only since a statement of this step.
const RENAMED_ASIDE: &str = "ALTER TABLE artists RENAME TO artists_old;
     CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY, born INTEGER);
     INSERT INTO artists SELECT id,NULL FROM artists_old;
     CREATE TABLE albums_new(id TEXT NOT NULL PRIMARY KEY,
       artist TEXT REFERENCES artists(id), title TEXT, year INTEGER, UNIQUE(artist,title));
     INSERT INTO albums_new SELECT * FROM albums;
     DROP TABLE artists_old;
     DROP TABLE albums;
     ALTER TABLE albums_new RENAME TO albums;
     DROP TABLE tracks";

/// Ana's album `x`, with its track `t`, is taken out by the slots alone:
/// Ben renames it to the title album `y` claimed first, while her unsent edit
/// of its year keeps it aside. Version 2 rebuilds `artists`, which `albums`
/// names, so SQLite deletes its rows and runs `albums`' ON DELETE action over
/// `x` and `y` before it drops the table, and then drops `tracks`. The frozen
/// loss of `t` is worked out from the albums as they stood before the run.
async fn a_dropped_table_below_a_rebuilt_parent_freezes_the_counted_removal(
    schema: &'static str,
    migration: &'static str,
) {
    let tables = || synced(&["artists", "albums", "tracks"]);
    let store = TestStore::new();
    let initial = || vec![Migration::addition(1, "schema", schema)];
    let db = store.builder(tables(), initial()).open().await.unwrap();
    sql(
        &db,
        "INSERT INTO artists VALUES('ana'); INSERT INTO albums VALUES('y','ana','T',0);
         INSERT INTO albums VALUES('x','ana','U',0); INSERT INTO tracks VALUES('t','x')",
    )
    .await
    .unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE albums SET year=1 WHERE id='x'").await.unwrap();
    coven_database::test_support::remote_update_beside_queue(
        &db,
        "albums",
        "x",
        &[("title", Value::Text("T".into()))],
    )
    .await;
    assert_eq!((published(&db, "albums"), published(&db, "tracks")), (1, 0));
    db.close().await.unwrap();
    let mut migrations = initial();
    migrations.push(Migration::breaking(2, "drop", migration, OldWrites::Drop, tables()));
    let db = store.builder(synced(&["artists", "albums"]), migrations).open().await.unwrap();
    let frozen: Vec<_> =
        counted_losses(&db).into_iter().filter(|loss| loss.row.table == "tracks").collect();
    let [track] = &frozen[..] else { panic!("one frozen loss of the track, not {frozen:?}") };
    assert!(track.frozen, "{track:?}");
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_dropped_table_below_a_cascading_parent_freezes_the_counted_removal() {
    const SCHEMA: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,
           artist TEXT REFERENCES artists(id) ON DELETE CASCADE, title TEXT, year INTEGER,
           UNIQUE(artist,title));
         CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
           album TEXT REFERENCES albums(id) ON DELETE CASCADE)";
    for migration in [REBUILT_UNDER_A_NEW_NAME, RENAMED_ASIDE] {
        a_dropped_table_below_a_rebuilt_parent_freezes_the_counted_removal(SCHEMA, migration).await;
    }
}

#[tokio::test]
async fn a_dropped_table_below_a_nulling_parent_freezes_the_counted_removal() {
    const SCHEMA: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,
           artist TEXT REFERENCES artists(id) ON DELETE SET NULL, title TEXT, year INTEGER,
           UNIQUE(artist,title));
         CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
           album TEXT REFERENCES albums(id) ON DELETE CASCADE)";
    for migration in [REBUILT_UNDER_A_NEW_NAME, RENAMED_ASIDE] {
        a_dropped_table_below_a_rebuilt_parent_freezes_the_counted_removal(SCHEMA, migration).await;
    }
}

/// Another device's insert of `artists` row `id` at generation 1.
fn artist_insert(id: &str) -> coven_format::write::RowChange {
    use coven_merge::{Change, ColumnValue, Operation};
    let value = ColumnValue { value: Value::Text(id.into()), parents: Default::default() };
    coven_format::write::RowChange {
        row: coven_database::test_support::store_row("artists", id),
        change: Change {
            generation: 0,
            operation: Operation::Insert([("id".to_owned(), value)].into()),
        },
        old: Default::default(),
        sources: Default::default(),
        creator: None,
        execution: Default::default(),
    }
}

/// Ana's unsent writes create the artist `artist-1` with an album, then delete
/// the artist, the delete carrying to the album through ON DELETE CASCADE.
/// Ben's slot created `artist-1` first, which makes him its owner: her insert
/// and delete of the artist are refused, and the album's delete with them,
/// though his slot never touched the album. Both her writes change the
/// artist, so the slot reaches them and their album (§6.2).
#[tokio::test]
async fn a_slot_reaches_every_row_of_the_queued_writes_it_reaches() {
    const SCHEMA: &str = "CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY,
           artist TEXT REFERENCES artists(id) ON DELETE CASCADE)";
    let store = TestStore::new();
    let tables = vec![
        SyncedTable::new("artists", RowIdentity::SharedKey).owner_only(),
        SyncedTable::new("albums", RowIdentity::SharedKey),
    ];
    let migrations = vec![Migration::addition(1, "schema", SCHEMA)];
    let db = store.builder(tables, migrations).open().await.unwrap();
    TestStore::register(&db, store.device(), 1);
    sql(&db, "INSERT INTO artists VALUES('ana')").await.unwrap();
    count_own(&db).await;
    sql(
        &db,
        "INSERT INTO artists VALUES('artist-1'); INSERT INTO albums VALUES('album-1','artist-1')",
    )
    .await
    .unwrap();
    sql(&db, "DELETE FROM artists WHERE id='artist-1'").await.unwrap();
    let albums = |db: &coven_database::StoreDatabase| -> Vec<String> {
        db.inspect_writer(|db, _| {
            db.query("SELECT id FROM albums ORDER BY id", [], |r| r.get(0)).unwrap()
        })
    };
    assert!(albums(&db).is_empty());
    let ben = coven_foundation::id_source::DeviceId(10_000 + db.applied_slot().await.unwrap());
    TestStore::register(&db, ben, 2);
    coven_database::test_support::remote_write_beside_queue(&db, artist_insert("artist-1")).await;
    assert_eq!(albums(&db), ["album-1"], "Ana's delete of Ben's artist is refused");
    db.close().await.unwrap();
}

/// The kept record of `table` row `id`, as stored.
fn kept_record(database: &coven_database::StoreDatabase, table: &str, id: &str) -> Option<Vec<u8>> {
    let key = coven_database::test_support::text_key(id);
    database.inspect_writer(|db, _| {
        db.query(
            "SELECT record FROM _coven_published_rows WHERE table_name=?1 AND key=?2",
            sqlive::rusqlite::params![table, key],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .unwrap()
        .pop()
    })
}

/// A write that reaches a row an earlier unsent write kept aside, and a row
/// no write reached, keeps the new row's empty state and leaves the first
/// row's kept record as it was: the first capture wins. A slot putting every
/// kept row back then finds both.
#[tokio::test]
async fn a_write_beside_a_kept_row_keeps_the_first_capture_and_the_new_rows_empty_state() {
    let store = TestStore::new();
    let migrations = vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    )];
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('a','counted')").await.unwrap();
    count_own(&db).await;
    sql(&db, "UPDATE notes SET title='first' WHERE id='a'").await.unwrap();
    let first = kept_record(&db, "notes", "a").expect("the edit kept the counted row");
    sql(&db, "UPDATE notes SET title='second' WHERE id='a'; INSERT INTO notes VALUES('b','new')")
        .await
        .unwrap();
    assert_eq!(kept_record(&db, "notes", "a"), Some(first));
    let new_row = db
        .inspect_writer(|db, _| {
            coven_database_domains::history::published::kept_state(
                db,
                &coven_database::test_support::store_row("notes", "b"),
            )
            .unwrap()
        })
        .expect("the new row is kept");
    assert_eq!(new_row.generation(), 0);
    assert!(new_row.cells().is_empty());
    assert_eq!(published(&db, "notes"), 2);
    let put_back = db.inspect_writer_schema(|db, call, schema| {
        db.transaction(|db| coven_database_domains::history::published::restore(db, call, schema))
            .unwrap()
    });
    assert_eq!(
        put_back,
        [
            coven_database::test_support::store_row("notes", "a"),
            coven_database::test_support::store_row("notes", "b")
        ]
        .into()
    );
    assert_eq!(published(&db, "notes"), 0);
    db.close().await.unwrap();
}

/// Keeping aside the rows of a 50-row write takes a handful of statements,
/// not a few for each row.
#[tokio::test]
async fn a_write_keeps_its_rows_aside_a_chunk_at_a_time() {
    let store = TestStore::new();
    let migrations = vec![Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    )];
    let db = store.builder(synced(&["notes"]), migrations).open().await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('counted','Ben')").await.unwrap();
    count_own(&db).await;
    sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<49)
           INSERT INTO notes SELECT 'unsent '||i,'Ana' FROM n",
    )
    .await
    .unwrap();
    // The profile holds the statements of the write above alone.
    let kept = db
        .inspect_writer(|writer, _| writer.profiled_statements())
        .into_iter()
        .filter(|statement| statement.sql.contains("_coven_published"))
        .count();
    assert_eq!(published(&db, "notes"), 50);
    assert!(kept > 0, "the profile saw no statement keeping rows aside");
    assert!(kept <= 10, "{kept} statements kept 50 rows aside");
    db.close().await.unwrap();
}
