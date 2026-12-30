//! What a migration that drops a table or a column does to the counted and the
//! app's lost values of rows kept aside for unsent writes.

use super::*;

/// The `title` a whole-row loss holds.
fn lost_title(loss: &coven_format::loss::Loss) -> &Value {
    match &loss.values {
        coven_format::loss::LossValues::Row(cells) => &cells["title"].value.value,
        values => panic!("a whole-row loss, not {values:?}"),
    }
}

/// The losses the app shows.
pub(super) fn app_losses(
    database: &coven_database::StoreDatabase,
) -> Vec<coven_format::loss::Loss> {
    database.inspect_writer(|db, _| {
        let mut losses = Vec::new();
        coven_database_domains::merge::loss_record::visit_table(
            db,
            &Audience::Store,
            coven_database_domains::merge::loss_record::LossTable::Stored,
            |loss| {
                losses.push(loss);
                Ok::<_, DbError>(())
            },
        )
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
    let (_loader, device) = loaded(&db, synced(&["albums", "notes"]), initial()).await;
    let [counted] = &app_losses(&device)[..] else { panic!("one counted removal loss") };
    device.close().await.unwrap();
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
    let (_loader, device) = loaded(&db, synced(&["albums", "notes"]), initial()).await;
    let [counted] = &app_losses(&device)[..] else { panic!("one counted removal loss") };
    device.close().await.unwrap();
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
    assert!(counted_state(&db, "first").is_some());
    assert!(counted_losses(&db).is_empty(), "{:?}", counted_losses(&db));
    assert_eq!(db.lost_values().await.unwrap().len(), 1, "the app keeps Ana's title frozen");
    db.close().await.unwrap();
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
