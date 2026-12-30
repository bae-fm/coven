//! Which tables start and stop syncing at an open: what the open refuses, and
//! the rows that a table which starts to sync records.

use super::*;
use coven_database_base::SchemaError;

const RENAME_TITLE: &str = "ALTER TABLE notes RENAME COLUMN title TO name";

/// The migration to version 2 names `cache` among the tables it starts from, and
/// the app declares `notes` alone after it: it stops `cache`, which the database
/// keeps.
fn stops_cache() -> Vec<Migration> {
    vec![Migration::addition(1, "tables", CACHE), breaking(2, RENAME_TITLE, notes_and_cache())]
}

/// The open refused because `expected` would stop syncing with no breaking
/// migration.
fn refuses_to_stop(error: Option<OpenError>, expected: &str) {
    let error = database_error(error.expect("refused"));
    assert!(
        matches!(&error, DbError::Schema(SchemaError::SyncStopsWithoutMigration { table }) if table == expected),
        "{error:?}"
    );
}

/// How an update that no longer declares `cache` leaves it unsaid.
#[derive(Clone, Copy)]
enum Unsaid {
    NoMigration,
    Addition,
    /// A breaking migration whose tables leave `cache` out.
    Breaking,
}

fn an_app_cannot_stop_syncing_a_table_without_a_breaking_migration(unsaid: Unsaid) {
    let store = ran_tables();
    let mut migrations = tables_v1();
    match unsaid {
        Unsaid::NoMigration => {}
        Unsaid::Addition => migrations.push(Migration::addition(
            2,
            "local",
            "CREATE TABLE local(id TEXT PRIMARY KEY NOT NULL)",
        )),
        Unsaid::Breaking => migrations.push(breaking(2, RENAME_TITLE, notes())),
    }
    refuses_to_stop(store.migrate(notes(), migrations).open().err(), "cache");
    // Nothing committed: the old app opens the database.
    let db = store.migrate(notes_and_cache(), tables_v1()).open().unwrap();
    assert!(db.outcomes.is_empty());
    assert_eq!(db.schema_version(), 1);
    assert_eq!(recorded_rows(&db, "cache"), [(text_key("c"), 1)]);
    db.close();
}

coven_foundation::test_cases! {
    test;
    an_app_cannot_stop_syncing_a_table_without_a_breaking_migration;
    with_no_migration_it_cannot(Unsaid::NoMigration);
    at_an_addition_it_cannot(Unsaid::Addition);
    at_a_migration_that_says_nothing_of_it_it_cannot(Unsaid::Breaking);
}

/// The stop passes on a device that ran each release, and on one that skipped
/// the release with the migration and runs it with a later one.
fn a_breaking_migration_stops_a_table(skipped: bool) {
    let store = ran_tables();
    let mut migrations = stops_cache();
    if skipped {
        migrations.push(Migration::addition(
            3,
            "local",
            "CREATE TABLE local(id TEXT PRIMARY KEY NOT NULL)",
        ));
    }
    let db = store.migrate(notes(), migrations).open().unwrap();
    assert_eq!(kinds(&db)[0], Breaking);
    assert!(recorded_rows(&db, "cache").is_empty());
    assert_eq!(db.count("cache"), 1);
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_breaking_migration_stops_a_table;
    on_a_device_that_ran_each_release(false);
    on_a_device_that_skipped_the_release(true);
}

/// A table that the migration drops, and one that it renames where the app
/// declares the new name, stop nothing.
fn a_table_that_goes_or_moves_stops_nothing(sql: &'static str, declared: &'static [&str]) {
    let store = ran_tables();
    let migrations =
        vec![Migration::addition(1, "tables", CACHE), breaking(2, sql, notes_and_cache())];
    let declared = declared.iter().map(|name| table(name)).collect();
    store.migrate(declared, migrations).open().unwrap().close();
}

coven_foundation::test_cases! {
    test;
    a_table_that_goes_or_moves_stops_nothing;
    a_dropped_table("DROP TABLE cache", &["notes"]);
    a_renamed_table_declared_by_its_new_name("ALTER TABLE cache RENAME TO drafts", &["notes", "drafts"]);
}

/// A table renamed and left out stops syncing under its new name.
#[test]
fn a_renamed_table_that_the_app_leaves_out_needs_a_stop() {
    let store = ran_tables();
    let migrations = vec![
        Migration::addition(1, "tables", CACHE),
        breaking(2, "ALTER TABLE cache RENAME TO drafts", notes()),
    ];
    refuses_to_stop(store.migrate(notes(), migrations).open().err(), "drafts");
}

/// The next release declares `cache` again with no migration. Its migrations
/// name no stop any more, and the device still refuses it, with no row in
/// `cache`: it has passed changes of the table by.
#[test]
fn an_empty_table_that_a_migration_stopped_cannot_start_again_without_one() {
    let store = existing(notes_and_cache(), tables_v1(), "INSERT INTO notes VALUES('n','Title')");
    store.migrate(notes(), stops_cache()).open().unwrap().close();
    refuses_to_start(store.migrate(notes_and_cache(), stops_cache()).open().err(), "cache");
    store.migrate(notes(), stops_cache()).open().unwrap().close();
}

/// An empty table that no migration stopped is one that the app declared from its
/// creation: it has no row with no merge record, and the device has passed no
/// change of it by.
fn an_empty_table_starts_to_sync_with_no_breaking_migration(addition: bool) {
    let store = existing(notes(), tables_v1(), "INSERT INTO notes VALUES('n','Title')");
    let mut migrations = tables_v1();
    if addition {
        migrations.push(Migration::addition(
            2,
            "local",
            "CREATE TABLE local(id TEXT PRIMARY KEY NOT NULL)",
        ));
    }
    let db = store.migrate(notes_and_cache(), migrations).open().unwrap();
    db.sql("INSERT INTO cache VALUES('c','value')").unwrap();
    assert_eq!(recorded_rows(&db, "cache"), [(text_key("c"), 1)]);
    db.close();
}

coven_foundation::test_cases! {
    test;
    an_empty_table_starts_to_sync_with_no_breaking_migration;
    an_empty_table_starts_with_no_migration(false);
    an_empty_table_starts_at_an_addition(true);
}

#[test]
fn a_table_a_migration_stopped_is_left_out_of_a_later_starts_from() {
    fn migrations() -> Vec<Migration> {
        vec![
            Migration::addition(1, "tables", CACHE),
            breaking(2, "CREATE INDEX cache_value ON cache(value)", notes_and_cache()),
            breaking(3, RENAME_TITLE, notes()),
        ]
    }
    let store = existing(
        notes_and_cache(),
        tables_v1(),
        "INSERT INTO notes VALUES('n','Title'); INSERT INTO cache VALUES('synced','value')",
    );
    let db = store.migrate(notes(), migrations()[..2].to_vec()).open().unwrap();
    db.sql("INSERT INTO cache VALUES('local','value')").unwrap();
    db.close();
    let db = store.migrate(notes(), migrations()).open().unwrap();
    assert_eq!(kinds(&db), [Breaking]);
    assert_eq!(db.count("cache"), 2);
    db.close();
    let new = MigrationStore::new();
    let db = new.migrate(notes(), migrations()).loading().open().unwrap();
    assert_eq!(kinds(&db)[1], Breaking);
    db.close();
}

/// The open refused because `expected` would start to sync with no breaking
/// migration.
fn refuses_to_start(error: Option<OpenError>, expected: &str) {
    let error = database_error(error.expect("refused"));
    assert!(
        matches!(&error, DbError::Schema(SchemaError::SyncStartsWithoutMigration { table }) if table == expected),
        "{error:?}"
    );
}

#[test]
fn a_table_declared_again_with_another_permission_is_refused() {
    let migrations = || vec![Migration::addition(1, "notes", NOTES), breaking(2, "", notes())];
    let store = ran_notes();
    store.migrate(Vec::new(), migrations()).open().unwrap().close();
    refuses_to_start(store.migrate(owned_notes(), migrations()).open().err(), "notes");
}

fn tables_v1() -> Vec<Migration> {
    vec![Migration::addition(1, "tables", CACHE)]
}

/// The migrations so far: with `stopped`, one has stopped syncing `cache`.
fn cache_history(stopped: bool) -> Vec<Migration> {
    let mut migrations = tables_v1();
    if stopped {
        migrations.push(breaking(2, "", notes_and_cache()));
    }
    migrations
}

/// A store whose `cache` holds a row and was not declared at the last open:
/// device-local all along, or synced until a breaking migration stopped it.
fn unsynced_cache(stopped: bool) -> MigrationStore {
    static LOCAL: MadeStore = MadeStore::new();
    static STOPPED: MadeStore = MadeStore::new();
    if stopped {
        STOPPED.copy(|store| {
            store
                .migrate(notes_and_cache(), tables_v1())
                .open()
                .unwrap()
                .sql("INSERT INTO cache VALUES('c','value')")
                .unwrap();
            store.migrate(notes(), cache_history(true)).open().unwrap()
        })
    } else {
        LOCAL.copy(|store| {
            let db = store.migrate(notes(), tables_v1()).open().unwrap();
            db.sql("INSERT INTO cache VALUES('c','value')").unwrap();
            db
        })
    }
}

/// What the update that declares `cache` has to run.
#[derive(Clone, Copy)]
enum Update2 {
    Nothing,
    Addition,
    /// A breaking migration whose list names `cache`, so it doesn't start
    /// syncing it.
    Breaking,
}

fn refused_to_start(stopped: bool, update: Update2) {
    let store = unsynced_cache(stopped);
    let mut migrations = cache_history(stopped);
    let next = migrations.len() as u32 + 1;
    match update {
        Update2::Nothing => {}
        Update2::Addition => migrations.push(Migration::addition(
            next,
            "local",
            "CREATE TABLE local(id TEXT PRIMARY KEY NOT NULL)",
        )),
        Update2::Breaking => migrations.push(breaking(next, RENAME_TITLE, notes_and_cache())),
    }
    refuses_to_start(store.migrate(notes_and_cache(), migrations).open().err(), "cache");
    // Nothing committed: the store opens as it was, with its row.
    let db = store.migrate(notes(), cache_history(stopped)).open().unwrap();
    assert!(db.outcomes.is_empty());
    assert_eq!(db.schema_version(), next - 1);
    assert_eq!(db.count("cache"), 1);
    assert_eq!(db.count("_coven_rows WHERE table_name='cache'"), 0);
    db.close();
}

coven_foundation::test_cases! {
    test;
    refused_to_start;
    a_local_table_cannot_start_to_sync_with_no_migration(false, Update2::Nothing);
    a_local_table_cannot_start_to_sync_at_an_addition(false, Update2::Addition);
    a_local_table_cannot_start_to_sync_at_a_migration_that_lists_it(false, Update2::Breaking);
    a_table_that_stopped_cannot_start_to_sync_with_no_migration(true, Update2::Nothing);
    a_table_that_stopped_cannot_start_to_sync_at_an_addition(true, Update2::Addition);
    a_table_that_stopped_cannot_start_to_sync_at_a_migration_that_lists_it(true, Update2::Breaking);
}

#[test]
fn a_read_only_open_refuses_a_table_that_would_start_to_sync() {
    let store = unsynced_cache(false);
    refuses_to_start(store.migrate(notes_and_cache(), tables_v1()).open_read_only().err(), "cache");
}

#[test]
fn a_new_table_of_an_addition_starts_to_sync() {
    let mut migrations = vec![Migration::addition(1, "notes", NOTES)];
    migrations.push(Migration::addition(
        2,
        "tags",
        "CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY)",
    ));
    let db = ran_notes().migrate(vec![table("notes"), table("tags")], migrations).open().unwrap();
    assert_eq!(kinds(&db), [Addition]);
    db.close();
}

#[test]
fn an_app_syncs_an_owner_only_table_again_through_two_breaking_migrations() {
    let migrations = || vec![Migration::addition(1, "notes", NOTES)];
    let store = MigrationStore::new();
    let db = store.migrate(owned_notes(), migrations()).open().unwrap();
    db.sql("INSERT INTO notes VALUES('n','Title','body')").unwrap();
    db.close();
    let mut again = migrations();
    again.push(breaking(2, "", owned_notes()));
    again.push(breaking(3, "", Vec::new()));
    let db = store.migrate(owned_notes(), again).open().unwrap();
    assert_eq!(kinds(&db), [Breaking, Breaking]);
    db.close();
}

/// A table that one open stops syncing loses its records there, so a later open
/// that starts it records each row it has.
#[test]
fn a_table_that_stops_in_one_open_and_starts_in_a_later_one_records_its_rows() {
    let migrations = || {
        vec![
            Migration::addition(1, "tables", CACHE),
            breaking(2, "", notes_and_cache()),
            breaking(3, "", notes()),
        ]
    };
    let store = ran_tables();
    let db = store.migrate(notes(), migrations()[..2].to_vec()).open().unwrap();
    assert!(recorded_rows(&db, "cache").is_empty());
    db.sql("DELETE FROM cache; INSERT INTO cache VALUES('later','value')").unwrap();
    db.close();
    let db = store.migrate(notes_and_cache(), migrations()).open().unwrap();
    assert_eq!(recorded_rows(&db, "cache"), [(text_key("later"), 1)]);
    db.close();
}

/// A store whose app synced `cache` until a breaking migration stopped it, and
/// has since deleted the row it had and inserted another.
fn stopped_cache_written_since() -> MigrationStore {
    let store = unsynced_cache(true);
    let db = store.migrate(notes(), cache_history(true)).open().unwrap();
    db.sql("DELETE FROM cache; INSERT INTO cache VALUES('d','value')").unwrap();
    db.close();
    store
}

const CREATE_CACHE: &str = "CREATE TABLE cache(id TEXT NOT NULL PRIMARY KEY, value TEXT)";

/// An addition may rename a table that doesn't sync, and create another under
/// its old name. The rows are found under the name before the run.
fn an_addition_renames_a_table_that_then_starts_to_sync(stopped: bool) {
    let (store, row) =
        if stopped { (stopped_cache_written_since(), "d") } else { (unsynced_cache(false), "c") };
    let mut update = cache_history(stopped);
    let next = update.len() as u32 + 1;
    update.push(Migration::addition(
        next,
        "rename",
        "ALTER TABLE cache RENAME TO drafts; CREATE TABLE cache(id TEXT NOT NULL PRIMARY KEY, value TEXT)",
    ));
    update.push(breaking(next + 1, "", notes()));
    let db = store.migrate(vec![table("notes"), table("drafts")], update).open().unwrap();
    assert_eq!(kinds(&db), [MigrationChange::NoChange, Breaking]);
    assert_eq!(present_rows(&db, "drafts"), [(text_key(row), "store".to_owned())]);
    db.close();
}

coven_foundation::test_cases! {
    test;
    an_addition_renames_a_table_that_then_starts_to_sync;
    a_local_table_an_addition_renames_starts_to_sync(false);
    a_stopped_table_an_addition_renames_records_its_rows(true);
}

/// An addition may rebuild a table that doesn't sync under its own name, by
/// renaming it away, before the migration that starts it. The check of what the
/// run reads still finds the rows it copies, and no record of a row that the
/// app deleted stays present.
fn a_table_an_addition_rebuilds_then_starts_to_sync(stopped: bool) {
    let (store, row) =
        if stopped { (stopped_cache_written_since(), "d") } else { (unsynced_cache(false), "c") };
    let mut update = cache_history(stopped);
    let next = update.len() as u32 + 1;
    update.push(Migration::addition(
        next,
        "rebuild",
        "ALTER TABLE cache RENAME TO old_cache; CREATE TABLE cache(id TEXT NOT NULL PRIMARY KEY, value TEXT); INSERT INTO cache SELECT * FROM old_cache",
    ));
    update.push(breaking(next + 1, "DROP TABLE old_cache", notes()));
    let db = store.migrate(notes_and_cache(), update).open().unwrap();
    assert_eq!(kinds(&db), [MigrationChange::NoChange, Breaking]);
    assert_eq!(present_rows(&db, "cache"), [(text_key(row), "store".to_owned())]);
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_table_an_addition_rebuilds_then_starts_to_sync;
    a_local_table_an_addition_rebuilds_starts_to_sync(false);
    a_stopped_table_an_addition_rebuilds_keeps_no_record_of_a_deleted_row(true);
}

/// A release drops `cache`, and a later one creates a synced table of that
/// name: a device that skipped the first opens, and no record of the old
/// table's rows stays present.
fn a_table_dropped_and_created_again_starts_to_sync(stopped: bool) {
    let mut update = cache_history(stopped);
    let next = update.len() as u32 + 1;
    update.push(breaking(next, "DROP TABLE cache", notes()));
    update.push(Migration::addition(next + 1, "cache again", CREATE_CACHE));
    let db = unsynced_cache(stopped).migrate(notes_and_cache(), update).open().unwrap();
    assert_eq!(kinds(&db), [Breaking, Addition]);
    assert!(present_rows(&db, "cache").is_empty());
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_table_dropped_and_created_again_starts_to_sync;
    a_local_table_dropped_and_created_again_opens(false);
    a_stopped_table_dropped_and_created_again_opens(true);
}

const FOLDERS: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); CREATE TABLE folders(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE drafts(id TEXT NOT NULL PRIMARY KEY, folder TEXT REFERENCES folders(id) ON DELETE CASCADE)";

/// The update that starts syncing `drafts`, whose rows reference the local
/// `folders`, by `sql`.
fn start_drafts(sql: &'static str) -> Option<OpenError> {
    let v1 = || vec![Migration::addition(1, "tables", FOLDERS)];
    let store = existing(
        notes(),
        v1(),
        "INSERT INTO folders VALUES('f'); INSERT INTO drafts VALUES('d','f')",
    );
    let mut update = v1();
    update.push(breaking(2, sql, notes()));
    match store.migrate(vec![table("notes"), table("drafts")], update).open() {
        Ok(db) => {
            assert_eq!(present_rows(&db, "drafts"), [(text_key("d"), "store".to_owned())]);
            db.close();
            None
        }
        Err(error) => Some(error),
    }
}

#[test]
fn a_table_that_starts_to_sync_may_drop_its_references_to_a_local_table() {
    let error = start_drafts(
        "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY, folder TEXT); INSERT INTO rebuilt SELECT id, folder FROM drafts; DROP TABLE drafts; ALTER TABLE rebuilt RENAME TO drafts",
    );
    assert!(error.is_none(), "{error:?}");
}

#[test]
fn a_table_that_starts_to_sync_cannot_keep_a_reference_to_a_local_table() {
    let error = database_error(start_drafts("").expect("refused"));
    assert!(matches!(error, DbError::ReferenceAudience { .. }), "{error:?}");
}

/// `albums` carry an audience and `tracks` follow their album's.
fn albums_and_tracks() -> Vec<SyncedTable> {
    let table = |name: &str| SyncedTable::new(name, RowIdentity::IndependentUuid);
    vec![table("albums").audience_column("audience"), table("tracks").audience_from("album_id")]
}

const ALBUMS: &str = "CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL); CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, album_id TEXT NOT NULL REFERENCES albums(id) ON DELETE CASCADE)";

/// The key and audience of each row of `table` recorded as present.
fn present_rows(db: &Migrated, table: &'static str) -> Vec<(Vec<u8>, String)> {
    db.store.on_writer(|writer, _| {
        crate::migrations::audience_database::row_audiences(writer, table)
            .unwrap()
            .into_iter()
            .map(|(key, audience)| (key, audience.to_string()))
            .collect()
    })
}

fn uuid(number: u8) -> String {
    format!("00000000-0000-4000-8000-{number:012}")
}

/// A table that starts to sync, whose rows follow their parent's audience: the
/// check of what the run reads holds each row with its parent. The app has
/// since deleted a row of a table that stopped, and moved another's parent.
fn rows_that_follow_a_circles_row_start_to_sync(stopped: bool) {
    let circle = coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(1));
    let shared = coven_merge::Audience::Circle(circle).to_string();
    let migrations = || vec![Migration::addition(1, "albums", ALBUMS)];
    let albums = || vec![albums_and_tracks().remove(0)];
    let store = MigrationStore::new();
    let declared = if stopped { albums_and_tracks() } else { albums() };
    let db = store.migrate(declared, migrations()).open().unwrap();
    db.connect();
    db.join_circle(circle);
    let (kept, moved) = (uuid(1), uuid(2));
    db.sql(&format!(
        "INSERT INTO albums VALUES('{kept}','{shared}'),('{moved}','{shared}');
         INSERT INTO tracks VALUES('{}','{kept}'),('{}','{kept}'),('{}','{moved}')",
        uuid(3),
        uuid(4),
        uuid(5),
    ))
    .unwrap();
    db.close();
    let history = || {
        let mut history = migrations();
        if stopped {
            history.push(breaking(2, "", albums_and_tracks()));
        }
        history
    };
    let db = store.migrate(albums(), history()).open().unwrap();
    db.sql(&format!(
        "DELETE FROM tracks WHERE id='{}';
         INSERT INTO tracks VALUES('{}','{kept}');
         UPDATE albums SET audience='store' WHERE id='{moved}'",
        uuid(4),
        uuid(6),
    ))
    .unwrap();
    db.close();
    let mut update = history();
    let next = update.len() as u32 + 1;
    update.push(breaking(next, "", albums()));
    let db = store.migrate(albums_and_tracks(), update).open().unwrap();
    assert_eq!(kinds(&db), [Breaking]);
    assert_eq!(
        present_rows(&db, "tracks"),
        [
            (text_key(&uuid(3)), shared.clone()),
            (text_key(&uuid(5)), "store".to_owned()),
            (text_key(&uuid(6)), shared),
        ]
    );
    db.close();
}

coven_foundation::test_cases! {
    test;
    rows_that_follow_a_circles_row_start_to_sync;
    a_local_tables_rows_follow_their_circles_row(false);
    a_stopped_tables_rows_follow_their_circles_row(true);
}

/// What the app does to the stopped `cache` in the releases after the stop.
#[derive(Clone, Copy)]
enum AfterStop {
    /// An addition renames it, creating another under the old name, and the
    /// app then declares the new name.
    Renamed,
    /// A migration drops it, and a later one creates a table of that name.
    CreatedAgain,
}

/// The record of a stop names the table and not its spelling: a rename keeps it,
/// and a table created again under a dropped name has none.
fn a_stop_follows_its_table(after: AfterStop) {
    let store = stopped_cache_written_since();
    let db = store.migrate(notes(), cache_history(true)).open().unwrap();
    db.sql("DELETE FROM cache").unwrap();
    db.close();
    let mut update = cache_history(true);
    let name = match after {
        AfterStop::Renamed => {
            let sql = "ALTER TABLE cache RENAME TO drafts; CREATE TABLE cache(id TEXT NOT NULL PRIMARY KEY, value TEXT)";
            update.push(Migration::addition(3, "rename", sql));
            "drafts"
        }
        AfterStop::CreatedAgain => {
            update.push(breaking(3, "DROP TABLE cache", notes()));
            update.push(Migration::addition(4, "cache again", CREATE_CACHE));
            "cache"
        }
    };
    store.migrate(notes(), update.clone()).open().unwrap().close();
    let opened = store.migrate(vec![table("notes"), table(name)], update).open();
    match after {
        AfterStop::Renamed => refuses_to_start(opened.err(), name),
        AfterStop::CreatedAgain => opened.unwrap().close(),
    }
}

coven_foundation::test_cases! {
    test;
    a_stop_follows_its_table;
    through_a_rename(AfterStop::Renamed);
    but_not_to_a_table_created_under_its_name(AfterStop::CreatedAgain);
}
