//! A migration has the same kind on a device that recorded the app's older
//! declarations and on one with no record: a join, a restore or a creator's
//! first open.

use crate::test_support::{
    database_error, notes, text_key, MadeStore, Migrated, MigrationStore, NOTES,
};
use crate::Migration;
use coven_database_base::{
    DbError, FileColumn, MigrationChange, OldWrites, OpenError, RowIdentity, SchemaError,
    SyncedTable,
};
use coven_format::write::WriteDisposition;
use MigrationChange::{Addition, Breaking};

const CACHE: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); CREATE TABLE cache(id TEXT NOT NULL PRIMARY KEY, value TEXT)";

fn table(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}

fn owned_notes() -> Vec<SyncedTable> {
    vec![table("notes").owner_only()]
}

fn attached_notes() -> Vec<SyncedTable> {
    vec![table("notes").file_column(FileColumn::new("attachment"))]
}

fn notes_and_cache() -> Vec<SyncedTable> {
    vec![table("notes"), table("cache")]
}

fn breaking(version: u32, sql: &'static str, starts_from: Vec<SyncedTable>) -> Migration {
    Migration::breaking(version, "change", sql, OldWrites::Drop, starts_from)
}

/// The kinds coven finds for the migrations an open runs.
fn kinds(db: &Migrated) -> Vec<MigrationChange> {
    db.outcomes.iter().map(|outcome| outcome.change.clone()).collect()
}

/// A store that ran `migrations` with `declared`, and has since written `rows`.
fn existing(declared: Vec<SyncedTable>, migrations: Vec<Migration>, rows: &str) -> MigrationStore {
    let store = MigrationStore::new();
    let db = store.migrate(declared, migrations).open().unwrap();
    db.sql(rows).unwrap();
    db.close();
    store
}

/// A device that runs an app's migrations.
#[derive(Clone, Copy)]
enum Device {
    /// It ran version 1, and has since written.
    Upgraded,
    /// A join or a restore.
    Joined,
    /// The creator's first open.
    Created,
}

/// An app after its update, and the store of a device that ran its version 1.
struct Update {
    ran: fn() -> MigrationStore,
    declared: fn() -> Vec<SyncedTable>,
    migrations: fn() -> Vec<Migration>,
}

impl Update {
    /// The store `device` opens.
    fn store(&self, device: Device) -> MigrationStore {
        match device {
            Device::Upgraded => (self.ran)(),
            Device::Joined | Device::Created => MigrationStore::new(),
        }
    }
}

fn open(
    store: &MigrationStore,
    device: Device,
    update: &Update,
) -> Result<Migrated, coven_database_base::OpenError> {
    let open = store.migrate((update.declared)(), (update.migrations)());
    match device {
        Device::Joined => open.loading(),
        Device::Upgraded | Device::Created => open,
    }
    .open()
}

/// `device` finds `found` for the migrations past those it has run.
fn finds(device: Device, update: Update, found: &[MigrationChange]) {
    let store = update.store(device);
    let db = open(&store, device, &update).unwrap();
    match device {
        Device::Upgraded => assert_eq!(kinds(&db), found[1..]),
        Device::Joined => {
            assert_eq!(kinds(&db), found);
            assert!(db.records().is_empty());
        }
        Device::Created => {
            assert_eq!(kinds(&db), found);
            let records = db.records();
            if found.contains(&Breaking) {
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].header.disposition, WriteDisposition::Migration);
            } else {
                assert!(records.is_empty());
            }
        }
    }
    db.close();
    reopens(&store, (update.declared)(), (update.migrations)());
}

/// Opening again checks each migration's declared kind against the one it
/// committed with.
fn reopens(store: &MigrationStore, declared: Vec<SyncedTable>, migrations: Vec<Migration>) {
    let db = store.migrate(declared, migrations).open().unwrap();
    assert!(db.outcomes.is_empty());
    db.close();
}

/// `device` refuses the update for the kind it declares of `version`.
fn refuses(device: Device, update: Update, version: u32) {
    let store = update.store(device);
    let error = database_error(open(&store, device, &update).err().expect("refused"));
    assert!(
        matches!(error, DbError::MigrationKindMismatch { version: found } if found == version),
        "{error:?}"
    );
}

/// One test of each scenario on each kind of device.
macro_rules! on_every_device {
    ($($scenario:ident: $helper:ident($update:expr, $expected:expr);)*) => {$(
        mod $scenario {
            use super::*;

            coven_foundation::test_cases! {
                test;
                $helper;
                upgraded(Device::Upgraded, $update, $expected);
                joined(Device::Joined, $update, $expected);
                created(Device::Created, $update, $expected);
            }
        }
    )*};
}

fn ran_notes() -> MigrationStore {
    existing(
        notes(),
        vec![Migration::addition(1, "notes", NOTES)],
        "INSERT INTO notes VALUES('n','Title','body')",
    )
}

fn permission_change() -> Update {
    Update {
        ran: ran_notes,
        declared: owned_notes,
        migrations: || vec![Migration::addition(1, "notes", NOTES), breaking(2, "", notes())],
    }
}

const PLAIN: &str =
    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, attachment TEXT)";

fn file_reference_change() -> Update {
    Update {
        ran: || {
            existing(
                notes(),
                vec![Migration::addition(1, "notes", PLAIN)],
                "INSERT INTO notes VALUES('n','Title',NULL)",
            )
        },
        declared: attached_notes,
        migrations: || vec![Migration::addition(1, "notes", PLAIN), breaking(2, "", notes())],
    }
}

const ADD_ATTACHMENT: &str = "ALTER TABLE notes ADD COLUMN attachment TEXT";

fn new_file_column() -> Update {
    Update {
        ran: ran_notes,
        declared: attached_notes,
        migrations: || {
            vec![Migration::addition(1, "notes", NOTES), breaking(2, ADD_ATTACHMENT, notes())]
        },
    }
}

fn new_file_column_as_an_addition() -> Update {
    Update {
        ran: ran_notes,
        declared: attached_notes,
        migrations: || {
            vec![
                Migration::addition(1, "notes", NOTES),
                Migration::addition(2, "attachment", ADD_ATTACHMENT),
            ]
        },
    }
}

/// `notes` syncs from version 1, and `cache` is local until version 2 gives it
/// a file reference column and the app declares it.
fn local_table_starting_to_sync() -> Update {
    Update {
        ran: || {
            existing(
                notes(),
                vec![Migration::addition(1, "tables", CACHE)],
                "INSERT INTO cache VALUES('c','value')",
            )
        },
        declared: || {
            vec![table("notes"), table("cache").file_column(FileColumn::new("attachment"))]
        },
        migrations: || {
            vec![
                Migration::addition(1, "tables", CACHE),
                breaking(2, "ALTER TABLE cache ADD COLUMN attachment TEXT", notes()),
            ]
        },
    }
}

/// `cache` is local, and indexed by an addition, until version 3, which has
/// no statement, starts syncing it.
fn local_table_that_starts_syncing() -> Update {
    Update {
        ran: || {
            existing(
                notes(),
                vec![Migration::addition(1, "tables", CACHE)],
                "INSERT INTO cache VALUES('c','value')",
            )
        },
        declared: notes_and_cache,
        migrations: || {
            vec![
                Migration::addition(1, "tables", CACHE),
                Migration::addition(2, "index", "CREATE INDEX cache_value ON cache(value)"),
                breaking(3, "", notes()),
            ]
        },
    }
}

/// An app that stopped declaring `cache` with no migration syncs it again:
/// version 2 stops it and version 3 starts it.
fn table_synced_again() -> Update {
    Update {
        ran: ran_tables,
        declared: notes_and_cache,
        migrations: || {
            vec![
                Migration::addition(1, "tables", CACHE),
                breaking(2, "", notes_and_cache()),
                breaking(3, "", notes()),
            ]
        },
    }
}

fn tagged() -> Vec<SyncedTable> {
    vec![table("notes").owner_only(), table("tags")]
}

fn two_breaking_migrations() -> Update {
    Update {
        ran: ran_notes,
        declared: tagged,
        migrations: || {
            vec![
                Migration::addition(1, "notes", NOTES),
                breaking(2, "ALTER TABLE notes RENAME COLUMN title TO name", notes()),
                Migration::addition(
                    3,
                    "tags",
                    "CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY); ALTER TABLE notes ADD COLUMN color TEXT",
                ),
                breaking(4, "", vec![table("notes"), table("tags")]),
            ]
        },
    }
}

fn change_under_a_rename() -> Update {
    Update {
        ran: ran_notes,
        declared: || vec![table("memos").owner_only()],
        migrations: || {
            vec![
                Migration::addition(1, "notes", NOTES),
                breaking(2, "ALTER TABLE notes RENAME TO memos", notes()),
                breaking(3, "", vec![table("memos")]),
            ]
        },
    }
}

fn ran_tables() -> MigrationStore {
    existing(
        notes_and_cache(),
        vec![Migration::addition(1, "tables", CACHE)],
        "INSERT INTO notes VALUES('n','Title'); INSERT INTO cache VALUES('c','value')",
    )
}

fn table_dropped_after_it_stops_syncing() -> Update {
    Update {
        ran: ran_tables,
        declared: notes,
        migrations: || {
            vec![
                Migration::addition(1, "tables", CACHE),
                breaking(2, "CREATE INDEX cache_value ON cache(value)", notes_and_cache()),
                breaking(3, "DROP TABLE cache", notes_and_cache()),
            ]
        },
    }
}

/// Version 2 declared something of `cache`, or nothing at all, and the app now
/// declares `notes` alone and keeps the table.
fn table_that_stops_syncing_after_a_breaking_migration() -> Update {
    Update {
        ran: ran_tables,
        declared: notes,
        migrations: || {
            vec![Migration::addition(1, "tables", CACHE), breaking(2, "", notes_and_cache())]
        },
    }
}

const TAGS: &str = "CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY); INSERT INTO tags VALUES('t')";
const STAGED_TAGS: &str = "CREATE TABLE staged(id TEXT NOT NULL PRIMARY KEY); INSERT INTO staged VALUES('t'); ALTER TABLE staged RENAME TO tags";

fn filled_new_table() -> Update {
    Update {
        ran: ran_notes,
        declared: || vec![table("notes"), table("tags")],
        migrations: || vec![Migration::addition(1, "notes", NOTES), breaking(2, TAGS, notes())],
    }
}

fn filled_new_table_renamed() -> Update {
    Update {
        ran: ran_notes,
        declared: || vec![table("notes"), table("tags")],
        migrations: || {
            vec![Migration::addition(1, "notes", NOTES), breaking(2, STAGED_TAGS, notes())]
        },
    }
}

on_every_device! {
    a_permission_change_with_no_statement_is_breaking:
        finds(permission_change(), &[Addition, Breaking]);
    a_file_reference_change_with_no_statement_is_breaking:
        finds(file_reference_change(), &[Addition, Breaking]);
    a_new_file_reference_column_is_breaking:
        finds(new_file_column(), &[Addition, Breaking]);
    a_new_file_reference_column_declared_as_an_addition_is_refused:
        refuses(new_file_column_as_an_addition(), 2);
    a_file_reference_column_of_a_table_that_starts_syncing_is_breaking:
        finds(local_table_starting_to_sync(), &[Addition, Breaking]);
    a_table_that_starts_syncing_at_a_breaking_migration_is_breaking:
        finds(local_table_that_starts_syncing(), &[Addition, MigrationChange::NoChange, Breaking]);
    an_app_syncs_a_table_again_through_two_breaking_migrations:
        finds(table_synced_again(), &[Addition, Breaking, Breaking]);
    each_change_belongs_to_the_migration_that_made_it:
        finds(two_breaking_migrations(), &[Addition, Breaking, Addition, Breaking]);
    a_change_under_a_rename_is_compared_across_the_names:
        finds(change_under_a_rename(), &[Addition, Breaking, Breaking]);
    a_table_that_stops_syncing_counts_as_synced_before_it_stops:
        finds(table_dropped_after_it_stops_syncing(), &[Addition, Breaking, Breaking]);
    a_breaking_migration_before_a_table_stops_syncing_stays_breaking:
        finds(table_that_stops_syncing_after_a_breaking_migration(), &[Addition, Breaking]);
    creating_and_filling_a_synced_table_in_a_later_version_is_breaking:
        finds(filled_new_table(), &[Addition, Breaking]);
    filling_a_new_synced_table_under_another_name_is_breaking:
        finds(filled_new_table_renamed(), &[Addition, Breaking]);
}

#[test]
fn a_starts_from_that_leaves_out_a_table_the_app_still_declares_is_refused() {
    fn migrations() -> Vec<Migration> {
        vec![
            Migration::addition(1, "tables", CACHE),
            breaking(2, "ALTER TABLE notes RENAME COLUMN title TO name", notes()),
        ]
    }
    let store = ran_tables();
    let error = database_error(
        store.migrate(notes_and_cache(), migrations()).open().err().expect("refused"),
    );
    assert!(
        matches!(&error, DbError::Schema(coven_database_base::SchemaError::StartsFromOmits { table }) if table == "cache"),
        "{error:?}"
    );
    // A device with no record takes `cache` as a table that starts syncing.
    let new = MigrationStore::new();
    let db = new.migrate(notes_and_cache(), migrations()).loading().open().unwrap();
    assert_eq!(kinds(&db), [Addition, Breaking]);
    db.close();
}

/// A table that starts syncing has rows with no merge record: the migration
/// write records them, and the next breaking run finds each row recorded.
#[test]
fn a_table_that_starts_syncing_records_the_rows_it_had() {
    let migrations = || vec![Migration::addition(1, "tables", CACHE), breaking(2, "", notes())];
    let store = existing(
        notes(),
        vec![Migration::addition(1, "tables", CACHE)],
        "INSERT INTO cache VALUES('c','value')",
    );
    let db = store.migrate(notes_and_cache(), migrations()).open().unwrap();
    assert_eq!(kinds(&db), [Breaking]);
    assert_eq!(db.count("_coven_rows WHERE table_name='cache'"), 1);
    db.close();
    let mut later = migrations();
    later.push(breaking(3, "ALTER TABLE cache RENAME COLUMN value TO body", notes_and_cache()));
    let db = store.migrate(notes_and_cache(), later).open().unwrap();
    assert_eq!(kinds(&db), [Breaking]);
    db.close();
}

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

#[test]
fn a_declaration_changed_with_no_breaking_migration_is_refused_on_the_device_that_recorded_it() {
    let migrations = || {
        vec![
            Migration::addition(1, "notes", NOTES),
            Migration::addition(2, "color", "ALTER TABLE notes ADD COLUMN color TEXT"),
        ]
    };
    let store = ran_notes();
    let error =
        database_error(store.migrate(owned_notes(), migrations()).open().err().expect("refused"));
    assert!(matches!(error, DbError::MigrationKindMismatch { version: 2 }), "{error:?}");
    let new = MigrationStore::new();
    let db = new.migrate(owned_notes(), migrations()).loading().open().unwrap();
    assert_eq!(kinds(&db), [Addition, Addition]);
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

const PAIR: &str = "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY, value TEXT); CREATE TABLE b(id TEXT NOT NULL PRIMARY KEY, value TEXT)";

/// Each recorded row of `table`, present or deleted, by key and generation.
fn recorded_rows(db: &Migrated, table: &'static str) -> Vec<(Vec<u8>, u64)> {
    db.store.on_writer(|writer, _| {
        writer
            .query(
                "SELECT r.key,max(r.generation) FROM _coven_rows r WHERE r.table_name=?1 GROUP BY r.key,r.audience ORDER BY r.key",
                [table],
                |r| {
                    Ok((
                        r.get::<_, Vec<u8>>(0)?,
                        coven_database_base::write_encoding::counter(r.get(1)?)?,
                    ))
                },
            )
            .unwrap()
    })
}

/// Each recorded cell, by its row's key and its column, with the write that set
/// it.
fn setters(db: &Migrated) -> Vec<(Vec<u8>, String, i64)> {
    db.store.on_writer(|writer, _| {
        writer
            .query(
                "SELECT r.key,c.column_name,k.write_id FROM _coven_cells k JOIN _coven_columns c ON c.id=k.column_id JOIN _coven_rows r ON r.id=k.row_id ORDER BY r.key,c.column_name",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
    })
}

#[test]
fn a_synced_table_that_a_run_renames_keeps_its_cells_setters() {
    let store = existing(
        vec![table("a")],
        vec![Migration::addition(1, "pair", PAIR)],
        "INSERT INTO a VALUES('x','one')",
    );
    let db =
        store.migrate(vec![table("a")], vec![Migration::addition(1, "pair", PAIR)]).open().unwrap();
    let before = setters(&db);
    db.close();
    let db = store
        .migrate(
            vec![table("renamed")],
            vec![
                Migration::addition(1, "pair", PAIR),
                breaking(2, "ALTER TABLE a RENAME TO renamed", vec![table("a")]),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(setters(&db), before);
    db.close();
}

/// After `DROP TABLE b; ALTER TABLE a RENAME TO b`, the new `b` is the old `a`:
/// with `a` synced it keeps its records, and with `b` synced and `a` local its
/// rows get records.
fn a_table_renamed_onto_another(synced: &'static str) {
    let store = existing(
        vec![table(synced)],
        vec![Migration::addition(1, "pair", PAIR)],
        "INSERT INTO a VALUES('x','one'); INSERT INTO b VALUES('y','two')",
    );
    let db = store
        .migrate(
            vec![table("b")],
            vec![
                Migration::addition(1, "pair", PAIR),
                breaking(2, "DROP TABLE b; ALTER TABLE a RENAME TO b", vec![table(synced)]),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(recorded_rows(&db, "b"), [(text_key("x"), 1)]);
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_table_renamed_onto_another;
    a_synced_table_renamed_onto_a_local_one_opens("a");
    a_local_table_renamed_onto_a_synced_one_records_its_rows("b");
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

const CREATE_AND_FILL: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL); INSERT INTO notes VALUES('n','Title')";

/// A new install alone runs version 1.
fn filled_first_table() -> Update {
    Update {
        ran: MigrationStore::new,
        declared: notes,
        migrations: || vec![breaking(1, CREATE_AND_FILL, Vec::new())],
    }
}

coven_foundation::test_cases! {
    test;
    finds;
    creating_and_filling_a_synced_table_in_the_first_version_is_breaking_on_a_join(Device::Joined, filled_first_table(), &[Breaking]);
    creating_and_filling_a_synced_table_in_the_first_version_is_breaking_for_the_creator(Device::Created, filled_first_table(), &[Breaking]);
}
