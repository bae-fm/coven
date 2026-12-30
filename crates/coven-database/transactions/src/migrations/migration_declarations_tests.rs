//! A migration has the same kind on a device that recorded the app's older
//! declarations and on one with no record: a join, a restore or a creator's
//! first open.

use crate::test_support::{
    database_error, notes, text_key, MadeStore, Migrated, MigrationStore, NOTES,
};
use crate::Migration;
use coven_database_base::{
    DbError, FileColumn, MigrationChange, OldWrites, OpenError, RowIdentity, SyncedTable,
};
use coven_format::write::WriteDisposition;
use MigrationChange::{Addition, Breaking};

#[path = "migration_declarations_tests/synced_tables.rs"]
mod synced_tables;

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

/// A device whose last open declared `cache` runs, in one run, the migration
/// that stops syncing it, at version 2, and the one that starts it again, at
/// version 3.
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
    static MADE: MadeStore = MadeStore::new();
    MADE.copy(|store| {
        let db = store
            .migrate(notes_and_cache(), vec![Migration::addition(1, "tables", CACHE)])
            .open()
            .unwrap();
        db.sql("INSERT INTO notes VALUES('n','Title'); INSERT INTO cache VALUES('c','value')")
            .unwrap();
        db
    })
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
                &format!("SELECT r.key,c.column_name,k.write_id FROM {cells} k JOIN _coven_columns c ON c.id=k.column_id JOIN _coven_rows r ON r.id=k.row_id ORDER BY r.key,c.column_name", cells = coven_database_base::internal_schema::CELL_WRITERS_SQL),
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
