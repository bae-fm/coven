use crate::test_support::{database_error, MadeStore, Migrated, MigrationStore};
use crate::Migration;
use coven_database_base::{DbError, OldWrites, RowIdentity, SyncedTable};
use coven_foundation::files::StoreDirAccess;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;

const SCHEMA: &str = "
    CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, note TEXT NOT NULL, tally INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE shared(id TEXT NOT NULL PRIMARY KEY, label TEXT);
    CREATE TABLE local_notes(id TEXT NOT NULL PRIMARY KEY)";

fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
        SyncedTable::new("shared", RowIdentity::SharedKey),
    ]
}

fn gifts() -> CircleId {
    CircleId(uuid::Uuid::from_u128(10))
}

fn garden() -> CircleId {
    CircleId(uuid::Uuid::from_u128(11))
}

fn initial() -> Migration {
    Migration::addition(1, "pins", SCHEMA)
}

fn breaking(statements: &'static str) -> Migration {
    Migration::breaking(2, "change", statements, OldWrites::Drop, tables())
}

/// A store at version 1 holding a pin on `note` in Gifts, and a shared row, a
/// local row.
fn gifts_library() -> MigrationStore {
    static MADE: MadeStore = MadeStore::new();
    MADE.copy(|store| library_from(store, &[gifts()], initial, tables()))
}

/// `gifts_library` with a pin in Garden too.
fn two_circle_library() -> MigrationStore {
    static MADE: MadeStore = MadeStore::new();
    MADE.copy(|store| library_from(store, &[gifts(), garden()], initial, tables()))
}

/// Fill `store`, at version 1 by `initial`, with a pin on `note` in each of
/// `circles`, and a shared row, a local row.
fn library_from(
    store: &MigrationStore,
    circles: &[CircleId],
    initial: fn() -> Migration,
    tables: Vec<SyncedTable>,
) -> Migrated {
    let db = store.migrate(tables, vec![initial()]).open().unwrap();
    db.connect();
    for circle in circles {
        db.join_circle(*circle);
    }
    for (position, circle) in circles.iter().enumerate() {
        let statement = format!(
            "INSERT INTO pins VALUES('00000000-0000-4000-8000-00000000000{position}','{}','song',0)",
            Audience::Circle(*circle)
        );
        db.sql(&statement).unwrap();
    }
    db.sql("INSERT INTO shared VALUES('s','shared')").unwrap();
    db.sql("INSERT INTO local_notes VALUES('l')").unwrap();
    db
}

fn migrate(store: &MigrationStore, migration: Migration) -> Result<Migrated, DbError> {
    match store.migrate(tables(), vec![initial(), migration]).open() {
        Ok(db) => Ok(db),
        Err(error) => Err(database_error(error)),
    }
}

fn reads_across(error: DbError) -> (String, Audience) {
    match error {
        DbError::MigrationReadsAcross { table, audience } => (table, audience),
        other => panic!("expected MigrationReadsAcross, received {other:?}"),
    }
}

/// The scratch file is gone whether the run commits or not.
fn no_scratch_file(store: &MigrationStore) {
    let path = store.directory().audience_database_path();
    assert!(!path.exists());
}

const COUNT_SAME_NOTE: &str =
    "UPDATE pins SET tally=(SELECT count(*) FROM pins AS other WHERE other.note=pins.note)";

#[test]
fn counting_another_circles_pins_fails_on_a_device_reading_both() {
    let store = two_circle_library();
    let (table, audience) = reads_across(migrate(&store, breaking(COUNT_SAME_NOTE)).err().unwrap());
    assert_eq!(table, "pins");
    assert!(matches!(audience, Audience::Circle(_)));
    no_scratch_file(&store);
    // Nothing committed: the library is still at version 1.
    let db = store.migrate(tables(), vec![initial()]).open().unwrap();
    assert_eq!(db.schema_version(), 1);
    db.close();
}

#[test]
fn the_same_migration_passes_on_a_device_reading_one_circle() {
    let store = gifts_library();
    let db = migrate(&store, breaking(COUNT_SAME_NOTE)).unwrap();
    assert_eq!(db.schema_version(), 2);
    db.close();
    no_scratch_file(&store);
}

#[test]
fn filling_a_circle_row_from_a_store_row_passes() {
    let store = two_circle_library();
    let db =
        migrate(&store, breaking("UPDATE pins SET note=(SELECT label FROM shared WHERE id='s')"))
            .unwrap();
    db.close();
}

#[test]
fn filling_a_store_row_from_a_circle_row_fails() {
    let store = gifts_library();
    let error =
        migrate(&store, breaking("UPDATE shared SET label=(SELECT note FROM pins LIMIT 1)"))
            .err()
            .unwrap();
    assert_eq!(reads_across(error), ("shared".into(), Audience::Store));
}

#[test]
fn filling_a_synced_row_from_a_local_table_fails() {
    let store = gifts_library();
    let error =
        migrate(&store, breaking("UPDATE shared SET label=(SELECT count(*) FROM local_notes)"))
            .err()
            .unwrap();
    assert_eq!(reads_across(error).0, "shared");
}

#[test]
fn sql_that_answers_differently_each_run_fails() {
    let store = gifts_library();
    let error = migrate(&store, breaking("UPDATE pins SET tally=random()")).err().unwrap();
    assert_eq!(reads_across(error).0, "pins");
}

#[test]
fn an_addition_over_two_circles_commits() {
    let store = two_circle_library();
    let addition = Migration::addition(2, "tags", "ALTER TABLE pins ADD COLUMN tag TEXT");
    let db = migrate(&store, addition).unwrap();
    db.close();
    no_scratch_file(&store);
}

#[test]
fn a_library_with_no_rows_and_a_store_not_yet_made_pass() {
    let store = MigrationStore::new();
    let db = store.migrate(tables(), vec![initial()]).open().unwrap();
    db.close();
    let db = migrate(&store, breaking(COUNT_SAME_NOTE)).unwrap();
    db.close();
    no_scratch_file(&store);
}

#[test]
fn a_synced_row_with_no_merge_record_fails_naming_its_table() {
    let store = gifts_library();
    let db = store.migrate(tables(), vec![initial()]).open().unwrap();
    db.store.on_writer(|writer, _| {
        coven_database_domains::merge::write_commit::plant_unrecorded_rows(writer, "shared")
            .unwrap();
    });
    db.close();
    let error = migrate(&store, breaking(COUNT_SAME_NOTE)).err().unwrap();
    assert!(matches!(&error, DbError::UnrecordedRow { table } if table == "shared"), "{error:?}");
    no_scratch_file(&store);
}

/// A shared trigger, which writes a synced table, that changes a synced row
/// when a pin is inserted.
fn with_trigger() -> Migration {
    Migration::addition(
        1,
        "pins",
        Box::leak(
            format!(
                "{SCHEMA}; CREATE TRIGGER pin_marks_shared AFTER INSERT ON pins WHEN NOT coven_applying() BEGIN UPDATE shared SET label = label || '!' WHERE id = 's'; END"
            )
            .into_boxed_str(),
        ),
    )
}

#[test]
fn an_app_trigger_does_not_fire_on_a_copied_row() {
    let store = MigrationStore::new();
    let shared = || {
        vec![
            SyncedTable::new("pins", RowIdentity::IndependentUuid)
                .audience_column("audience")
                .shared_trigger("pin_marks_shared"),
            SyncedTable::new("shared", RowIdentity::SharedKey),
        ]
    };
    library_from(&store, &[gifts(), garden()], with_trigger, shared()).close();
    let migration =
        Migration::breaking(2, "change", "UPDATE pins SET tally=1", OldWrites::Drop, shared());
    let db = match store.migrate(shared(), vec![with_trigger(), migration]).open() {
        Ok(db) => db,
        Err(error) => panic!("{:?}", database_error(error)),
    };
    assert_eq!(db.schema_version(), 2);
    db.close();
}

#[test]
fn a_table_local_until_the_run_holds_its_rows_in_every_run() {
    let store = gifts_library();
    let mut synced = tables();
    synced.push(SyncedTable::new("local_notes", RowIdentity::SharedKey));
    let counting = Migration::breaking(
        2,
        "count",
        "UPDATE pins SET tally=(SELECT count(*) FROM local_notes)",
        OldWrites::Drop,
        tables(),
    );
    let db = match store.migrate(synced, vec![initial(), counting]).open() {
        Ok(db) => db,
        Err(error) => panic!("{:?}", database_error(error)),
    };
    assert_eq!(db.schema_version(), 2);
    db.close();
}

fn with_search_index() -> Migration {
    Migration::addition(
        1,
        "pins",
        Box::leak(
            format!("{SCHEMA}; CREATE VIRTUAL TABLE pin_search USING fts5(note)").into_boxed_str(),
        ),
    )
}

#[test]
fn a_breaking_migration_runs_over_a_schema_with_a_full_text_index() {
    let store = MigrationStore::new();
    library_from(&store, &[gifts()], with_search_index, tables()).close();
    let db = match store
        .migrate(tables(), vec![with_search_index(), breaking("UPDATE pins SET tally=1")])
        .open()
    {
        Ok(db) => db,
        Err(error) => panic!("{:?}", database_error(error)),
    };
    assert_eq!(db.schema_version(), 2);
    db.close();
    no_scratch_file(&store);
}
