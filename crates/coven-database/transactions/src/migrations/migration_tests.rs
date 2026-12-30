use crate::test_support::{
    database_error, notes, notes_migrations, notes_tables, MadeStore, MigrationStore, NOTES,
};
use crate::*;
use coven_database_base::*;
use std::collections::BTreeMap;

/// A store whose app is at version 1, `notes_migrations`.
fn version_one() -> MigrationStore {
    static MADE: MadeStore = MadeStore::new();
    MADE.copy(|store| store.migrate(notes_tables(), notes_migrations()).open().unwrap())
}

#[test]
fn final_declarations_validate_only_after_the_whole_run() {
    let store = MigrationStore::new();
    let db = store
        .migrate(
            vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).key_columns(["note_id"])],
            vec![
                Migration::addition(
                    1,
                    "initial",
                    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
                ),
                Migration::breaking(
                    2,
                    "rename",
                    "ALTER TABLE notes RENAME COLUMN id TO note_id",
                    coven_database_base::OldWrites::Drop,
                    vec![SyncedTable::new("notes", RowIdentity::IndependentUuid)],
                ),
                Migration::addition(3, "body", "ALTER TABLE notes ADD COLUMN body TEXT"),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(db.schema_version(), 3);
    assert_eq!(
        db.outcomes.iter().map(|m| m.change.clone()).collect::<Vec<_>>(),
        [MigrationChange::Addition, MigrationChange::Breaking, MigrationChange::Addition]
    );
    db.close();
}

#[test]
fn a_later_failure_rolls_back_every_pending_migration_and_version() {
    let store = version_one();
    let mut migrations = notes_migrations();
    migrations.extend([
        Migration::addition(2, "add", "ALTER TABLE notes ADD COLUMN color TEXT"),
        Migration::breaking_with(
            3,
            "backfill",
            |sql| {
                sql.execute(
                    "INSERT INTO notes(id,title) VALUES (?1,?2)",
                    ("f47ac10b-58cc-4372-a567-0e02b2c3d479", "before failure"),
                )?;
                sql.execute_batch("SELECT missing_column FROM notes")?;
                Ok(())
            },
            coven_database_base::OldWrites::Drop,
            notes_tables(),
        ),
    ]);
    let error = store.migrate(notes_tables(), migrations).open().err().unwrap();
    assert!(matches!(
        error,
        OpenError::Migration(MigrationError::Failed { version: 3, name: "backfill", .. })
    ));
    let db = store.migrate(notes_tables(), notes_migrations()).open().unwrap();
    assert_eq!(db.schema_version(), 1);
    db.store.on_writer(|sql, _| {
        assert_eq!(
            sql.query_row("SELECT count(*) FROM notes", [], |r| r.get::<_, i64>(0)).unwrap(),
            0
        );
        assert_eq!(
            sql.query_row(
                "SELECT count(*) FROM pragma_table_info('notes') WHERE name = 'color'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    });
    db.close();
}

#[test]
fn final_schema_failure_rolls_back_the_entire_app_run() {
    let store = MigrationStore::new();
    let error = store
        .migrate(
            notes_tables(),
            vec![
                Migration::addition(
                    1,
                    "initial",
                    "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY)",
                ),
                Migration::breaking(
                    2,
                    "remove key",
                    "DROP TABLE notes; CREATE TABLE notes(title TEXT)",
                    coven_database_base::OldWrites::Drop,
                    notes_tables(),
                ),
            ],
        )
        .open()
        .err()
        .unwrap();
    assert!(matches!(database_error(error), DbError::Schema(SchemaError::NoPrimaryKey { .. })));
    let raw = sqlive::rusqlite::Connection::open(store.database_path()).unwrap();
    assert_eq!(raw.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0)).unwrap(), 0);
    assert_eq!(
        raw.query_row("SELECT count(*) FROM sqlite_schema WHERE name = 'notes'", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn migration_numbering_and_newer_database_errors_are_exact() {
    let store = MigrationStore::new();
    let error = store
        .migrate(vec![], vec![Migration::addition(2, "gap", "SELECT 1")])
        .open()
        .err()
        .unwrap();
    assert!(matches!(
        error,
        OpenError::Migration(MigrationError::NotContiguous { position: 0, found: 2, expected: 1 })
    ));
    let db = store.migrate(notes_tables(), notes_migrations()).open().unwrap();
    db.close();
    for read_only in [true, false] {
        let builder = store.migrate(notes_tables(), vec![]);
        let error = if read_only {
            builder.open_read_only().map(|_| ())
        } else {
            builder.open().map(|_| ())
        }
        .err()
        .unwrap();
        assert!(matches!(
            error,
            OpenError::Migration(MigrationError::SchemaTooNew { current: 1, supported: 0 })
        ));
    }
}

#[test]
fn read_only_open_never_runs_pending_app_migrations() {
    let store = MigrationStore::new();
    let db = store.migrate(notes_tables(), notes_migrations()).open().unwrap();
    let mut migrations = notes_migrations();
    migrations.push(Migration::addition_with(2, "must not run", |_| panic!("read-only migration")));
    let reader = store.migrate(notes_tables(), migrations).open_read_only().unwrap();
    assert_eq!(reader.schema_version(), 1);
    reader.close();
    db.close();
}

fn a_definition_change_is_classified(sql: &'static str, expected: MigrationChange) {
    let store = MigrationStore::new();
    let mut migrations = notes_migrations();
    migrations.push(if expected == MigrationChange::Breaking {
        Migration::breaking(2, "change", sql, coven_database_base::OldWrites::Drop, notes_tables())
    } else {
        Migration::addition(2, "change", sql)
    });
    let db = store
        .migrate(notes_tables(), migrations)
        .open()
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    assert_eq!(db.outcomes[1].change, expected, "{sql}");
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_definition_change_is_classified;
    a_new_nullable_column_is_an_addition(
        "ALTER TABLE notes ADD COLUMN color TEXT",
        MigrationChange::Addition
    );
    a_new_column_with_a_default_is_an_addition(
        "ALTER TABLE notes ADD COLUMN color TEXT DEFAULT 'blue'",
        MigrationChange::Addition
    );
    a_new_column_with_a_check_is_breaking(
        "ALTER TABLE notes ADD COLUMN n INTEGER CHECK(n > 0)",
        MigrationChange::Breaking
    );
    a_new_generated_column_is_breaking(
        "ALTER TABLE notes ADD COLUMN n AS (json_extract(title,'$.a'))",
        MigrationChange::Breaking
    );
    a_new_index_on_a_synced_table_is_breaking(
        "CREATE INDEX titles ON notes(title)",
        MigrationChange::Breaking
    );
    a_renamed_column_is_breaking(
        "ALTER TABLE notes RENAME COLUMN title TO name",
        MigrationChange::Breaking
    );
    a_dropped_column_is_breaking("ALTER TABLE notes DROP COLUMN body", MigrationChange::Breaking);
    a_new_trigger_on_a_synced_table_is_breaking(
        "CREATE TRIGGER no_op AFTER INSERT ON notes BEGIN SELECT 1; END",
        MigrationChange::Breaking
    );
}

#[test]
fn migration_context_queries_and_parameters_use_the_actual_transaction() {
    let store = MigrationStore::new();
    let db = store
        .migrate(
            vec![],
            vec![Migration::addition_with(1, "data", |sql| {
                sql.execute_batch("CREATE TABLE local(id INTEGER PRIMARY KEY, title TEXT)")?;
                assert_eq!(sql.execute("INSERT INTO local VALUES (?1, ?2)", (7, "title"))?, 1);
                assert_eq!(
                    sql.query_row("SELECT title FROM local WHERE id=?1", [7], |r| r
                        .get::<_, String>(0))?,
                    "title"
                );
                assert_eq!(sql.query("SELECT id FROM local", [], |r| r.get::<_, i64>(0))?, [7]);
                Ok(())
            })],
        )
        .open()
        .unwrap();
    db.close();
}

#[test]
fn a_migration_statement_ends_at_its_first_nul() {
    let store = MigrationStore::new();
    let db = store
        .migrate(
            vec![],
            vec![Migration::addition_with(1, "data", |sql| {
                sql.execute_batch("CREATE TABLE local(id INTEGER PRIMARY KEY)")?;
                assert_eq!(sql.execute("INSERT INTO local VALUES (?1) -- \0\n '", [7])?, 1);
                sql.execute("ALTER TABLE local RENAME TO renamed -- \0\n '", [])?;
                assert_eq!(
                    sql.query("SELECT id FROM renamed -- \0\n '", [], |r| r.get::<_, i64>(0))?,
                    [7]
                );
                Ok(())
            })],
        )
        .open()
        .unwrap();
    db.close();
}

#[test]
fn reordering_existing_columns_is_a_breaking_schema_change() {
    let store = MigrationStore::new();
    let db = store
        .migrate(
            vec![SyncedTable::new("synced", RowIdentity::SharedKey)],
            vec![
                Migration::addition(1, "initial", "CREATE TABLE synced(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT)"),
                Migration::breaking(2, "reorder", "DROP TABLE synced; CREATE TABLE synced(id TEXT NOT NULL PRIMARY KEY,b TEXT,a TEXT)", coven_database_base::OldWrites::Drop, vec![SyncedTable::new("synced", RowIdentity::SharedKey)]),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(db.outcomes[1].change, MigrationChange::Breaking);
    db.close();
}

#[test]
fn batch_sql_reports_execution_errors_after_the_first_result_row() {
    let store = MigrationStore::new();
    let error = store
        .migrate(
            vec![],
            vec![Migration::addition(
                1,
                "overflow",
                "SELECT abs(x) FROM (SELECT 1 AS x UNION ALL SELECT -9223372036854775808)",
            )],
        )
        .open()
        .err()
        .unwrap();
    assert!(matches!(database_error(error), DbError::Sqlite(_)));
}

#[test]
fn an_implicit_sqlite_rollback_cannot_escape_the_owned_transaction() {
    let store = MigrationStore::new();
    let result = store
            .migrate(
                vec![],
                vec![Migration::addition_with(1, "rollback", |sql| {
                    sql.execute_batch(
                        "CREATE TABLE local(id INTEGER PRIMARY KEY UNIQUE); INSERT INTO local VALUES (1)",
                    )?;
                    assert!(sql.execute("INSERT OR ROLLBACK INTO local VALUES (1)", []).is_err());
                    // Even an app that catches its SQL error cannot begin autocommit work.
                    assert!(sql.execute_batch("CREATE TABLE escaped(id INTEGER PRIMARY KEY)").is_err());
                    Ok(())
                })],
            )
            .open();
    assert!(result.is_err(), "the rolled-back migration cannot be committed");
    let raw = sqlive::rusqlite::Connection::open(store.database_path()).unwrap();
    assert_eq!(raw.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0)).unwrap(), 0);
    assert_eq!(
        raw.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('local','escaped')",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

fn a_local_change_is_no_change(change: &'static str) {
    let store = MigrationStore::new();
    let db = store.migrate(notes_tables(), vec![
            Migration::addition(1, "tables", "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT); CREATE TABLE local(id TEXT NOT NULL PRIMARY KEY,title TEXT,extra TEXT); CREATE INDEX local_titles ON local(title); CREATE TRIGGER edited AFTER UPDATE ON local BEGIN SELECT 1; END; CREATE VIEW existing AS SELECT title FROM notes"),
            Migration::addition(2, "change", change),
        ]).open().unwrap();
    assert_eq!(db.outcomes[1].change, MigrationChange::NoChange, "{change}");
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_local_change_is_no_change;
    a_statement_that_changes_no_schema_is_no_change("SELECT 1");
    a_local_insert_is_no_change("INSERT INTO local VALUES('key','title',NULL)");
    a_new_local_column_is_no_change("ALTER TABLE local ADD COLUMN color TEXT CHECK(color <> '')");
    a_renamed_local_column_is_no_change("ALTER TABLE local RENAME COLUMN title TO name");
    a_dropped_local_column_is_no_change("ALTER TABLE local DROP COLUMN extra");
    a_recreated_local_table_is_no_change(
        "DROP TABLE local; CREATE TABLE local(title BLOB,id INTEGER PRIMARY KEY)"
    );
    a_new_local_index_is_no_change("CREATE INDEX local_extra ON local(extra)");
    a_new_local_unique_index_is_no_change("CREATE UNIQUE INDEX unique_extra ON local(extra)");
    a_dropped_local_index_is_no_change("DROP INDEX local_titles");
    a_recreated_local_index_is_no_change(
        "DROP INDEX local_titles; CREATE INDEX local_titles ON local(extra)"
    );
    a_new_local_trigger_is_no_change(
        "CREATE TRIGGER inserted AFTER INSERT ON local BEGIN SELECT 1; END"
    );
    a_dropped_local_trigger_is_no_change("DROP TRIGGER edited");
    a_recreated_local_trigger_is_no_change(
        "DROP TRIGGER edited; CREATE TRIGGER edited AFTER DELETE ON local BEGIN SELECT 2; END"
    );
    a_new_view_of_a_local_table_is_no_change("CREATE VIEW titles AS SELECT title FROM local");
    a_new_view_of_a_synced_table_is_no_change("CREATE VIEW titles AS SELECT title FROM notes");
    a_dropped_view_is_no_change("DROP VIEW existing");
    a_recreated_view_is_no_change(
        "DROP VIEW existing; CREATE VIEW existing AS SELECT extra FROM local"
    );
    a_new_trigger_on_a_view_is_no_change(
        "CREATE TRIGGER view_insert INSTEAD OF INSERT ON existing BEGIN SELECT 1; END"
    );
    a_new_local_table_with_an_index_is_no_change(
        "CREATE TABLE another(id TEXT NOT NULL PRIMARY KEY); CREATE INDEX another_ids ON another(id)"
    );
    a_new_local_table_with_a_trigger_is_no_change(
        "CREATE TABLE another(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER another_insert AFTER INSERT ON another BEGIN SELECT 1; END"
    );
}

fn a_new_synced_table_is_an_addition(schema: &'static str) {
    let store = MigrationStore::new();
    let db = store.schema(vec![SyncedTable::new("EXTRA", RowIdentity::SharedKey)], schema).unwrap();
    assert_eq!(db.outcomes[0].change, MigrationChange::Addition);
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_new_synced_table_is_an_addition;
    a_new_bare_synced_table_is_an_addition("CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY)");
    a_new_synced_table_with_an_index_is_an_addition(
        "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY); CREATE INDEX extra_ids ON extra(id)"
    );
    a_new_synced_table_with_a_trigger_is_an_addition(
        "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY); CREATE TRIGGER inserted AFTER INSERT ON extra BEGIN SELECT 1; END"
    );
}

fn removing_a_tables_name_is_breaking(
    initially_synced: bool,
    sql: &'static str,
    declarations: Vec<SyncedTable>,
) {
    let store = MigrationStore::new();
    let initial =
        || Migration::addition(1, "initial", "CREATE TABLE old(id TEXT NOT NULL PRIMARY KEY)");
    let tables = if initially_synced {
        vec![SyncedTable::new("old", RowIdentity::SharedKey)]
    } else {
        vec![]
    };
    store.migrate(tables.clone(), vec![initial()]).open().unwrap().close();
    let db = store
        .migrate(
            declarations.clone(),
            vec![
                initial(),
                Migration::breaking(
                    2,
                    "change",
                    sql,
                    coven_database_base::OldWrites::Drop,
                    tables.clone(),
                ),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(
        db.outcomes[0].change,
        MigrationChange::Breaking,
        "{sql}, initially synced: {initially_synced}"
    );
    db.close();
}

coven_foundation::test_cases! {
    test;
    removing_a_tables_name_is_breaking;
    dropping_a_local_table_is_breaking(false, "DROP TABLE old", vec![]);
    renaming_a_local_table_is_breaking(false, "ALTER TABLE old RENAME TO renamed", vec![]);
    renaming_a_local_table_to_a_synced_name_is_breaking(
        false,
        "ALTER TABLE old RENAME TO renamed",
        vec![SyncedTable::new("renamed", RowIdentity::SharedKey)]
    );
    dropping_a_synced_table_is_breaking(true, "DROP TABLE old", vec![]);
    renaming_a_synced_table_is_breaking(true, "ALTER TABLE old RENAME TO renamed", vec![]);
    renaming_a_synced_table_to_a_synced_name_is_breaking(
        true,
        "ALTER TABLE old RENAME TO renamed",
        vec![SyncedTable::new("renamed", RowIdentity::SharedKey)]
    );
}

fn a_synced_change_is_classified_beside_local_ones(sql: &'static str, expected: MigrationChange) {
    let store = MigrationStore::new();
    let db = store.migrate(vec![SyncedTable::new("NOTES", RowIdentity::SharedKey)], vec![
            Migration::addition(1, "initial", "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT); CREATE INDEX existing_index ON notes(title); CREATE TRIGGER existing_trigger AFTER INSERT ON notes BEGIN SELECT 1; END; CREATE TABLE local(title TEXT NOT NULL PRIMARY KEY)"),
            if expected == MigrationChange::Breaking {
            Migration::breaking(2, "change", sql, coven_database_base::OldWrites::Drop, vec![SyncedTable::new("NOTES", RowIdentity::SharedKey)])
        } else { Migration::addition(2, "change", sql) },
        ]).open().unwrap();
    assert_eq!(db.outcomes[1].change, expected, "{sql}");
    db.close();
}

coven_foundation::test_cases! {
    test;
    a_synced_change_is_classified_beside_local_ones;
    a_synced_addition_beside_a_new_local_index_is_an_addition(
        "ALTER TABLE notes ADD COLUMN extra TEXT; CREATE INDEX local_titles ON local(title)",
        MigrationChange::Addition
    );
    a_synced_index_beside_a_new_local_column_is_breaking(
        "CREATE INDEX note_titles ON notes(title); ALTER TABLE local ADD COLUMN extra TEXT",
        MigrationChange::Breaking
    );
    dropping_a_synced_index_is_breaking("DROP INDEX existing_index", MigrationChange::Breaking);
    dropping_a_synced_trigger_is_breaking(
        "DROP TRIGGER existing_trigger",
        MigrationChange::Breaking
    );
    recreating_a_synced_trigger_is_breaking(
        "DROP TRIGGER existing_trigger; CREATE TRIGGER existing_trigger AFTER DELETE ON notes BEGIN SELECT 2; END",
        MigrationChange::Breaking
    );
}

fn moving_an_object_between_local_and_synced_tables_is_breaking(
    before: &str,
    after: &str,
    definition: &str,
    kind: &str,
) {
    let suffix = if kind == "INDEX" { "(title)" } else { " BEGIN SELECT 1; END" };
    let initial = format!("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT); CREATE TABLE local(title TEXT NOT NULL PRIMARY KEY); CREATE {definition} {before}{suffix}");
    let changed = format!("DROP {kind} effect; CREATE {definition} {after}{suffix}");
    let store = MigrationStore::new();
    let db = store
        .migrate(
            notes_tables(),
            vec![
                Migration::addition_with(1, "initial", move |sql| {
                    sql.execute_batch(&initial)?;
                    Ok(())
                }),
                Migration::breaking_with(
                    2,
                    "change",
                    move |sql| {
                        sql.execute_batch(&changed)?;
                        Ok(())
                    },
                    coven_database_base::OldWrites::Drop,
                    notes_tables(),
                ),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(db.outcomes[1].change, MigrationChange::Breaking, "{kind} from {before} to {after}");
    db.close();
}

coven_foundation::test_cases! {
    test;
    moving_an_object_between_local_and_synced_tables_is_breaking;
    moving_an_index_to_a_synced_table_is_breaking("local", "notes", "INDEX effect ON", "INDEX");
    moving_a_trigger_to_a_synced_table_is_breaking(
        "local",
        "notes",
        "TRIGGER effect AFTER INSERT ON",
        "TRIGGER"
    );
    moving_an_index_to_a_local_table_is_breaking("notes", "local", "INDEX effect ON", "INDEX");
    moving_a_trigger_to_a_local_table_is_breaking(
        "notes",
        "local",
        "TRIGGER effect AFTER INSERT ON",
        "TRIGGER"
    );
}

#[derive(Debug, PartialEq)]
struct Committed {
    version: u32,
    schema: Vec<(String, String, String, Option<String>)>,
    tables: BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
}

// Inspect the committed file before reopening can run any registration work.
fn committed(store: &MigrationStore) -> Committed {
    let db = sqlive::rusqlite::Connection::open_with_flags(
        store.database_path(),
        sqlive::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let version = db.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    let schema: Vec<(String, String, String, Option<String>)> = db
        .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let tables = schema
        .iter()
        .filter(|object| object.0 == "table")
        .map(|object| {
            let values = db
                .prepare(&format!(
                    "SELECT * FROM {} ORDER BY 1",
                    sqlive::sql::identifier(&object.1)
                ))
                .unwrap()
                .query_map([], |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect())
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            (object.1.clone(), values)
        })
        .collect();
    Committed { version, schema, tables }
}

fn a_committed_classification_refuses_a_changed_declaration(breaking: bool, read_only: bool) {
    let store = MigrationStore::new();
    let original = || {
        vec![
            Migration::addition(1, "notes", NOTES),
            if breaking {
                Migration::breaking(
                    2,
                    "index",
                    "CREATE INDEX titles ON notes(title)",
                    OldWrites::Drop,
                    notes(),
                )
            } else {
                Migration::addition(2, "color", "ALTER TABLE notes ADD COLUMN color TEXT")
            },
        ]
    };
    store.migrate(notes(), original()).open().unwrap().close();
    let before = committed(&store);
    let mut changed = original();
    changed[1] = if breaking {
        Migration::addition(2, "wrong", "CREATE INDEX titles ON notes(title)")
    } else {
        Migration::breaking(
            2,
            "wrong",
            "ALTER TABLE notes ADD COLUMN color TEXT",
            OldWrites::Drop,
            notes(),
        )
    };
    changed
        .push(Migration::addition_with(3, "must not run", |_| panic!("old declaration mismatch")));
    let builder = store.migrate(notes(), changed);
    let error =
        if read_only { builder.open_read_only().map(|_| ()) } else { builder.open().map(|_| ()) }
            .unwrap_err();
    assert!(matches!(database_error(error), DbError::MigrationKindMismatch { version: 2 }));
    assert_eq!(committed(&store), before);
}

coven_foundation::test_cases! {
    test;
    a_committed_classification_refuses_a_changed_declaration;
    a_committed_addition_declared_otherwise_is_refused_on_open(false, false);
    a_committed_addition_declared_otherwise_is_refused_on_a_read_only_open(false, true);
    a_committed_breaking_change_declared_otherwise_is_refused_on_open(true, false);
    a_committed_breaking_change_declared_otherwise_is_refused_on_a_read_only_open(true, true);
}

/// A migration that runs no SQL but makes a table owner-only changes the
/// declaration, which is breaking (§18.1).
#[test]
fn changing_a_tables_owner_declaration_in_a_migration_is_breaking() {
    let owner_only = || notes().into_iter().map(|table| table.owner_only()).collect::<Vec<_>>();
    let first = Migration::addition(1, "notes", NOTES);
    let store = MigrationStore::new();
    store.migrate(notes(), vec![first.clone()]).open().unwrap().close();

    let error = store
        .migrate(
            owner_only(),
            vec![first.clone(), Migration::addition_with(2, "owner", |_| Ok(()))],
        )
        .open()
        .err()
        .expect("an addition cannot change the owner declaration");
    assert!(matches!(database_error(error), DbError::MigrationKindMismatch { version: 2 }));

    let db = store
        .migrate(
            owner_only(),
            vec![first, Migration::breaking_with(2, "owner", |_| Ok(()), OldWrites::Drop, notes())],
        )
        .open()
        .unwrap();
    assert_eq!(db.outcomes.last().unwrap().change, coven_database_base::MigrationChange::Breaking);
    db.close();
}

#[test]
fn local_only_addition_commits_without_raising_the_synced_schema() {
    let store = MigrationStore::new();
    let db = store.migrate(notes(), vec![
        Migration::addition(1, "notes", NOTES),
        Migration::addition(2, "local cache", "CREATE TABLE cache(value TEXT NOT NULL PRIMARY KEY); INSERT INTO cache VALUES('kept'); CREATE INDEX cache_values ON cache(value)"),
    ])
    .migration_operation(|_| panic!("a local-only addition journals no raise"))
    .open()
    .unwrap();
    assert_eq!(db.outcomes[1].change, coven_database_base::MigrationChange::NoChange);
    assert_eq!(db.schema_version(), 2);
    db.close();
    assert_eq!(
        committed(&store).tables["cache"],
        vec![vec![coven_database_base::types::Value::Text("kept".into())]]
    );
}

/// The tables a breaking migration starts from are checked against the schema
/// the run has reached before its statements (§18.3).
#[test]
fn starts_from_naming_a_missing_column_fails_the_open_and_commits_nothing() {
    let store = version_one();
    let mut migrations = notes_migrations();
    migrations.push(Migration::breaking(
        2,
        "rename",
        "ALTER TABLE notes RENAME COLUMN title TO name",
        OldWrites::Drop,
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).key_columns(["missing"])],
    ));
    let error = store.migrate(notes_tables(), migrations).open().err().unwrap();
    assert!(matches!(
        error,
        OpenError::Migration(MigrationError::Failed { version: 2, name: "rename", .. })
    ));
    let db = store.migrate(notes_tables(), notes_migrations()).open().unwrap();
    assert_eq!(db.schema_version(), 1);
    db.close();
}

/// On a device that last ran the version before it, they must also match what
/// that version registered, since owner-only is not in SQLite's schema (§18.1).
#[test]
fn starts_from_declaring_owner_only_the_device_registered_otherwise_fails() {
    let owner = || notes_tables().into_iter().map(|table| table.owner_only()).collect::<Vec<_>>();
    let store = version_one();
    let migration = |starts_from| {
        let mut migrations = notes_migrations();
        migrations.push(Migration::breaking(2, "owner", "", OldWrites::Drop, starts_from));
        migrations
    };
    let error = store.migrate(owner(), migration(owner())).open().err().unwrap();
    assert!(matches!(
        error,
        OpenError::Migration(MigrationError::Failed { version: 2, name: "owner", ref source })
            if matches!(**source, DbError::Schema(SchemaError::WritePermissionChanged { ref table }) if table == "notes")
    ));
    let db = store.migrate(notes_tables(), notes_migrations()).open().unwrap();
    assert_eq!(db.schema_version(), 1);
    db.close();
}

#[test]
fn starts_from_matching_what_the_device_registered_opens() {
    let owner = || notes_tables().into_iter().map(|table| table.owner_only()).collect::<Vec<_>>();
    let store = version_one();
    let mut migrations = notes_migrations();
    migrations.push(Migration::breaking(2, "owner", "", OldWrites::Drop, notes_tables()));
    let db = store.migrate(owner(), migrations).open().unwrap();
    assert_eq!(db.schema_version(), 2);
    db.close();
}
