//! An open checks the store's whole schema against the fingerprint of the
//! schema the app's build compiled its statements against, or the merge of
//! the build's pieces for the parts it creates (§4.2).

use crate::test_support::{
    compiled, database_error, fingerprint, notes, sync_functions, Migrate, MigrationStore, NOTES,
};
use crate::Migration;
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use coven_database_domains::{Determinism, SqlFunctions};
use std::sync::{Arc, Mutex};

/// `NOTES`, then `$sql`.
macro_rules! with_notes {
    ($sql:literal) => {
        concat!(
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT ''); ",
            "CREATE TABLE local_rows(id TEXT NOT NULL PRIMARY KEY); ",
            $sql
        )
    };
}

/// Each migration's name, by version.
const NAMES: [&str; 4] = ["one", "two", "three", "four"];

/// `store`'s builder with `notes()`, a migration for each text of `sql` and
/// sync's computations, whose functions coven's setup lists.
fn builder<'a>(store: &'a MigrationStore, sql: &[&'static str]) -> Migrate<'a> {
    let migrations = sql
        .iter()
        .zip(1..)
        .map(|(sql, version)| Migration::addition(version, NAMES[version as usize - 1], sql));
    store.migrate(notes(), migrations.collect()).sync_functions(sync_functions())
}

/// What the schema check names as differing, from an open's error.
fn differ(error: DbError) -> Vec<String> {
    match error {
        DbError::CompiledSchemaDiffers(differs) => differs.differ,
        other => panic!("expected the compiled schema to differ, got {other:?}"),
    }
}

/// What differs when a store made by `store_sql` opens again with the
/// fingerprint of a build whose setup is `build_sql`.
fn refused_on_reopen(store_sql: &'static str, build_sql: &'static str) -> Vec<String> {
    let store = MigrationStore::new();
    builder(&store, &[store_sql]).open().unwrap().close();
    let refused =
        builder(&store, &[store_sql]).compiled_schema(&compiled(&[fingerprint(&[build_sql])]));
    differ(database_error(refused.open().err().unwrap()))
}

#[test]
fn an_open_names_a_table_the_build_defined_otherwise() {
    let build = Box::leak(NOTES.replace("body TEXT", "summary TEXT").into_boxed_str());
    assert_eq!(refused_on_reopen(NOTES, build), ["table notes differs"]);
}

#[test]
fn an_open_names_an_index_the_build_defined_otherwise() {
    let store = with_notes!("CREATE INDEX notes_title ON notes(title);");
    let build = with_notes!("CREATE INDEX notes_title ON notes(body);");
    assert_eq!(refused_on_reopen(store, build), ["index notes_title differs"]);
}

#[test]
fn an_open_names_a_view_the_build_defined_otherwise() {
    let store = with_notes!("CREATE VIEW titles AS SELECT title FROM notes;");
    let build = with_notes!("CREATE VIEW titles AS SELECT body FROM notes;");
    assert_eq!(refused_on_reopen(store, build), ["view titles differs"]);
}

#[test]
fn an_open_names_a_trigger_the_build_defined_otherwise() {
    let store = with_notes!("CREATE TRIGGER local_rows_kept AFTER INSERT ON local_rows BEGIN DELETE FROM local_rows WHERE id = ''; END;");
    let build = with_notes!("CREATE TRIGGER local_rows_kept AFTER INSERT ON local_rows BEGIN DELETE FROM local_rows WHERE id = 'x'; END;");
    assert_eq!(refused_on_reopen(store, build), ["trigger local_rows_kept differs"]);
}

#[test]
fn an_open_names_an_object_only_the_store_holds() {
    let store = with_notes!("CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY);");
    assert_eq!(refused_on_reopen(store, NOTES), ["table extra only in the database"]);
}

#[test]
fn an_open_names_an_object_only_the_build_holds() {
    let build = with_notes!("CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY);");
    assert_eq!(refused_on_reopen(NOTES, build), ["table extra only in the build"]);
}

/// A Unicode lowercase, which the build compiled against as deterministic.
fn fold(determinism: Determinism) -> SqlFunctions {
    SqlFunctions::default()
        .scalar("fold", 1, determinism, |arguments| Ok(arguments.get::<String>(0)?.to_lowercase()))
}

#[test]
fn an_open_names_a_function_the_build_defined_otherwise() {
    let store = MigrationStore::new();
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.push(NOTES.to_owned());
    setup.functions.push(sqlive::StandInFunction {
        name: "fold".into(),
        arguments: 1,
        deterministic: true,
    });
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    let built: &'static str = Box::leak(probe.fingerprint().encode().into_boxed_str());
    let open = builder(&store, &[NOTES])
        .sql_functions(fold(Determinism::Deterministic { version: 1 }))
        .compiled_schema(&compiled(&[built]));
    open.open().unwrap().close();
    let refused = builder(&store, &[NOTES])
        .sql_functions(fold(Determinism::Nondeterministic))
        .compiled_schema(&compiled(&[built]));
    assert_eq!(differ(database_error(refused.open().err().unwrap())), ["function fold differs"]);
}

/// An open that migrates checks the schema the migrations leave, and a
/// refusal rolls them back: the store stays at its earlier version.
#[test]
fn a_migrating_open_is_refused_and_leaves_the_store_at_its_version() {
    let store = MigrationStore::new();
    let checked = || builder(&store, &[NOTES]).compiled_schema(&compiled(&[fingerprint(&[NOTES])]));
    checked().open().unwrap().close();
    let refused = builder(&store, &[NOTES, "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY)"])
        .compiled_schema(&compiled(&[fingerprint(&[NOTES])]));
    let error = database_error(refused.open().err().unwrap());
    assert_eq!(differ(error), ["table extra only in the database"]);
    // At version 2, the store would refuse an app whose newest migration is 1.
    checked().open().unwrap().close();
}

#[test]
fn a_read_only_open_is_refused() {
    let store = MigrationStore::new();
    let writer = builder(&store, &[NOTES]).open().unwrap();
    let build = Box::leak(NOTES.replace("body TEXT", "summary TEXT").into_boxed_str());
    let refused = builder(&store, &[NOTES]).compiled_schema(&compiled(&[fingerprint(&[build])]));
    let error = database_error(refused.open_read_only().err().unwrap());
    assert_eq!(differ(error), ["table notes differs"]);
    writer.close();
}

/// The check compares each CREATE text's tokens, so a build whose text
/// differs from the store's in comments and whitespace alone matches.
#[test]
fn comments_and_whitespace_leave_a_schema_the_same() {
    let store = MigrationStore::new();
    let build = "CREATE TABLE notes (
            id TEXT NOT NULL PRIMARY KEY, -- the note's key
            title TEXT NOT NULL,
            body TEXT NOT NULL DEFAULT '' /* empty until written */
        );
        CREATE TABLE local_rows ( id TEXT NOT NULL PRIMARY KEY );";
    let open = builder(&store, &[NOTES]).compiled_schema(&compiled(&[fingerprint(&[build])]));
    open.open().unwrap().close();
}

/// A fresh store holds coven's own objects and functions as the build's
/// setup lists them before the app's SQL.
#[test]
fn a_fresh_store_matches_coven_setup_alone() {
    let store = MigrationStore::new();
    let open = store
        .migrate(Vec::new(), Vec::new())
        .sync_functions(sync_functions())
        .compiled_schema(&compiled(&[fingerprint(&[])]));
    open.open().unwrap().close();
}

const SCRATCH: &str = with_notes!("CREATE VIEW scratch AS SELECT id FROM local_rows;");
const ALTERS: &str = "DROP VIEW scratch; ALTER TABLE local_rows ADD COLUMN mood TEXT;";
const EXTRA: &str = "CREATE TABLE extra(id TEXT NOT NULL PRIMARY KEY, title TEXT); CREATE INDEX extra_title ON extra(title);";

/// The texts of `pieces`, leaked as an app's build includes them.
fn texts<'a>(pieces: impl IntoIterator<Item = &'a sqlive::SchemaFingerprint>) -> Vec<&'static str> {
    pieces.into_iter().map(|piece| &*Box::leak(piece.encode().into_boxed_str())).collect()
}

/// A store that some of the setup's texts made opens with the pieces of
/// coven's setup and of those texts, and is refused with the whole setup's
/// fingerprint, which names what the other texts make. Each object goes to
/// the last text that changed it: the text that alters a table carries it,
/// and an object a later text drops is in no piece.
#[test]
fn a_store_opens_with_the_pieces_of_the_texts_that_made_it() {
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.extend([SCRATCH, ALTERS, EXTRA].map(str::to_owned));
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    let pieces = probe.pieces();
    let coven = [&pieces.before].into_iter().chain(&pieces.functions).chain(&pieces.collations);
    let base = texts(coven.chain(&pieces.sql[..1]));
    let store = MigrationStore::new();
    let made = || builder(&store, &[SCRATCH, ALTERS]);
    let both = [base.clone(), texts(&pieces.sql[1..3])].concat();
    made().compiled_schema(&compiled(&both)).open().unwrap().close();
    let first = [base.clone(), texts(&pieces.sql[1..2])].concat();
    let error = database_error(made().compiled_schema(&compiled(&first)).open().err().unwrap());
    assert_eq!(differ(error), ["table local_rows only in the database"]);
    let whole = texts([probe.fingerprint()]);
    let error = database_error(made().compiled_schema(&compiled(&whole)).open().err().unwrap());
    assert_eq!(
        differ(error),
        ["table extra only in the build", "index extra_title only in the build"]
    );
}

/// The piece of a text that follows a build's setup, merged with the
/// setup's pieces, lets a store that text also made open.
#[test]
fn an_extra_texts_piece_lets_its_store_open() {
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.push(NOTES.to_owned());
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    let extra = sqlive_compose::compiler::pieces_after(&setup, &[EXTRA.to_owned()]).unwrap();
    let all = [texts([probe.fingerprint()]), texts(&extra)].concat();
    let store = MigrationStore::new();
    builder(&store, &[NOTES, EXTRA]).compiled_schema(&compiled(&all)).open().unwrap().close();
}

/// `NOTES`, with a trigger that counts pins in a table of its own.
const PIN_TALLY: &str = with_notes!(
    "CREATE TABLE tallies(id TEXT NOT NULL PRIMARY KEY, pins INTEGER NOT NULL DEFAULT 0);
     CREATE TRIGGER tally AFTER INSERT ON coven_pins BEGIN UPDATE tallies SET pins=pins+1; END;"
);

/// Open a store with a schema until its triggers pass, run `sql` on the
/// store's file outside coven, and return what the same value then refuses
/// the file for, read-only or not.
fn refused_after(sql: &str) -> Vec<String> {
    let store = MigrationStore::new();
    let schema = compiled(&[fingerprint(&[PIN_TALLY])]);
    let open = || builder(&store, &[PIN_TALLY]).compiled_schema(&schema);
    open().open().unwrap().close();
    let file = sqlive::rusqlite::Connection::open(store.database_path()).unwrap();
    file.execute_batch(sql).unwrap();
    drop(file);
    let writable = differ(database_error(open().open().err().unwrap()));
    let read_only = differ(database_error(open().open_read_only().err().unwrap()));
    assert_eq!(writable, read_only);
    writable
}

/// A schema whose triggers passed still refuses a file that something else
/// gave a new trigger, which would copy coven's cache records into an app
/// table (§9.4).
#[test]
fn a_trigger_added_on_disk_is_refused_by_a_schema_that_passed() {
    assert_eq!(
        refused_after(
            "CREATE TRIGGER peek AFTER INSERT ON coven_pins BEGIN
                 INSERT INTO local_rows SELECT namespace FROM _coven_cache;
             END"
        ),
        ["trigger peek only in the database"]
    );
}

/// A schema whose triggers passed still refuses a file in which something
/// else gave the app's own trigger another body.
#[test]
fn a_trigger_changed_on_disk_is_refused_by_a_schema_that_passed() {
    assert_eq!(
        refused_after(
            "DROP TRIGGER tally;
             CREATE TRIGGER tally AFTER INSERT ON coven_pins BEGIN DELETE FROM notes; END"
        ),
        ["trigger tally differs"]
    );
}

/// A schema's triggers pass under the synced tables an open declared. An app
/// that declares the table its pin trigger writes as synced is refused, with
/// the value that passed while the table was local (§9.4).
#[test]
fn triggers_that_passed_are_checked_again_under_other_synced_tables() {
    let store = MigrationStore::new();
    let schema = compiled(&[fingerprint(&[PIN_TALLY])]);
    builder(&store, &[PIN_TALLY]).compiled_schema(&schema).open().unwrap().close();
    let migrations = vec![
        Migration::addition(1, NAMES[0], PIN_TALLY),
        Migration::breaking(2, "sync tallies", "", coven_database_base::OldWrites::Drop, notes()),
    ];
    let mut tables = notes();
    tables.push(SyncedTable::new("tallies", RowIdentity::SharedKey));
    let refused =
        store.migrate(tables, migrations).sync_functions(sync_functions()).compiled_schema(&schema);
    match database_error(refused.open().err().unwrap()) {
        DbError::TriggerTarget { trigger, table } => {
            assert_eq!((trigger.as_str(), table.as_str()), ("tally", "tallies"));
        }
        other => panic!("expected the trigger to be refused, got {other:?}"),
    }
}

/// The open checks the schema the migrations leave before the migration's
/// transaction runs the app's before-commit functions, so one of them can
/// run a compiled read.
#[test]
fn a_before_commit_function_runs_a_compiled_read_in_the_migration() {
    const COUNTED: &str = "SELECT count(*) FROM local_rows";
    let probe = sqlive::SchemaProbe::open(&[NOTES.to_owned()], &[], &[]).unwrap();
    let footprint = probe.compiled_footprint(COUNTED).unwrap().unwrap().encode();
    let statement = sqlive::CompiledStatement::new(COUNTED, footprint.leak());
    let counts = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&counts);
    let store = MigrationStore::new();
    let open = builder(&store, &[NOTES, "INSERT INTO local_rows VALUES('seed')"])
        .compiled_schema(&compiled(&[fingerprint(&[NOTES])]))
        .before_commit(&["local_rows"], move |sql| {
            let count: Vec<i64> =
                sql.query_compiled(statement, sqlive::rusqlite::params![], |r| r.get(0))?;
            seen.lock().unwrap().extend(count);
            Ok(())
        });
    open.open().unwrap().close();
    assert_eq!(*counts.lock().unwrap(), [1]);
}

/// The app's host table, as its builder and its build declare it.
const PLAYING: &str = "CREATE TABLE now_playing(player TEXT NOT NULL PRIMARY KEY, note TEXT)";

/// The fingerprint of a build that compiled `NOTES` against coven's setup
/// with the app's `host_tables`.
fn fingerprint_with(host_tables: &[&str]) -> &'static str {
    let mut setup = coven_schema::compiler_setup(host_tables);
    setup.sql.push(NOTES.to_owned());
    let probe = sqlive::SchemaProbe::open(&setup.sql, &setup.functions, &setup.collations).unwrap();
    Box::leak(probe.fingerprint().encode().into_boxed_str())
}

/// The open counts each of the app's host tables as a table of its schema,
/// so a store opens only with the declarations its build compiled against.
#[test]
fn an_open_checks_the_apps_host_tables_against_the_build() {
    let store = MigrationStore::new();
    let built = fingerprint_with(&[PLAYING]);
    let declared = |declarations: &[&'static str]| {
        builder(&store, &[NOTES]).host_tables(declarations).compiled_schema(&compiled(&[built]))
    };
    declared(&[PLAYING]).open().unwrap().close();
    let error = database_error(declared(&[]).open().err().unwrap());
    assert_eq!(differ(error), ["table now_playing only in the build"]);
    let other = "CREATE TABLE now_playing(player TEXT NOT NULL PRIMARY KEY, track TEXT)";
    let error = database_error(declared(&[other]).open_read_only().err().unwrap());
    assert_eq!(differ(error), ["table now_playing differs"]);
}

/// The statements of `statements` that read the columns of one of the store's
/// tables: the app's, or one of coven's.
fn column_reads(statements: Vec<sqlive::ProfiledStatement>) -> Vec<String> {
    assert!(
        statements.iter().any(|statement| statement.sql.contains("sqlite_schema")),
        "the profile holds the open's checks"
    );
    let tables = ["notes'", "local_rows'", "coven_", "_coven_"];
    statements
        .into_iter()
        .map(|statement| statement.sql)
        .filter(|sql| tables.iter().any(|table| sql.contains(&format!("table_xinfo='{table}"))))
        .collect()
}

/// An open with no migration to run reads no table's columns again: the
/// connection's opening listed them, for the writer and for a read-only
/// open's first reader.
#[test]
fn an_open_with_nothing_to_run_reads_no_table_again() {
    let store = MigrationStore::new();
    builder(&store, &[NOTES]).open().unwrap().close();
    let opened = builder(&store, &[NOTES]).open().unwrap();
    let writer = opened.store.on_writer(|writer, _| writer.profiled_statements());
    assert_eq!(column_reads(writer), Vec::<String>::new(), "the writer");
    opened.close();
    let reader = builder(&store, &[NOTES]).open_read_only().unwrap();
    assert_eq!(column_reads(reader.checked_statements()), Vec::<String>::new(), "the reader");
    reader.close();
}
