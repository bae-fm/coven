//! What the open refuses of an app's fills and what it takes (§9.4), and what
//! its checks leave behind.

use super::{builder, tables, triggers, RAN, SCHEMA, TITLES};
use coven_database::test_support::{compiled, fingerprint, sync_functions, TestStore};
use coven_database::{Fill, FillProblem};
use coven_database_base::{DbError, OpenError, SchemaError};
use coven_database_transactions::Migration;
use std::sync::{Arc, Mutex};

/// The problem with which the open refuses `fills` over [`SCHEMA`] and then
/// `more`, and the fill it names.
async fn refusal(more: &'static str, fills: &[Fill]) -> (String, FillProblem) {
    let store = TestStore::new();
    match builder(&store, more, fills).open().await {
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { fill, problem }))) => {
            (fill, problem)
        }
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("the open took {fills:?}"),
    }
}

/// A fill of `totals`, which no trigger touches, whose SQL is `sql`.
const fn counted(sql: &'static str) -> Fill {
    Fill { name: "counted", triggers: &[], tables: &["totals"], sql }
}

/// The open refuses `fills` over [`SCHEMA`] and then `more` with `expected`,
/// naming the fill `fill`.
async fn refuses(more: &'static str, fills: &[Fill], fill: &str, expected: FillProblem) {
    assert_eq!(refusal(more, fills).await, (fill.to_owned(), expected));
}

async fn refuses_a_name(fills: &[Fill], expected: FillProblem) {
    refuses("", fills, "ran", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_a_name;
    a_fill_naming_a_missing_trigger_is_refused(
        &[Fill { triggers: &["nowhere"], ..RAN }],
        FillProblem::MissingTrigger { trigger: "nowhere".into() });
    a_fill_naming_a_missing_table_is_refused(
        &[Fill { tables: &["nowhere"], ..RAN }],
        FillProblem::MissingTable { table: "nowhere".into() });
    a_trigger_named_twice_is_refused(
        &[RAN, Fill { tables: &["folder_notes"], ..RAN }],
        FillProblem::RepeatedTrigger { trigger: "ran_note".into() });
    a_table_named_twice_is_refused(
        &[RAN, Fill { triggers: &["ran_tag"], ..RAN }],
        FillProblem::RepeatedTable { table: "ran".into() });
    a_fill_of_a_table_of_covens_is_refused(
        &[Fill { tables: &["coven_files"], ..RAN }],
        FillProblem::CovenTable { table: "coven_files".into() });
    a_fill_of_a_synced_table_is_refused(
        &[Fill { tables: &["notes"], ..RAN }],
        FillProblem::SyncedTable { table: "notes".into() });
    a_fill_of_a_shared_trigger_is_refused(
        &[Fill { triggers: &["folder_stamp"], ..RAN }],
        FillProblem::SharedTrigger { trigger: "folder_stamp".into() });
}

/// A view over the tags, a trigger that writes it as a tag goes in, and the
/// view's own trigger, which writes the index.
const WRITTEN_THROUGH_A_VIEW: &str = "
CREATE VIEW added AS SELECT name FROM tags;
CREATE TRIGGER tag_added AFTER INSERT ON tags BEGIN INSERT INTO added VALUES(new.name); END;
CREATE TRIGGER added_in INSTEAD OF INSERT ON added
BEGIN INSERT INTO title_index VALUES(new.name, new.name); END";

/// The same, where the view's trigger reads the index.
const READ_THROUGH_A_VIEW: &str = "
CREATE VIEW added AS SELECT name FROM tags;
CREATE TRIGGER tag_added AFTER INSERT ON tags BEGIN INSERT INTO added VALUES(new.name); END;
CREATE TRIGGER added_in INSTEAD OF INSERT ON added
BEGIN INSERT INTO totals SELECT title, 1 FROM title_index; END";

#[tokio::test]
async fn a_fill_naming_a_trigger_on_a_view_is_refused() {
    const ADDED: Fill = Fill { triggers: &["added_in"], ..counted("DELETE FROM totals") };
    let expected = FillProblem::ViewTrigger { trigger: "added_in".into() };
    refuses(READ_THROUGH_A_VIEW, &[ADDED], "counted", expected).await;
}

async fn refuses_an_outside_trigger(more: &'static str, expected: FillProblem) {
    refuses(more, &[TITLES], "titles", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_an_outside_trigger;
    an_outside_trigger_that_writes_a_fills_table_is_refused(
        "CREATE TRIGGER extra AFTER DELETE ON folders BEGIN DELETE FROM title_index; END",
        FillProblem::TableWritten { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_reads_a_fills_table_in_its_when_is_refused(
        "CREATE TRIGGER extra AFTER UPDATE OF name ON folders
         WHEN EXISTS(SELECT 1 FROM title_index)
         BEGIN INSERT INTO ran(how) VALUES('x'); END",
        FillProblem::TableRead { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_reads_a_fills_table_through_a_view_is_refused(
        "CREATE VIEW indexed AS SELECT title FROM title_index;
         CREATE TRIGGER extra AFTER INSERT ON folders
         BEGIN INSERT INTO ran(how) SELECT title FROM indexed; END",
        FillProblem::TableRead { table: "title_index".into(), trigger: "extra".into() });
    an_outside_trigger_that_follows_a_fills_table_is_refused(
        "CREATE TRIGGER extra AFTER INSERT ON title_index BEGIN SELECT 1; END",
        FillProblem::TableFollowed { table: "title_index".into(), trigger: "extra".into() });
    a_views_trigger_that_writes_a_fills_table_is_refused(
        WRITTEN_THROUGH_A_VIEW,
        FillProblem::TableWritten { table: "title_index".into(), trigger: "added_in".into() });
    a_views_trigger_that_reads_a_fills_table_is_refused(
        READ_THROUGH_A_VIEW,
        FillProblem::TableRead { table: "title_index".into(), trigger: "added_in".into() });
}

async fn takes(more: &'static str) {
    let store = TestStore::new();
    builder(&store, more, &[TITLES]).open().await.unwrap().close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    takes;
    // Its `folder_stamp` reads the index, and no load runs a shared trigger.
    the_open_takes_a_fill_whose_table_a_shared_trigger_reads("");
    // SQLite reads the view to change it, and no load changes a view.
    the_open_takes_a_fill_that_a_view_with_a_trigger_of_its_own_reads(
        "CREATE VIEW indexed AS SELECT id, title FROM title_index;
         CREATE TRIGGER indexed_renamed INSTEAD OF UPDATE ON indexed
         BEGIN INSERT INTO totals VALUES(new.title, 1); END");
}

#[tokio::test]
async fn a_fill_whose_trigger_writes_outside_its_tables_is_refused() {
    let expected = FillProblem::TriggerWrites { trigger: "extra".into(), table: "ran".into() };
    refuses(
        "CREATE TRIGGER extra AFTER INSERT ON notes BEGIN INSERT INTO ran(how) VALUES('x'); END",
        &[Fill { triggers: &["extra"], ..counted("DELETE FROM totals") }],
        "counted",
        expected,
    )
    .await;
}

async fn refuses_sql(fills: &[Fill], expected: FillProblem) {
    refuses("", fills, "counted", expected).await;
}

coven_foundation::test_cases! {
    tokio::test;
    refuses_sql;
    sql_that_empties_a_table_outside_its_fill_is_refused(
        &[counted("DELETE FROM totals; DELETE FROM ran")],
        FillProblem::SqlWrites { table: "ran".into() });
    sql_that_updates_a_synced_table_is_refused(
        &[counted("UPDATE tags SET name=name")],
        FillProblem::SqlWrites { table: "tags".into() });
    // Only the trigger on `title_index`, which a load drops, would write
    // `initials`.
    sql_that_leaves_out_a_table_of_its_fill_is_refused(
        &[Fill {
            name: "counted",
            sql: "DELETE FROM title_index;
                  INSERT INTO title_index SELECT id, lower(title) FROM notes",
            ..TITLES
        }],
        FillProblem::TableUnwritten { table: "initials".into() });
    sql_that_reads_a_later_fills_table_is_refused(
        &[counted("INSERT INTO totals SELECT title, 1 FROM title_index"), TITLES],
        FillProblem::SqlReads { table: "title_index".into(), later: "titles".into() });
}

#[tokio::test]
async fn sql_that_does_not_prepare_is_refused() {
    let (_, problem) = refusal("", &[counted("SELECT * FROM nowhere")]).await;
    assert!(matches!(problem, FillProblem::Sql { .. }), "{problem:?}");
}

/// FTS5 reads the table it indexes in statements of its own.
#[tokio::test]
async fn the_open_refuses_an_index_over_a_later_fills_table() {
    const LINES: &str = "
    CREATE TABLE lines(id INTEGER NOT NULL PRIMARY KEY, words TEXT NOT NULL);
    CREATE VIEW shown_lines AS SELECT id, words FROM lines;
    CREATE VIRTUAL TABLE line_search USING fts5(words, content='shown_lines', content_rowid='id');
    CREATE TRIGGER line_in AFTER INSERT ON tags BEGIN INSERT INTO lines(words) VALUES(new.name); END";
    let index = Fill {
        name: "index",
        triggers: &[],
        tables: &["line_search"],
        sql: "INSERT INTO line_search(line_search) VALUES('rebuild')",
    };
    let lines = Fill {
        name: "lines",
        triggers: &["line_in"],
        tables: &["lines"],
        sql: "DELETE FROM lines; INSERT INTO lines(words) SELECT name FROM tags",
    };
    let (fill, problem) = refusal(LINES, &[index, lines]).await;
    assert_eq!(fill, "index");
    assert_eq!(problem, FillProblem::SqlReads { table: "lines".into(), later: "lines".into() });
    let store = TestStore::new();
    builder(&store, LINES, &[lines, index]).open().await.unwrap().close().await.unwrap();
}

/// A foreign key's action on a fill's table, from a synced table or from a
/// local one that a trigger deletes from, and coven's guard of a hidden rowid
/// that a column shadows, are no trigger of the app's that touches it.
#[tokio::test]
async fn the_open_takes_a_fill_whose_table_keys_and_guards_reach() {
    const HELD: &str = "
    CREATE TABLE held(id TEXT NOT NULL PRIMARY KEY REFERENCES notes(id) ON DELETE CASCADE,
        rowid INTEGER);
    CREATE TRIGGER held_in AFTER INSERT ON notes BEGIN INSERT INTO held(id) VALUES(new.id); END;
    CREATE TRIGGER held_more AFTER INSERT ON held BEGIN UPDATE held SET rowid=1; END;
    CREATE TRIGGER gone AFTER DELETE ON notes BEGIN INSERT INTO ran(how) VALUES('x'); END;
    CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE marked(id TEXT NOT NULL PRIMARY KEY REFERENCES marks(id) ON DELETE CASCADE);
    CREATE TRIGGER mark_in AFTER INSERT ON tags BEGIN INSERT INTO marked VALUES(new.id); END;
    CREATE TRIGGER unmark AFTER DELETE ON folders BEGIN DELETE FROM marks WHERE id=old.id; END";
    let held = Fill {
        name: "held",
        triggers: &["held_in", "held_more"],
        tables: &["held"],
        sql: "DELETE FROM held; INSERT INTO held(id) SELECT id FROM notes",
    };
    let marked = Fill {
        name: "marked",
        triggers: &["mark_in"],
        tables: &["marked"],
        sql: "DELETE FROM marked; INSERT INTO marked SELECT id FROM tags",
    };
    let store = TestStore::new();
    builder(&store, HELD, &[held, marked]).open().await.unwrap().close().await.unwrap();
}

/// A read-only open checks no fill, and records none as passed for the writable
/// open that follows it.
#[tokio::test]
async fn a_read_only_open_takes_fills_without_checking_them() {
    const WRONG: Fill = Fill { tables: &["nowhere"], ..RAN };
    let store = TestStore::new();
    store.checked_schema(tables(), SCHEMA).await.unwrap().close().await.unwrap();
    builder(&store, "", &[WRONG]).open_read_only().await.unwrap().close().await.unwrap();
    let schema = compiled(&[fingerprint(&[SCHEMA])]);
    let checked =
        || builder(&store, "", &[WRONG]).sync_functions(sync_functions()).compiled_schema(&schema);
    checked().open_read_only().await.unwrap().close().await.unwrap();
    assert!(matches!(
        checked().open().await,
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { .. })))
    ));
}

#[tokio::test]
async fn an_open_that_migrates_keeps_its_migrations_only_where_its_fills_pass() {
    const EXTRA: &str = "CREATE TABLE extra(id INTEGER NOT NULL PRIMARY KEY)";
    /// A trigger on a local table that reads a fill's table.
    const READS: &str = "CREATE TRIGGER reads AFTER INSERT ON extra
        WHEN EXISTS(SELECT 1 FROM title_index) BEGIN SELECT 1; END";
    let store = TestStore::new();
    builder(&store, "", &[]).open().await.unwrap().close().await.unwrap();
    let migrated = |versions: &[&'static str]| {
        let mut migrations = vec![Migration::addition(1, "notes", SCHEMA)];
        for (version, sql) in (2..).zip(versions) {
            migrations.push(Migration::addition(version, "more", sql));
        }
        store.builder(tables(), migrations).fill(TITLES)
    };
    let db = migrated(&[EXTRA]).open().await.unwrap();
    let kept = triggers(&db);
    db.close().await.unwrap();
    assert!(matches!(
        migrated(&[EXTRA, READS]).open().await,
        Err(OpenError::Database(DbError::Schema(SchemaError::Fill { .. })))
    ));
    // Nothing of the refused migration is there.
    let db = migrated(&[EXTRA]).open().await.unwrap();
    assert_eq!(triggers(&db), kept);
    db.close().await.unwrap();
}

/// The checks prepare changes of the tables that triggers follow, which are no
/// writes of the open that migrates.
#[tokio::test]
async fn an_open_that_migrates_runs_no_function_for_what_its_fill_checks_prepare() {
    let store = TestStore::new();
    builder(&store, "", &[]).open().await.unwrap().close().await.unwrap();
    let ran = Arc::new(Mutex::new(0));
    let runs = ran.clone();
    let migrations = vec![
        Migration::addition(1, "notes", SCHEMA),
        Migration::addition(2, "extra", "CREATE TABLE extra(id INTEGER NOT NULL PRIMARY KEY)"),
    ];
    let db = store
        .builder(tables(), migrations)
        .fill(TITLES)
        .before_commit(&["notes", "title_index"], move |_| {
            *runs.lock().unwrap() += 1;
            Ok(())
        })
        .open()
        .await
        .unwrap();
    assert_eq!(*ran.lock().unwrap(), 0);
    db.close().await.unwrap();
}
