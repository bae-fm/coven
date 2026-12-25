use coven_database_base::app_policy::CovenPolicy;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, RowIdentity, SqliteSettings, SyncedTable};
use coven_foundation::clock::SystemClock;
use coven_foundation::progress::ProgressReport;
use std::path::Path;
use std::sync::Arc;

use super::{prepare_internal_schema, rebuild, require_built};
use crate::{Determinism, SqlFunctions};

/// The SQLite library the store records as the one that built its indexes.
fn recorded_library_in(connection: &StoreSql) -> Vec<i64> {
    connection
        .query(
            "SELECT version FROM _coven_sql_versions WHERE kind='library' AND name='sqlite'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// A new database records the SQLite that creates its tables, in the same
/// transaction: its indexes are all built by that SQLite, so its first
/// open has nothing to rebuild.
#[test]
fn a_new_database_records_the_sqlite_that_created_it() {
    let directory = tempfile::tempdir().unwrap();
    let mut connection = StoreSql::open(
        &directory.path().join("new.db"),
        false,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&crate::SqlFunctions::default(), None),
    )
    .unwrap();
    let connection = &mut connection;
    crate::sql::sql_versions::prepare_internal_schema(connection).unwrap();
    assert_eq!(recorded_library_in(connection), [i64::from(sqlive::rusqlite::version_number())]);
}

fn notes() -> Vec<SyncedTable> {
    vec![SyncedTable::new("notes", RowIdentity::SharedKey)]
}

/// `ordered` at version 1 sorts text backwards; version 2 sorts it forwards.
fn ordered(version: u32) -> SqlFunctions {
    SqlFunctions::default().collation("ordered", version, move |left: &str, right: &str| {
        match version {
            1 => right.cmp(left),
            _ => left.cmp(right),
        }
    })
}

/// `fold` at version 1 lowercases; version 2 uppercases. `regexp` at
/// version 1 matches a prefix; version 2 matches anywhere.
fn folding(version: u32) -> SqlFunctions {
    let determinism = Determinism::Deterministic { version };
    SqlFunctions::default()
        .scalar("fold", 1, determinism, move |arguments| {
            let text = arguments.get::<String>(0)?;
            Ok(match version {
                1 => text.to_lowercase(),
                _ => text.to_uppercase(),
            })
        })
        .scalar("regexp", 2, determinism, move |arguments| {
            let pattern = arguments.get::<String>(0)?;
            let text = arguments.get::<String>(1)?;
            Ok(match version {
                1 => text.starts_with(pattern.as_str()),
                _ => text.contains(pattern.as_str()),
            })
        })
}

/// A connection to the database at `path` with coven's setup and `functions`.
fn connect(path: &Path, read_only: bool, functions: &SqlFunctions) -> StoreSql {
    StoreSql::open(
        path,
        read_only,
        CovenPolicy::new(&[]),
        &SqliteSettings::default(),
        &crate::sql::connection_setup::setup(functions, None),
    )
    .unwrap()
}

/// A writable open's part before the app's migrations: coven's tables, then
/// the rebuild the registered versions of `functions` take.
fn open(path: &Path, functions: &SqlFunctions) -> Result<StoreSql, DbError> {
    let mut sql = connect(path, false, functions);
    prepare_internal_schema(&mut sql).unwrap();
    let mut progress = ProgressReport::unwatched(Arc::new(SystemClock));
    sql.with_profile(|sql| rebuild(sql, &notes(), &functions.versions(), &mut progress))?;
    Ok(sql)
}

/// The first open of a database, whose migration then creates the synced
/// notes and `schema`: a device-local table, or an index on the notes, which
/// only that migration may add.
fn create(path: &Path, schema: &str, functions: &SqlFunctions) -> StoreSql {
    crate::test_support::copy_coven_tables(path);
    let mut sql = open(path, functions).unwrap();
    sql.transaction(|db| {
        db.app_batch("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)")?;
        Ok::<_, DbError>(db.app_batch(schema)?)
    })
    .unwrap();
    sql
}

/// Run `statements` in one transaction of `sql`.
fn run(sql: &mut StoreSql, statements: &str) {
    sql.transaction(|db| Ok::<_, DbError>(db.app_batch(statements)?)).unwrap();
}

/// The REINDEX statements the connection ran as it opened.
fn reindexed(sql: &StoreSql) -> Vec<String> {
    sql.profiled_statements()
        .into_iter()
        .map(|statement| statement.sql)
        .filter(|sql| sql.starts_with("REINDEX"))
        .collect()
}

fn rows(connection: &StoreSql, sql: &str) -> Vec<String> {
    connection.query(sql, [], |row| row.get(0)).unwrap()
}

fn plan(connection: &StoreSql, sql: &str) -> String {
    connection
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get::<_, String>(3))
        .unwrap()
        .join("; ")
}

fn integrity(connection: &StoreSql) -> Vec<String> {
    rows(connection, "PRAGMA integrity_check")
}

const ORDERED_WORDS: &str = "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY); CREATE INDEX words_ordered ON words(word COLLATE ordered)";

const AFTER_B: &str =
    "SELECT word FROM words WHERE word > 'b' COLLATE ordered ORDER BY word COLLATE ordered";

fn ordered_words(path: &Path) {
    let mut sql = create(path, ORDERED_WORDS, &ordered(1));
    run(&mut sql, "INSERT INTO words VALUES ('apples'),('bananas'),('cherries'),('dates')");
}

/// Ana's app changes the order it calls `ordered` and registers version 2.
/// Opening rebuilds the index in that order before anything reads it, so
/// the writer finds the rows the new order puts after "b".
#[test]
fn a_new_collation_version_rebuilds_its_indexes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    ordered_words(&path);

    let sql = open(&path, &ordered(2)).unwrap();
    assert_eq!(reindexed(&sql), ["REINDEX \"ordered\""]);
    assert!(plan(&sql, AFTER_B).contains("INDEX words_ordered"));
    assert_eq!(rows(&sql, AFTER_B), ["bananas", "cherries", "dates"]);
    assert_eq!(integrity(&sql), ["ok"]);
    drop(sql);
    // A reader opened after it finds the same rows.
    let reader = connect(&path, true, &ordered(2));
    assert_eq!(rows(&reader, AFTER_B), ["bananas", "cherries", "dates"]);
    drop(reader);

    // The new version is recorded: the next open rebuilds nothing.
    assert!(reindexed(&open(&path, &ordered(2)).unwrap()).is_empty());
}

/// The version alone decides: an order changed under the same version is
/// not rebuilt, and SQLite finds the index out of order.
#[test]
fn an_unchanged_version_rebuilds_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    ordered_words(&path);
    assert!(reindexed(&open(&path, &ordered(1)).unwrap()).is_empty());

    let forwards_at_one =
        SqlFunctions::default().collation("ordered", 1, |left: &str, right: &str| left.cmp(right));
    let sql = open(&path, &forwards_at_one).unwrap();
    assert!(reindexed(&sql).is_empty());
    assert_ne!(rows(&sql, AFTER_B), ["bananas", "cherries", "dates"]);
    assert_ne!(integrity(&sql), ["ok"]);
}

const FOLDED_WORDS: &str = "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY); CREATE UNIQUE INDEX words_folded ON words(fold(word)); CREATE INDEX words_matching ON words(word) WHERE word REGEXP 'an'; CREATE INDEX words_plain ON words(word, length(word))";

const FOLDED_APPLES: &str = "SELECT word FROM words WHERE fold(word) = fold('Apples')";

/// A new version of `fold` and of `regexp` rebuilds the index on `fold`,
/// which is unique but on a device-local table, and the partial index whose
/// condition calls `regexp` through its operator, and not the index that
/// calls neither.
#[test]
fn a_new_function_version_rebuilds_exactly_the_indexes_that_call_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let mut sql = create(&path, FOLDED_WORDS, &folding(1));
    run(&mut sql, "INSERT INTO words VALUES ('apples'),('bananas'),('cherries')");
    drop(sql);

    let sql = open(&path, &folding(2)).unwrap();
    let mut rebuilt = reindexed(&sql);
    rebuilt.sort();
    assert_eq!(rebuilt, ["REINDEX main.\"words_folded\"", "REINDEX main.\"words_matching\""]);
    assert!(plan(&sql, FOLDED_APPLES).contains("INDEX words_folded"));
    assert_eq!(rows(&sql, FOLDED_APPLES), ["apples"]);
    // Version 2 matches "an" anywhere: "bananas" now, not "apples".
    let matching = "SELECT word FROM words INDEXED BY words_matching WHERE word REGEXP 'an'";
    assert_eq!(rows(&sql, matching), ["bananas"]);
    assert_eq!(integrity(&sql), ["ok"]);
}

/// A CHECK and a synced table's unique index decide which rows every
/// device keeps, and a generated column keeps what it computed, so a
/// version they use can't change: the open refuses it and changes nothing,
/// and the old version still opens. Each schema is its own test.
fn a_version_the_schema_uses_cannot_change(
    schema: &str,
    functions: fn(u32) -> SqlFunctions,
    name: &str,
    table: &str,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    drop(create(&path, schema, &functions(1)));
    match open(&path, &functions(2)) {
        Err(DbError::VersionChangeRefused { name: refused, table: refused_table }) => {
            assert_eq!((refused.as_str(), refused_table.as_str()), (name, table))
        }
        error => panic!("expected VersionChangeRefused, received {:?}", error.err()),
    }
    let sql = open(&path, &functions(1)).unwrap();
    assert!(reindexed(&sql).is_empty());
}

#[test]
fn a_version_a_check_calls_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY CHECK (fold(word) <> 'banned'))",
        folding,
        "fold",
        "words",
    );
}

#[test]
fn a_version_a_generated_column_calls_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY, folded TEXT AS (fold(word)) STORED)",
        folding,
        "fold",
        "words",
    );
}

#[test]
fn a_regexp_a_check_calls_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY, CHECK (word REGEXP '[a-z]'))",
        folding,
        "regexp",
        "words",
    );
}

#[test]
fn a_collation_a_primary_key_and_check_use_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY COLLATE ordered, CHECK (word <> 'banned'))",
        ordered,
        "ordered",
        "words",
    );
}

#[test]
fn a_collation_a_check_applies_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY, CHECK (word >= 'a' COLLATE ordered))",
        ordered,
        "ordered",
        "words",
    );
}

#[test]
fn a_version_a_unique_index_calls_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE UNIQUE INDEX notes_folded ON notes(fold(title))",
        folding,
        "fold",
        "notes",
    );
}

#[test]
fn a_collation_a_partial_unique_index_applies_cannot_change() {
    a_version_the_schema_uses_cannot_change(
        "CREATE UNIQUE INDEX notes_titled ON notes(id) WHERE title > 'm' COLLATE ordered",
        ordered,
        "ordered",
        "notes",
    );
}

/// A read-only connection, such as a widget's, can't rebuild indexes, so it
/// refuses ones built with another version until a writable open rebuilds
/// them.
#[test]
fn a_read_only_open_refuses_indexes_built_with_another_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    ordered_words(&path);
    let read_only = |version: u32| {
        let functions = ordered(version);
        let sql = connect(&path, true, &functions);
        require_built(&sql, &functions.versions()).map(|()| sql)
    };
    match read_only(2) {
        Err(DbError::VersionNotRebuilt { name, built, registered }) => {
            assert_eq!((name.as_str(), built, registered), ("ordered", 1, 2))
        }
        error => panic!("expected VersionNotRebuilt, received {:?}", error.err()),
    }
    read_only(1).unwrap();

    drop(open(&path, &ordered(2)).unwrap());
    let reading = read_only(2).unwrap();
    assert_eq!(rows(&reading, AFTER_B), ["bananas", "cherries", "dates"]);
}

/// Rebuilding a unique index in a new order that makes two of its values
/// equal fails with SQLite's constraint error, and the whole rebuild rolls
/// back: the old version still opens.
#[test]
fn a_rebuild_a_unique_index_refuses_changes_nothing() {
    const TAGS: &str = "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY UNIQUE COLLATE ordered)";
    let caseless = SqlFunctions::default().collation("ordered", 2, |left: &str, right: &str| {
        left.to_lowercase().cmp(&right.to_lowercase())
    });
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let mut sql = create(&path, TAGS, &ordered(1));
    run(&mut sql, "INSERT INTO words VALUES ('rock'),('Rock')");
    drop(sql);
    match open(&path, &caseless) {
        Err(DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(failure, _))) => {
            assert_eq!(failure.code, sqlive::rusqlite::ErrorCode::ConstraintViolation)
        }
        error => panic!("expected the unique index to refuse, received {:?}", error.err()),
    }
    assert!(reindexed(&open(&path, &ordered(1)).unwrap()).is_empty());
}

const SCORED_WORDS: &str = "CREATE TABLE words(word TEXT NOT NULL PRIMARY KEY, score REAL NOT NULL, shown TEXT AS (CAST(score AS TEXT)) VIRTUAL, kept TEXT AS (CAST(score AS TEXT)) STORED);
     CREATE INDEX words_score_text ON words(CAST(score AS TEXT));
     CREATE INDEX words_shown ON words(shown);
     CREATE INDEX words_kept ON words(kept);
     CREATE INDEX words_scored ON words(word) WHERE CAST(score AS TEXT) > '0';
     CREATE INDEX words_plain ON words(word, score)";

/// Ana's app indexes each score as text. SQLite 3.53 writes a third as
/// `0.33333333333333332` where 3.52 wrote `0.333333333333333`, so an index
/// an older SQLite built can disagree with the table. Once the store records
/// an older SQLite, the next writable open rebuilds every expression index,
/// coven's own included, and no other: not an index on a stored column,
/// nor one whose condition alone is an expression. It records this
/// SQLite's version, so the open after that rebuilds nothing.
#[test]
fn a_new_sqlite_version_rebuilds_every_expression_index() {
    let library = i64::from(sqlive::rusqlite::version_number());
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let mut sql = create(&path, SCORED_WORDS, &SqlFunctions::default());
    assert_eq!(recorded_library_in(&sql), [library]);
    run(&mut sql, "INSERT INTO words(word,score) VALUES ('apples',1.0/3),('bananas',2.5)");
    super::record_library_version(&sql, 3052000);
    drop(sql);

    let sql = open(&path, &SqlFunctions::default()).unwrap();
    assert_eq!(
        reindexed(&sql),
        [
            "REINDEX main.\"_coven_pending_files\"",
            "REINDEX main.\"_coven_write_identity\"",
            "REINDEX main.\"words_score_text\"",
            "REINDEX main.\"words_shown\"",
        ]
    );
    assert_eq!(recorded_library_in(&sql), [library]);
    let third = "SELECT word FROM words INDEXED BY words_score_text WHERE CAST(score AS TEXT) = '0.33333333333333332'";
    assert_eq!(rows(&sql, third), ["apples"]);
    assert_eq!(integrity(&sql), ["ok"]);
    drop(sql);

    assert!(reindexed(&open(&path, &SqlFunctions::default()).unwrap()).is_empty());
}
