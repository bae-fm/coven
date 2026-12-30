use crate::sqlite::tests::{app_connection, policy_connection};

/// The steps of reading which tables' rowids are hidden, while one batch of
/// app SQL creates `tables` tables, each with an index.
fn reading_steps(tables: usize) -> i64 {
    let directory = tempfile::tempdir().unwrap();
    let mut writer = app_connection(&directory.path().join("store.db"), "");
    let sql: String = (0..tables)
        .map(|i| {
            format!("CREATE TABLE t{i}(id TEXT PRIMARY KEY, v); CREATE INDEX t{i}_v ON t{i}(v);")
        })
        .collect();
    let steps = {
        writer.batch("BEGIN").unwrap();
        writer.with_profile(|writer| writer.app_batch(&sql)).unwrap();
        writer.batch("ROLLBACK").unwrap();
        // The connection keeps the read prepared, and SQLite adds each run's
        // steps to one count it keeps from the preparation on. So the reads
        // in the batch took the last profiled count minus the first.
        let counts: Vec<i64> = writer
            .profiled_statements()
            .iter()
            .filter(|statement| statement.sql.contains("pragma_table_list"))
            .map(|statement| i64::from(statement.vm_steps))
            .collect();
        counts.last().zip(counts.first()).map_or(0, |(last, first)| last - first)
    };
    steps
}

/// A table app SQL creates is checked once, not again after each later
/// statement: bae's schema of 173 tables spent half its open re-reading
/// every table after each one.
#[test]
fn creating_tables_reads_each_ones_rowid_once() {
    let (hundred, two_hundred) = (reading_steps(100), reading_steps(200));
    assert!(hundred > 0, "the batch must read rowids");
    assert!(two_hundred < 3 * hundred, "{hundred} steps for 100 tables, {two_hundred} for 200");
}

/// Creating or dropping a virtual table reads the rowids of its shadow
/// tables, one by one as its module creates or drops each, and of no other
/// table.
#[test]
fn a_virtual_table_reads_only_its_shadow_tables() {
    let directory = tempfile::tempdir().unwrap();
    let mut writer = app_connection(&directory.path().join("store.db"), "");
    let lists = {
        writer.batch("BEGIN").unwrap();
        writer
            .with_profile(|writer| {
                writer.app_batch("CREATE VIRTUAL TABLE v USING fts5(x); DROP TABLE v")
            })
            .unwrap();
        writer.batch("ROLLBACK").unwrap();
        // SQLite traces the pragma each table read lists tables with.
        writer
            .profiled_statements()
            .into_iter()
            .filter(|statement| statement.sql.starts_with("PRAGMA table_list"))
            .map(|statement| statement.sql)
            .collect::<Vec<_>>()
    };
    let shadows = ["config", "content", "data", "docsize", "idx"];
    let expected: Vec<String> =
        shadows.iter().map(|shadow| format!("PRAGMA table_list='v_{shadow}'")).collect();
    assert_eq!(lists, [expected.clone(), expected].concat());
}

/// How many guards of this name the connection has.
fn guards(writer: &crate::sqlite::StoreSql, name: &str) -> i64 {
    writer
        .query_row(
            "SELECT count(*) FROM temp.sqlite_schema WHERE type='trigger' AND name=?1",
            [name],
            |r| r.get(0),
        )
        .unwrap()
}

/// SQLite puts the schema cookie back as a change to the schema rolls back,
/// and a later change gives another schema the same number. So the guards
/// after it follow the tables the connection has, not those the rolled-back
/// change left under that number.
#[test]
fn a_rolled_back_change_leaves_no_tables_behind() {
    let directory = tempfile::tempdir().unwrap();
    // A database without coven's tables, whose triggers a rename parses again
    // with functions this connection lacks.
    let writer = policy_connection(&directory.path().join("store.db"), &[]);
    // SQLite refuses to add a column named `rowid`, so the table has it from
    // the start.
    writer.batch("CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER)").unwrap();
    // Each ALTER moves the cookie once, and the app statement after it has
    // the guards read the schema at that number.
    writer.batch("BEGIN").unwrap();
    writer.app_batch("ALTER TABLE a RENAME TO b; SELECT 1").unwrap();
    writer.batch("ROLLBACK").unwrap();
    writer.batch("BEGIN").unwrap();
    writer.app_batch("ALTER TABLE a ADD COLUMN added TEXT; SELECT 1").unwrap();
    assert_eq!(guards(&writer, "_coven_rowid_guard_main_a"), 1);
    writer.batch("ROLLBACK").unwrap();
}

/// A temporary table keeps its guard when a statement alters another table,
/// after which the guards read every table again.
#[test]
fn an_altered_table_leaves_a_temp_tables_guard() {
    let directory = tempfile::tempdir().unwrap();
    let writer = app_connection(
        &directory.path().join("store.db"),
        "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY)",
    );
    writer.batch("BEGIN").unwrap();
    writer.app_batch("CREATE TEMP TABLE t(id TEXT PRIMARY KEY, rowid INTEGER); SELECT 1").unwrap();
    assert_eq!(guards(&writer, "_coven_rowid_guard_temp_t"), 1);
    writer.app_batch("ALTER TABLE a ADD COLUMN added TEXT; SELECT 1").unwrap();
    assert_eq!(guards(&writer, "_coven_rowid_guard_temp_t"), 1);
    writer.batch("ROLLBACK").unwrap();
}

/// A connection that opens after another writer committed a change to the
/// schema, as another process does, lists the tables again: the listing its
/// database shares names an earlier cookie.
#[test]
fn a_connection_that_opens_after_a_commit_lists_the_tables_again() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let shared = std::sync::Arc::new(crate::sqlite::SharedTables::new());
    let open = || {
        crate::sqlite::StoreSql::open(
            &path,
            false,
            crate::app_policy::CovenPolicy::sharing(&[], &shared),
            &crate::SqliteSettings::default(),
            &|setup, policy| policy.register_functions(setup),
        )
        .unwrap()
    };
    let first = open();
    assert!(crate::sqlite::shared_main_tables(&shared, &first).unwrap().tables().is_empty());
    policy_connection(&path, &[])
        .batch("CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY, rowid INTEGER)")
        .unwrap();
    let later = open();
    assert_eq!(guards(&later, "_coven_rowid_guard_main_a"), 1);
    assert_eq!(crate::sqlite::shared_main_tables(&shared, &first).unwrap().tables().len(), 1);
}
