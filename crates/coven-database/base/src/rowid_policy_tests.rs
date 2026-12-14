use crate::sqlite::tests::app_connection;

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
