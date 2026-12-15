use crate::sql::connection_setup::tests::coven_tables;
use sqlive::rusqlite::{params, params_from_iter, types::Value};

/// The steps of SQLite's plan for `sql` over coven's tables.
fn plan(sql: &str, params: impl sqlive::rusqlite::Params) -> Vec<String> {
    let directory = tempfile::tempdir().unwrap();
    let db = coven_tables(&directory.path().join("store.db"));
    db.query(&format!("EXPLAIN QUERY PLAN {sql}"), params, |r| r.get::<_, String>(3)).unwrap()
}

/// Finding the newest write a write had read walks the writes from the
/// newest down, and sorts none, so a restore applying its 5,000th slot reads
/// one write rather than 5,000 (§21.2).
#[test]
fn the_newest_write_read_is_found_from_the_newest_down() {
    let number = [0u8; 8];
    let plan = plan(
        &super::newest_read(),
        params![number.as_slice(), number.as_slice(), number.as_slice()],
    );
    assert_eq!(plan, ["SCAN _coven_writes USING INDEX sqlite_autoindex__coven_writes_1"]);
}

/// A write's keys are looked up one by one in the key index, however many
/// keys the statement holds and however many rows the store has: the
/// planner left to order the join scans every merge row instead.
#[test]
fn reading_a_writes_keys_searches_the_key_index_and_scans_no_merge_rows() {
    let plan = plan(
        &super::key_rows_sql(super::KEY_CHUNK),
        params_from_iter(vec![Value::Null; 2 * super::KEY_CHUNK]),
    );
    assert!(plan.iter().any(|step| step.starts_with("SEARCH r USING COVERING INDEX")), "{plan:?}");
    assert!(!plan.iter().any(|step| step.starts_with("SCAN r")), "{plan:?}");
}
