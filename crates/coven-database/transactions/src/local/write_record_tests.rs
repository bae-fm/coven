use super::*;
use crate::test_support::{local_write, AppStore};
use coven_database_base::{DbError, RowIdentity, SyncedTable};
use std::collections::BTreeMap;
use coven_merge::Timestamp;
use std::time::UNIX_EPOCH;

#[test]
fn exhausted_write_numbers_return_an_error_before_timestamp_exhaustion() {
    let store = AppStore::open(
        vec![SyncedTable::new("notes", RowIdentity::SharedKey)],
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)",
    );
    store.in_write(|db, call, _| {
        let device = DeviceId(41);
        // Starting at timestamp zero permits one more timestamp than the
        // positive write-number representation has identities.
        let latest = Timestamp::new(Timestamp::MAX_MILLISECONDS, u16::MAX - 1, device).unwrap();
        let timestamp = coven_format::merge_fields::encode_timestamp(&latest).unwrap();
        coven_database_domains::merge::write_commit::record_write(
            db,
            &timestamp,
            u64::MAX,
            0,
            None,
        );
        let error = changed(db, call, device, UNIX_EPOCH, BTreeMap::new()).unwrap_err();
        assert!(matches!(error, DbError::WriteNumberExhausted));
    });
}

/// Finding the rows a write moves reads only rows that were shown before
/// it: an inserted row's shown values are read once, for its change, and
/// its generation and stored audiences once.
#[test]
fn an_inserted_row_is_read_once() {
    let store = AppStore::open(
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,
             parent TEXT NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    );
    local_write(&store, |files| {
        files.execute("INSERT INTO parents VALUES('p')", [])?;
        for i in 0..20 {
            files.execute("INSERT INTO children VALUES(?1,'p')", [format!("c{i}")])?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    let statements = store.on_writer(|writer, _| writer.profiled_statements());
    let reads = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT \"id\",\"parent\" FROM main.\"children\""))
        .count();
    assert_eq!(reads, 20);
    // Its stored generations are read once too, by the merge store that its
    // operations, its record and its merge share.
    let generations = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT r.id,r.generation,w.id,w.timestamp,w.number,w.read_through,w.slot FROM _coven_rows r"))
        .count();
    assert_eq!(generations, 21);
    // And the audiences its keys are stored in, once for every key the write
    // changed together, for the merge's views before and after the write, and
    // by no key's own statement.
    let audiences = statements
        .iter()
        .filter(|s| {
            s.sql.starts_with("WITH k(t,k) AS (VALUES (?,?)")
                && s.sql.contains("FROM k CROSS JOIN _coven_rows r")
        })
        .count();
    assert_eq!(audiences, 1);
    let one_key_at_a_time = statements
        .iter()
        .filter(|s| s.sql.starts_with("SELECT DISTINCT table_name,key,audience FROM _coven_rows"))
        .count();
    assert_eq!(one_key_at_a_time, 0);
}

/// A write's rows are recorded on statements SQLite prepares once a write,
/// not once a row: binding each row's table, key and audience to coven's
/// cached reads of its stored generations and losses never makes SQLite
/// parse and plan them again, so a write of twenty rows prepares its
/// statements again exactly as often as one of five.
#[test]
fn recording_a_writes_rows_prepares_no_statement_again_per_row() {
    let store = AppStore::open(
        vec![SyncedTable::new("parents", RowIdentity::SharedKey)],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY)",
    );
    let mut prepared_again = Vec::new();
    for rows in [0..1, 1..6, 6..26] {
        local_write(&store, |files| {
            for i in rows {
                files.execute("INSERT INTO parents VALUES(?1)", [format!("p{i}")])?;
            }
            Ok::<_, DbError>(())
        })
        .unwrap();
        prepared_again.push(reprepares(&store.on_writer(|writer, _| writer.profiled_statements())));
    }
    assert_eq!(prepared_again[2], prepared_again[1]);
}

/// How many times SQLite prepared each statement again during one write.
fn reprepares(statements: &[sqlive::ProfiledStatement]) -> BTreeMap<String, i32> {
    let mut first = BTreeMap::new();
    let mut again = BTreeMap::new();
    for statement in statements {
        let at = *first.entry(statement.sql.clone()).or_insert(statement.reprepares);
        if statement.reprepares > at {
            again.insert(statement.sql.clone(), statement.reprepares - at);
        }
    }
    again
}
