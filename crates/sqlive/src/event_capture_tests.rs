use super::*;
use crate::test_database::{captured, TestDatabase, TestError, FAMILY};
use crate::HandleFailure;
use std::convert::Infallible;

/// A database of `SCHEMA` that records each operation of a write on `parent`
/// and `child`, with every column's value before and after it.
fn family() -> TestDatabase {
    captured(FAMILY, &["parent", "child"])
}

fn summary(events: &[Operation]) -> Vec<(&str, Action)> {
    events.iter().map(|event| (event.table.as_str(), event.action)).collect()
}

/// The capture records every operation on a captured table in order: a
/// statement's own rows and the foreign-key actions they cause. The capture
/// leaves out the `log` row the trigger inserts, since `log` isn't
/// captured.
#[test]
fn operations_keep_their_order() {
    let db = family();
    db.write("INSERT INTO parent VALUES('p'); INSERT INTO child VALUES('c','p')").unwrap();
    let events = db.host(|c| {
        let mut transaction = WriteTransaction::begin(c, false).unwrap();
        let capture = EventCapture::begin(&mut transaction).unwrap();
        transaction
            .within(|db| {
                db.batch("UPDATE child SET id='d' WHERE id='c'; DELETE FROM parent WHERE id='p'")
            })
            .unwrap();
        capture.events()
    });
    assert_eq!(
        summary(&events),
        [
            ("child", Action::SQLITE_UPDATE),
            ("parent", Action::SQLITE_DELETE),
            ("child", Action::SQLITE_DELETE),
        ]
    );
    let text = |s: &str| Some(SqlValue::from(rusqlite::types::ValueRef::Text(s.as_bytes())));
    assert_eq!(events[0].old, [text("c"), text("p")]);
    assert_eq!(events[0].new, [text("d"), text("p")]);
    assert!(events[1].new.is_empty());
    assert_eq!(events[2].old, [text("d"), text("p")]);
    // Removing the hook leaves later statements unobserved.
    db.host(|c| {
        let mut transaction = WriteTransaction::begin(c, false).unwrap();
        let capture = EventCapture::begin(&mut transaction).unwrap();
        transaction.stop_observing_operations().unwrap();
        transaction.within(|db| db.batch("DELETE FROM parent")).unwrap();
        assert!(capture.events().is_empty());
    });
    db.close();
}

/// The capture copies only a captured table's rows into the write's
/// operations.
#[test]
fn an_uncaptured_tables_rows_are_not_copied() {
    let db = family();
    let events = db.host(|c| {
        let mut transaction = WriteTransaction::begin(c, false).unwrap();
        let capture = EventCapture::begin(&mut transaction).unwrap();
        transaction
            .within(|db| {
                db.batch("INSERT INTO parent VALUES('p'); INSERT INTO log(note) VALUES('a'),('b')")
            })
            .unwrap();
        capture.events()
    });
    assert_eq!(summary(&events), [("parent", Action::SQLITE_INSERT)]);
    db.close();
}

/// A read of a pre-update value: a virtual generated column keeps none, and
/// SQLite answers `SQLITE_RANGE` for it; any other failure is a failed read,
/// never a missing value.
#[test]
fn only_a_virtual_generated_column_reads_as_absent() {
    let column_value =
        crate::connection::pre_update_changes::column_value::<HandleFailure, Infallible>;
    let failure = |code| Err(rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None));
    assert_eq!(column_value(failure(rusqlite::ffi::SQLITE_RANGE)).unwrap(), None);
    assert!(column_value(failure(rusqlite::ffi::SQLITE_MISUSE)).is_err());
    assert!(column_value(failure(rusqlite::ffi::SQLITE_NOMEM)).is_err());
    let value = rusqlite::types::ValueRef::Integer(7);
    assert_eq!(column_value(Ok(value)).unwrap(), Some(value));
}

/// An update of a row with generated columns: the virtual one reads as
/// absent before and after, the stored one with its values.
#[test]
fn a_virtual_generated_column_is_recorded_absent() {
    const GENERATED: &str = "CREATE TABLE parent(id TEXT NOT NULL PRIMARY KEY, n INTEGER,
        doubled INTEGER GENERATED ALWAYS AS (n*2) VIRTUAL,
        tripled INTEGER GENERATED ALWAYS AS (n*3) STORED);";
    let db = captured(GENERATED, &["parent"]);
    db.write("INSERT INTO parent(id,n) VALUES('p',1)").unwrap();
    let events = db.host(|c| {
        let mut transaction = WriteTransaction::begin(c, false).unwrap();
        let capture = EventCapture::begin(&mut transaction).unwrap();
        transaction.within(|db| db.batch("UPDATE parent SET n=2")).unwrap();
        capture.events()
    });
    let integer = |n| Some(SqlValue::from(rusqlite::types::ValueRef::Integer(n)));
    let text = |s: &str| Some(SqlValue::from(rusqlite::types::ValueRef::Text(s.as_bytes())));
    assert_eq!(events[0].old, [text("p"), integer(1), None, integer(3)]);
    assert_eq!(events[0].new, [text("p"), integer(2), None, integer(6)]);
    db.close();
}

/// A hook that fails, as a read of the row it observes can, fails the
/// transaction with that failure: nothing it missed commits.
#[test]
fn a_failing_hook_rolls_its_transaction_back() {
    let db = family();
    db.host(|c| {
        let mut transaction = WriteTransaction::begin(c, false).unwrap();
        transaction
            .observe_operations(|_, _, _, _| {
                Err(crate::Error::Invariant { what: "the row's old value could be read" })
            })
            .unwrap();
        transaction.within(|db| db.batch("INSERT INTO parent VALUES('p')")).unwrap();
        let committed =
            transaction.commit(Ok::<_, TestError>(((), crate::net_changes::Captured::default())));
        assert!(matches!(committed, Err(crate::Error::Invariant { .. })), "{committed:?}");
    });
    assert_eq!(db.value::<i64>("SELECT count(*) FROM parent"), 0);
    db.close();
}
