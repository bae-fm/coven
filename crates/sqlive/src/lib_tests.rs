//! What a live query's runs and marks do as its runs fail and commits land.

use crate::test_database::{
    next, next_result, no_values, HeardBugs, PauseAt, QueryError, TestDatabase,
};
use crate::{Handle, HandleFailure, LiveQuery, ReconfigurableLiveQuery};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A run that fails before it records a read names nothing whose change
/// would undo its failure, so the next commit runs it again.
#[tokio::test]
async fn a_live_query_whose_reader_did_not_open_runs_after_the_next_commit() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows("SELECT id FROM items", no_values(), |r| r.get::<_, i64>(0));
    // No reader is open yet, and the setup of one that opens now fails.
    db.refuse_new_connections(true);
    assert!(next_result(&mut query).await.is_err());
    db.refuse_new_connections(false);
    db.commit("INSERT INTO items VALUES (1)");
    assert!(query.is_marked_for_rerun());
    assert_eq!(next(&mut query).await, [1]);
    db.close();
}

#[tokio::test]
async fn a_live_query_whose_read_did_not_begin_runs_after_the_next_commit() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows("SELECT id FROM items", no_values(), |r| r.get::<_, i64>(0));
    let on_readers = |sql| {
        db.with_database(|database| database.each_reader(|reader| reader.batch(sql).unwrap()))
    };
    // A reader already in a transaction refuses the run's own.
    on_readers("BEGIN");
    assert!(next_result(&mut query).await.is_err());
    on_readers("ROLLBACK");
    db.commit("INSERT INTO items VALUES (1)");
    assert!(query.is_marked_for_rerun());
    assert_eq!(next(&mut query).await, [1]);
    db.close();
}

/// A commit that lands while such a run fails runs the query again, with no
/// later commit.
#[test]
fn a_commit_during_a_run_that_fails_before_reading_runs_the_query_again() {
    let bugs = Arc::<HeardBugs>::default();
    let handle = Handle::<HandleFailure>::new(bugs.clone(), Vec::new());
    let writes = handle.clone();
    let mut query = LiveQuery::new(ReconfigurableLiveQuery::new(
        (),
        Arc::new(move |(), _| {
            let judged = writes.judge(Vec::new(), None, &mut |_| unreachable!()).unwrap();
            writes.commit(judged, None);
            Err::<(), _>(QueryError(crate::Error::Closed))
        }),
        QueryError,
        &handle,
        bugs,
    ));
    assert!(query.run_changed().unwrap().is_err());
    assert!(query.is_marked_for_rerun());
}

/// A table of ids, and a query of them that has answered.
fn answered_ids(sql: &str) -> (TestDatabase, LiveQuery<Vec<i64>, QueryError>) {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let mut query = db.subscribe_rows(sql, no_values(), |r| r.get::<_, i64>(0));
    query.run_changed().unwrap().unwrap();
    (db, query)
}

/// A write marks the query it changes before its call returns, and another
/// thread reads the mark while the query has yet to run.
#[test]
fn a_write_sets_the_mark_of_a_query_it_changes_before_it_returns() {
    let (db, query) = answered_ids("SELECT id FROM items");
    let mark = query.mark();
    assert!(!mark.is_set());
    db.commit("INSERT INTO items VALUES (1)");
    std::thread::spawn(move || assert!(mark.is_set())).join().unwrap();
    db.close();
}

#[test]
fn a_write_leaves_the_mark_of_a_query_it_does_not_change_unset() {
    let (db, query) = answered_ids("SELECT id FROM items WHERE id = 1");
    let mark = query.mark();
    db.commit("INSERT INTO items VALUES (2)");
    assert!(!mark.is_set());
    db.close();
}

/// A commit made while a run reads is judged as the read ends.
#[test]
fn a_commit_during_a_run_sets_the_mark_by_its_return_and_the_next_run_clears_it() {
    let db = TestDatabase::open("CREATE TABLE items (id INTEGER PRIMARY KEY)");
    let (mut query, entered, release) = db.subscribe_paused(
        "SELECT id FROM items",
        no_values(),
        |r| r.get::<_, i64>(0),
        PauseAt::AfterSql,
    );
    let mark = query.mark();
    let run = std::thread::spawn(move || {
        query.run_changed().unwrap().unwrap();
        query
    });
    entered.blocking_recv().unwrap();
    db.commit("INSERT INTO items VALUES (1)");
    assert!(!mark.is_set());
    release.send(()).unwrap();
    let mut query = run.join().unwrap();
    assert!(mark.is_set());
    query.run_changed().unwrap().unwrap();
    assert!(!mark.is_set());
    db.close();
}

/// A `changed` future keeps the query's subscription after the query drops.
#[test]
fn a_query_mark_reads_unset_after_its_query_drops() {
    let (db, query) = answered_ids("SELECT id FROM items");
    let mark = query.mark();
    let changed = query.changed();
    db.commit("INSERT INTO items VALUES (1)");
    assert!(mark.is_set());
    drop(query);
    assert!(!mark.is_set());
    #[cfg(debug_assertions)]
    assert_eq!(db.handle().undelivered_live_queries(), 0);
    drop(changed);
    db.close();
}

#[test]
fn a_comparison_panic_ends_a_blocking_live_query() {
    #[derive(Clone)]
    struct Value;

    impl PartialEq for Value {
        fn eq(&self, _other: &Self) -> bool {
            panic!("comparing live results failed")
        }
    }

    let bugs = Arc::<HeardBugs>::default();
    let handle = Handle::<HandleFailure>::new(bugs.clone(), Vec::new());
    let mut query = LiveQuery::new(ReconfigurableLiveQuery::new(
        (),
        Arc::new(|(), commits| {
            commits.finish(vec![crate::TableRead::new(
                "items".into(),
                BTreeSet::new(),
                crate::RowScope::All,
                false,
            )]);
            Ok(Value)
        }),
        QueryError,
        &handle,
        bugs,
    ));
    assert!(matches!(query.next_blocking(), Some(Ok(Value))));
    let changes =
        vec![crate::RowChange { table: "items".into(), column: String::new(), rows: None }];
    let judged = handle.judge(changes, None, &mut |_| panic!("the query has no lookup")).unwrap();
    handle.commit(judged, None);

    assert!(matches!(query.next_blocking(), Some(Err(QueryError(crate::Error::Bug(_))))));
    assert!(query.next_blocking().is_none());
    #[cfg(debug_assertions)]
    assert_eq!(handle.undelivered_live_queries(), 0);
}
