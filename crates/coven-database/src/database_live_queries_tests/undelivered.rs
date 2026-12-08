use crate::test_utils::{notes_migrations, notes_tables, LiveSql};
use crate::tests::{next_result, Gate, TestStore};
use crate::{DbError, LiveQuery};
use coven_foundation::clock::HANG_GUARD;
use std::sync::Arc;

/// A write that changes a live query counts it until the query's run returns
/// the new rows, and a query the write doesn't change is never counted: an
/// app's test that waits for every write to reach its screens waits on this
/// count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_query_counts_as_undelivered_until_its_run_returns() {
    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('a','Plan','')").unwrap());
    let gate = Gate::new();
    let reader = Arc::clone(&gate);
    let sql = "SELECT id FROM notes WHERE title = 'Plan' ORDER BY id";
    let mut plans: LiveQuery<_, DbError> = db.subscribe(LiveSql::of(sql, move |r| {
        reader.pass();
        r.get::<_, String>(0)
    }));
    let sql = "SELECT id FROM notes WHERE title = 'Other'";
    let mut others: LiveQuery<_, DbError> =
        db.subscribe(LiveSql::of(sql, |r| r.get::<_, String>(0)));
    assert_eq!(next_result(&mut plans).await.unwrap(), ["a"]);
    assert!(next_result(&mut others).await.unwrap().is_empty());
    // A query's first runs answer requests, which no write made.
    assert_eq!(db.undelivered_live_queries(), 0);

    let (entry, release) = gate.close();
    db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('b','Plan','')").unwrap());
    assert!(!others.is_marked_for_rerun());
    assert_eq!(db.undelivered_live_queries(), 1);
    let task = tokio::spawn(async move {
        let ids = next_result(&mut plans).await.unwrap();
        (plans, ids)
    });
    entry.recv_timeout(HANG_GUARD).unwrap();
    // The run reads the new rows, and hasn't returned them yet.
    assert_eq!(db.undelivered_live_queries(), 1);
    // A write while the run reads makes rows the run's snapshot lacks.
    db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('c','Plan','')").unwrap());
    release.send(()).unwrap();
    let (mut plans, ids) = task.await.unwrap();
    assert_eq!(ids, ["a", "b"]);
    assert_eq!(db.undelivered_live_queries(), 1);
    assert_eq!(next_result(&mut plans).await.unwrap(), ["a", "b", "c"]);
    assert_eq!(db.undelivered_live_queries(), 0);

    // A dropped query delivers nothing more, so it counts no more.
    db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('d','Plan','')").unwrap());
    assert_eq!(db.undelivered_live_queries(), 1);
    drop(plans);
    assert_eq!(db.undelivered_live_queries(), 0);
    db.close().await.unwrap();
}
