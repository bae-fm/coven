use crate::LiveResult;
use crate::{
    test_support::TestStore,
    test_utils::{notes_migrations, notes_tables},
};
use coven_database_base::DbError;

#[tokio::test]
async fn a_panic_comparing_live_results_ends_the_query() {
    #[derive(Clone)]
    struct Value;

    impl PartialEq for Value {
        fn eq(&self, _other: &Self) -> bool {
            panic!("comparing live results failed")
        }
    }

    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    let query = db
        .subscribe::<_, DbError>(crate::test_utils::LiveSql::of(
            "SELECT count(*) FROM notes",
            |row| row.get::<_, i64>(0),
        ))
        .process(|_| Ok(Value));
    let LiveResult::Next(query, Ok(Value)) = crate::next_result(query).await else {
        panic!("the query returns its first value");
    };
    db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('a','Plan','')").unwrap());
    assert!(matches!(crate::next_result(query).await, LiveResult::Failed(DbError::Bug(_))));
    #[cfg(debug_assertions)]
    assert_eq!(db.undelivered_live_queries(), 0);
    db.close().await.unwrap();
}

/// A skipped write leaves no blocking-pool thread waiting: with one blocking
/// thread, other blocking work still runs while `next_result` waits for the
/// change after the skip.
#[test]
fn next_result_after_a_skipped_write_waits_without_holding_a_pool_thread() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = TestStore::new();
        let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
        db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('a','Plan','')").unwrap());
        let gate = crate::test_support::Gate::new();
        let reader = std::sync::Arc::clone(&gate);
        let sql = "SELECT count(*) > 0 FROM notes";
        let query: coven_database_base::LiveQuery<_, DbError> =
            db.subscribe(crate::test_utils::LiveSql::of(sql, move |r| {
                reader.pass();
                r.get::<_, bool>(0)
            }));
        let LiveResult::Next(query, Ok(first)) = crate::next_result(query).await else {
            panic!("the query returns its first value");
        };
        assert_eq!(first, [true]);
        let (entry, release) = gate.close();
        let answer = tokio::spawn(crate::next_result(query));
        db.commit_writer(|sql, _| sql.batch("INSERT INTO notes VALUES ('b','Plan','')").unwrap());
        // The run that finds an equal result has started, and goes on.
        entry.recv_timeout(coven_foundation::clock::HANG_GUARD).unwrap();
        release.send(()).unwrap();
        // Blocking work queued behind that run starts once it ends, which a
        // parked thread would prevent.
        coven_foundation::clock::within(tokio::task::spawn_blocking(|| ()))
            .await
            .expect("the pool's one thread is free")
            .unwrap();
        assert!(!answer.is_finished(), "next_result returned an equal result");
        db.commit_writer(|sql, _| sql.batch("DELETE FROM notes").unwrap());
        let LiveResult::Next(_, Ok(second)) = answer.await.unwrap() else {
            panic!("the query returns its changed value");
        };
        assert_eq!(second, [false]);
        db.close().await.unwrap();
    });
}
