use crate::test_support::{next, TestStore};
use crate::test_utils::{notes_migrations, notes_tables, FootprintSize};
use coven_database_base::work_counts::WorkCounter;
use coven_database_base::DbError;

/// A live query's first run builds its statement's footprint, which the
/// store's work counts with its size.
#[tokio::test]
async fn a_live_querys_first_run_counts_its_footprint() {
    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    let counter = WorkCounter::new();
    db.test_track_work(counter.clone()).await.unwrap();
    let mut query: coven_database_base::LiveQuery<_, DbError> = db.subscribe(
        crate::test_utils::LiveSql::of("SELECT count(*) FROM notes WHERE id = 'a'", |r| {
            r.get::<_, i64>(0)
        })
        .one(),
    );
    assert_eq!(next(&mut query).await, 0);
    let work = counter.take();
    assert_eq!(work.footprints_built, 1);
    assert_eq!(work.footprint_size, FootprintSize { sources: 1, cores: 1, edges: 0 });
    assert!(work.footprint_time > std::time::Duration::ZERO);
    drop(query);
    db.close().await.unwrap();
}

/// A statement with more parameters than the lowered limit is refused on a
/// reader, and one within it runs.
#[tokio::test]
async fn a_lowered_parameter_limit_refuses_a_statement_binding_more() {
    let store = TestStore::new();
    let db = store.builder(notes_tables(), notes_migrations()).open().await.unwrap();
    db.test_limit_bound_parameters(3).await.unwrap();
    let count = |parameters: usize| {
        let marks = vec!["?"; parameters].join(",");
        let values: Vec<String> = (0..parameters).map(|index| index.to_string()).collect();
        let sql = format!("SELECT count(*) FROM notes WHERE id IN ({marks})");
        db.read(move |sql_read| {
            Ok::<_, DbError>(sql_read.query_row(
                &sql,
                sqlive::rusqlite::params_from_iter(values),
                |row| row.get::<_, i64>(0),
            )?)
        })
    };
    assert_eq!(count(3).await.unwrap(), 0);
    assert!(count(4).await.is_err());
    db.close().await.unwrap();
}
