//! Each way a write reaches live queries records the values their scopes test,
//! so a write outside a scope wakes nothing and one inside it does. And over
//! generated queries, schemas and writes, sqlive marks a live query to run
//! again whenever a commit changes what it returns, and its rerun returns what
//! a one-shot read of the same SQL does (SPEC.md section 3); a failure names
//! the seed. The writes change several tables at once, the joins chain through
//! joined tables, and an index serves some of the lookups. sqlive runs each
//! write's lookups for its joins in that write's own transaction. A marked
//! query sometimes waits through more writes before it runs. Every other
//! query that sqlive can analyze runs as a compiled statement, with the footprint
//! a schema probe built and encoded, so a footprint read back from its text
//! narrows as the footprint sqlive builds does.
//! The 40 seeds run as four tests of ten seeds each.

use crate::random_scopes::{a_value, b_value, key, query, write, Generated, Rng};
use crate::random_scopes::{CAPTURED, SCHEMA, SHAPES, TABLES};
use crate::tests::{
    app, compiled, compiled_read, next, no_values, PauseAt, QueryError, TestDatabase, TestOptions,
    TestRead, HANG_GUARD,
};
use crate::{LiveQuery, SqlValue};
use std::collections::BTreeMap;

const TRACKS: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release TEXT, title TEXT)";

fn titles(db: &TestDatabase) -> LiveQuery<Vec<String>, QueryError> {
    db.subscribe_rows("SELECT title FROM tracks WHERE release='a' ORDER BY id", no_values(), |r| {
        r.get::<_, String>(0)
    })
}

/// Through `write`, as the app's write, the host's own transaction or a
/// streamed transaction: other releases' tracks wake nothing, this
/// release's do, and so does a track moving in or out.
async fn narrows(db: &TestDatabase, write: impl Fn(&str)) {
    write("INSERT INTO tracks VALUES ('1','a','one'),('2','b','two')");
    let mut query = titles(db);
    assert_eq!(next(&mut query).await, ["one"]);
    write("UPDATE tracks SET title='deux' WHERE id='2'");
    write("INSERT INTO tracks VALUES ('3','c','three')");
    write("DELETE FROM tracks WHERE id='3'");
    assert!(!query.is_marked_for_rerun());
    write("UPDATE tracks SET title='uno' WHERE id='1'");
    assert_eq!(next(&mut query).await, ["uno"]);
    write("UPDATE tracks SET release='a' WHERE id='2'");
    assert_eq!(next(&mut query).await, ["uno", "deux"]);
    write("UPDATE tracks SET release='b' WHERE id='1'");
    assert_eq!(next(&mut query).await, ["deux"]);
    write("UPDATE tracks SET id='9' WHERE id='1'");
    assert!(!query.is_marked_for_rerun());
}

#[tokio::test]
async fn a_captured_tables_writes_record_scoped_values() {
    let db = TestDatabase::open_with(
        TRACKS,
        TestOptions { captured: ["tracks".to_owned()].into(), ..TestOptions::default() },
    );
    narrows(&db, |sql| db.write(sql).unwrap()).await;
    db.close();
}

#[tokio::test]
async fn an_uncaptured_tables_writes_record_scoped_values() {
    let db = TestDatabase::open(TRACKS);
    narrows(&db, |sql| db.write(sql).unwrap()).await;
    db.close();
}

/// A session leaves out the columns an UPDATE didn't change; sqlive reads
/// their values from the row before the transaction commits.
#[tokio::test]
async fn host_transactions_read_unchanged_scoped_values() {
    let db = TestDatabase::open(TRACKS);
    narrows(&db, |sql| db.commit(sql)).await;
    db.close();
}

/// A streamed transaction, as a host applies another device's write in,
/// records the values a waiting scope tests, as an app's write does.
#[tokio::test]
async fn streamed_transactions_record_scoped_values() {
    let db = TestDatabase::open(TRACKS);
    narrows(&db, |sql| {
        db.host(|writer| writer.stream_transaction(|writer| writer.batch(sql))).unwrap()
    })
    .await;
    db.close();
}

/// A write made while the query's run is reading records no values for the
/// scope that run will have. sqlive can't judge those changes, so they still
/// wake the query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_during_the_read_that_reveals_the_scope_wakes_it() {
    let db = TestDatabase::open(TRACKS);
    let (mut query, entry, release) = db.subscribe_paused(
        "SELECT title FROM tracks WHERE release='a' ORDER BY id",
        no_values(),
        |r| r.get::<_, String>(0),
        PauseAt::BeforeSql,
    );
    let task = tokio::spawn(async move {
        let value = next(&mut query).await;
        (query, value)
    });
    entry.await.unwrap();
    db.write("INSERT INTO tracks VALUES ('1','a','one')").unwrap();
    release.send(()).unwrap();
    let (mut query, first) = task.await.unwrap();
    assert!(first.is_empty());
    assert!(query.is_marked_for_rerun());
    assert_eq!(next(&mut query).await, ["one"]);
    db.close();
}

type Rows = Vec<Vec<SqlValue>>;

fn values(row: &rusqlite::Row<'_>) -> rusqlite::Result<Vec<SqlValue>> {
    (0..row.as_ref().column_count()).map(|index| row.get::<_, SqlValue>(index)).collect()
}

fn read(sql: &TestRead<'_>, text: &str, parameters: &[SqlValue]) -> rusqlite::Result<Rows> {
    sql.query(text, rusqlite::params_from_iter(parameters), values)
}

async fn one_shot(db: &TestDatabase, query: &Generated) -> Rows {
    let sql = query.sql.clone();
    let parameters = query.parameters.clone();
    db.read_app(move |context| Ok::<_, QueryError>(read(&context, &sql, &parameters)?)).unwrap()
}

async fn next_rows(query: &mut LiveQuery<Rows, QueryError>) -> Rows {
    tokio::time::timeout(HANG_GUARD, query.next_inline())
        .await
        .expect("query must answer")
        .expect("the live query answers")
        .unwrap()
}

/// For one kind of live query, over every write: how often a write marked a
/// query to run again, and how often it changed the query's result.
#[derive(Default, Clone, Copy)]
struct Precision {
    /// Writes that reached a query not already marked.
    writes: usize,
    /// Of those, the writes that marked it.
    reruns: usize,
    /// Of those, the writes that changed its result.
    changes: usize,
    /// Of the reruns, the ones whose result didn't change.
    wasted: usize,
}

/// A kind of live query: what it reads from, and whether its WHERE holds a
/// condition sqlive narrows by.
type Kind = (&'static str, bool);

/// The most reruns, in percent of the writes that reached a narrowing query
/// of each shape, whose result the rerun left unchanged. A rerun that finds
/// the same rows is not always avoidable: a write may change a column the
/// query doesn't select. The bounds sit a few points above what sqlive
/// measures over the default seeds, so a weaker narrowing, which reruns more
/// queries for the same writes, fails here.
const WASTED_PERCENT: [(&str, usize); 7] = [
    ("compound", 10),
    ("no from", 16),
    ("table", 11),
    ("view", 23),
    ("derived", 14),
    ("cte", 18),
    ("join", 23),
];

/// What one seed found: commits that left a narrowing query's result alone
/// without marking it, the queries that ran as compiled statements, and each
/// kind of query's precision.
async fn run_seed(seed: u64, precision: &mut BTreeMap<Kind, Precision>) -> (usize, usize) {
    let mut rng = Rng::seeded(seed);
    let options = TestOptions { captured: [CAPTURED.to_owned()].into(), ..TestOptions::default() };
    let db = TestDatabase::open_with(SCHEMA, options.checking(SCHEMA));
    // The test inserts rows into every table first, so joins, chained ones
    // too, find matching rows for the writes to change.
    let mut rows = Vec::new();
    for table in TABLES {
        for id in 0..6 {
            rows.push(format!(
                "INSERT INTO {table}(id, a, b, c) VALUES ({}, {}, {}, {})",
                key(table, id),
                a_value(&mut rng),
                b_value(&mut rng),
                rng.below(10)
            ));
        }
    }
    db.write(&rows.join("; ")).unwrap();
    let queries: Vec<Generated> = (0..16).map(|_| query(&mut rng)).collect();
    let probe = crate::SchemaProbe::open(&[SCHEMA.to_owned()], &[], &[]).unwrap();
    let mut live = Vec::new();
    let mut compiled_queries = 0;
    for (position, query) in queries.iter().enumerate() {
        let parameters = crate::Values::Positional(query.parameters.clone());
        let compiled = if position % 2 == 1 { compiled(&probe, &query.sql) } else { None };
        compiled_queries += usize::from(compiled.is_some());
        let read = match compiled {
            Some(statement) => compiled_read(statement, parameters),
            None => app(query.sql.clone(), parameters),
        };
        let mut subscription = db.subscribe(vec![read], |_, row| values(row));
        let rows = next_rows(&mut subscription).await;
        live.push((subscription, rows.clone(), rows));
    }
    let mut spared = 0;
    for step in 0..24 {
        let sql = write(&mut rng).sql;
        let waiting: Vec<bool> =
            live.iter().map(|(query, ..)| query.is_marked_for_rerun()).collect();
        // Some steps commit through the host's own transaction instead of
        // the app's write.
        if rng.chance(40) {
            db.commit(&sql);
        } else {
            db.write(&sql).unwrap();
        }
        for ((query, (subscription, last, before)), waiting) in
            queries.iter().zip(live.iter_mut()).zip(waiting)
        {
            let fresh = one_shot(&db, query).await;
            let marked = subscription.is_marked_for_rerun();
            // A query already marked before this write skipped its judging.
            if !waiting {
                let count = precision.entry((query.shape, query.narrows)).or_default();
                count.writes += 1;
                count.reruns += usize::from(marked);
                count.changes += usize::from(fresh != *before);
                count.wasted += usize::from(marked && fresh == *before);
            }
            *before = fresh.clone();
            let case = || {
                format!(
                    "seed {seed}, step {step}: {} {:?} after `{sql}`",
                    query.sql, query.parameters
                )
            };
            if fresh != *last {
                assert!(marked, "a write changed a result but didn't mark its query: {}", case());
            }
            // A marked query sometimes stays marked through the next write,
            // which its judging then skips.
            if marked && rng.chance(75) {
                let rows = match subscription.run_changed() {
                    Some(rows) => rows.unwrap(),
                    None => last.clone(),
                };
                assert_eq!(rows, fresh, "a rerun differs from a read: {}", case());
                *last = rows;
            } else if !marked && query.narrows {
                spared += 1;
            }
        }
    }
    db.close();
    (spared, compiled_queries)
}

/// The seeds of one group run together, since the bounds below are over
/// what many seeds find, not each. A group's 10 seeds are its own test, so
/// nextest runs the four groups of the 40 seeds in parallel.
async fn live_queries_rerun_whenever_their_results_change(seeds: std::ops::Range<u64>) {
    let (mut spared, mut compiled) = (0, 0);
    let mut precision = BTreeMap::new();
    let seed_count = seeds.end - seeds.start;
    for seed in seeds {
        let (seed_spared, seed_compiled) = run_seed(seed, &mut precision).await;
        spared += seed_spared;
        compiled += seed_compiled;
    }
    eprintln!("{seed_count} seeds, {spared} reruns spared, {compiled} compiled queries");
    assert!(compiled > 0, "no query ran as a compiled statement");
    for ((shape, narrows), count) in &precision {
        eprintln!(
            "precision {shape} narrows={narrows}: {} writes, {} reruns, {} changes, {} wasted",
            count.writes, count.reruns, count.changes, count.wasted
        );
    }
    // A write that reruns a query whose result stays the same counts against
    // the shape's bound.
    for (shape, percent) in WASTED_PERCENT {
        let count = *precision
            .get(&(shape, true))
            .unwrap_or_else(|| panic!("no narrowing {shape} query ran: widen the group of seeds"));
        assert!(
            count.wasted * 100 <= count.writes * percent,
            "{shape} queries reran with no change in {} of {} writes, over {percent}%",
            count.wasted,
            count.writes
        );
    }
    assert_eq!(WASTED_PERCENT.map(|(shape, _)| shape), SHAPES, "every shape has a bound");
    // The test would also pass if sqlive reran every query that reads a
    // table a write changed; the narrowing must also skip the reruns it can.
    assert!(spared > 0, "no query skipped a rerun through narrowing");
}

#[tokio::test]
async fn live_queries_rerun_whenever_their_results_change_for_seeds_0_to_9() {
    live_queries_rerun_whenever_their_results_change(0..10).await;
}

#[tokio::test]
async fn live_queries_rerun_whenever_their_results_change_for_seeds_10_to_19() {
    live_queries_rerun_whenever_their_results_change(10..20).await;
}

#[tokio::test]
async fn live_queries_rerun_whenever_their_results_change_for_seeds_20_to_29() {
    live_queries_rerun_whenever_their_results_change(20..30).await;
}

#[tokio::test]
async fn live_queries_rerun_whenever_their_results_change_for_seeds_30_to_39() {
    live_queries_rerun_whenever_their_results_change(30..40).await;
}
