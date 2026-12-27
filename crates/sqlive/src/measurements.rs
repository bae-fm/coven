//! sqlive's measurements, which its `measure` program runs, one a process.

use crate::test_database::{
    at, captured, first, next, no_values, options, QueryError, TestDatabase, TestRead, FAMILY,
};
use crate::triggered_inserts::SCHEMA as TRIGGERED;
use crate::{LiveQuery, SqliteSettings, WalAutocheckpoint};
use std::sync::Arc;
use std::time::Duration;

/// What one app statement whose triggers reach a view costs through sqlive,
/// against plain SQLite preparing it each time and from its cache.
pub fn app_statements() {
    const STATEMENTS: usize = 500;
    const INSERT: &str = "INSERT INTO scans VALUES (?1, ?2, ?3)";
    let directory = tempfile::tempdir().unwrap();
    let plain = rusqlite::Connection::open(directory.path().join("plain.db")).unwrap();
    plain
        .execute_batch(&format!("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; {TRIGGERED}"))
        .unwrap();
    let row = |i: usize| (format!("id-{i}"), format!("Artist/Album {i}"), format!("title {i}"));
    let plain_run = |cached: bool, start: usize| {
        plain.execute_batch("BEGIN").unwrap();
        let started = std::time::Instant::now();
        for i in start..start + STATEMENTS {
            if cached {
                plain.prepare_cached(INSERT).unwrap().execute(row(i)).unwrap();
            } else {
                plain.prepare(INSERT).unwrap().execute(row(i)).unwrap();
            }
        }
        let elapsed = started.elapsed();
        plain.execute_batch("COMMIT").unwrap();
        elapsed / STATEMENTS as u32
    };
    let fresh = plain_run(false, 0);
    let cached = plain_run(true, STATEMENTS);
    // The same triggers compiled into a statement that changes no row, so
    // its cost is preparing it.
    const MISS: &str = "UPDATE scans SET title=?2 WHERE id=?1";
    let plain_miss = |cached: bool| {
        let started = std::time::Instant::now();
        for i in 0..STATEMENTS {
            let row = (format!("absent-{i}"), "t");
            if cached {
                plain.prepare_cached(MISS).unwrap().execute(row).unwrap();
            } else {
                plain.prepare(MISS).unwrap().execute(row).unwrap();
            }
        }
        started.elapsed() / STATEMENTS as u32
    };
    let (fresh_miss, cached_miss) = (plain_miss(false), plain_miss(true));

    let db = captured(TRIGGERED, &["scans"]);
    let started = std::time::Instant::now();
    db.write_app(|sql| {
        for i in 0..STATEMENTS {
            sql.app_execute(INSERT, row(i))?;
        }
        Ok(())
    })
    .unwrap();
    let sqlive = started.elapsed() / STATEMENTS as u32;
    let started = std::time::Instant::now();
    db.write_app(|sql| {
        for i in 0..STATEMENTS {
            sql.app_execute(MISS, (format!("absent-{i}"), "t"))?;
        }
        Ok(())
    })
    .unwrap();
    let sqlive_miss = started.elapsed() / STATEMENTS as u32;
    db.close();
    for (metric, time) in [
        ("triggered_insert/sqlive", sqlive),
        ("triggered_insert/plain_preparing_each", fresh),
        ("triggered_insert/plain_cached", cached),
        ("triggered_miss/sqlive", sqlive_miss),
        ("triggered_miss/plain_preparing_each", fresh_miss),
        ("triggered_miss/plain_cached", cached_miss),
    ] {
        crate::report_time(metric, time);
    }
    eprintln!(
        "insert per statement: sqlive {sqlive:?}; plain SQLite preparing each {fresh:?}, from its cache {cached:?}"
    );
    eprintln!(
        "statement changing nothing: sqlive {sqlive_miss:?}; plain SQLite preparing each {fresh_miss:?}, from its cache {cached_miss:?}"
    );
}

/// What a write to an uncaptured table costs through sqlive, against the
/// same SQL in plain SQLite with the same durability settings, with a live
/// query that reads the whole table and with one that narrows by a column,
/// whose values each write then records.
pub async fn local_table_writes() {
    const QUEUE: &str = "CREATE TABLE queue(lane INTEGER NOT NULL, position INTEGER NOT NULL, track TEXT NOT NULL, PRIMARY KEY(lane, position))";
    let fill = |rows: u32| {
        format!(
            "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<{}) INSERT INTO queue SELECT 0, i, printf('track-%08d', i) FROM n",
            rows - 1
        )
    };
    for rows in [5_000, 50_000, 1_000_000] {
        let directory = tempfile::tempdir().unwrap();
        let plain = rusqlite::Connection::open(directory.path().join("plain.db")).unwrap();
        plain
            .execute_batch(&format!(
                "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; {QUEUE}"
            ))
            .unwrap();
        let started = std::time::Instant::now();
        plain.execute_batch(&format!("BEGIN; {}; COMMIT", fill(rows))).unwrap();
        let plain_insert = started.elapsed();
        let started = std::time::Instant::now();
        plain.execute_batch("BEGIN; DELETE FROM queue; COMMIT").unwrap();
        let plain_delete = started.elapsed();

        let db = captured(&format!("{FAMILY} {QUEUE}"), &["parent", "child"]);
        let mut live = db
            .subscribe_rows("SELECT count(*) FROM queue", no_values(), |r| r.get::<_, i64>(0))
            .process(first);
        assert_eq!(next(&mut live).await, 0);
        let insert = fill(rows);
        let started = std::time::Instant::now();
        db.write(&insert).unwrap();
        let sqlive_insert = started.elapsed();
        assert_eq!(next(&mut live).await, i64::from(rows));
        let started = std::time::Instant::now();
        db.write("DELETE FROM queue").unwrap();
        let sqlive_delete = started.elapsed();
        assert_eq!(next(&mut live).await, 0);
        drop(live);
        let mut narrow = db.subscribe_rows(
            "SELECT position FROM queue WHERE track = 'none'",
            no_values(),
            |r| r.get::<_, i64>(0),
        );
        assert!(next(&mut narrow).await.is_empty());
        let started = std::time::Instant::now();
        db.write(&insert).unwrap();
        let narrowed_insert = started.elapsed();
        let started = std::time::Instant::now();
        db.write("DELETE FROM queue").unwrap();
        let narrowed_delete = started.elapsed();
        // Past the bound, the write keeps only that the table changed.
        assert_eq!(narrow.is_marked_for_rerun(), rows as usize > crate::ROWS_PER_TABLE);
        db.close();
        for (metric, time) in [
            ("sqlive_insert", sqlive_insert),
            ("narrowed_insert", narrowed_insert),
            ("plain_insert", plain_insert),
            ("sqlive_delete", sqlive_delete),
            ("narrowed_delete", narrowed_delete),
            ("plain_delete", plain_delete),
        ] {
            crate::report_time(&format!("local_table_{rows}_rows/{metric}"), time);
        }
        eprintln!(
            "{rows} rows: insert {sqlive_insert:?} through sqlive, {narrowed_insert:?} narrowed, {plain_insert:?} plain; delete {sqlive_delete:?} through sqlive, {narrowed_delete:?} narrowed, {plain_delete:?} plain"
        );
    }
}

/// What gathering statistics costs on a database of a music library's
/// size: four tables of 20,000 rows, each with its key and two indexes.
pub fn statistics() {
    let tables = ["releases", "tracks", "files", "artists"];
    let schema = tables
        .iter()
        .map(|table| {
            format!(
                "CREATE TABLE {table}(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, position INTEGER NOT NULL);
                 CREATE INDEX {table}_title ON {table}(title);
                 CREATE INDEX {table}_position ON {table}(position, title);"
            )
        })
        .collect::<String>();
    let db = TestDatabase::open(&schema);
    db.host(|writer| {
        for table in tables {
            writer
                .batch(&format!(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20000)
                     INSERT INTO {table} SELECT printf('id-%06d',i), printf('title %05d', i % 4999), i % 97 FROM n"
                ))
                .unwrap();
        }
    });
    let path = db.path().to_owned();
    let _directory = db.close_keeping_file();
    // SQLite decides what to analyze from the statistics a connection loaded
    // as it read the schema, so each run starts on a fresh connection to the
    // closed database's file, as an open does.
    let fresh = || rusqlite::Connection::open(&path).unwrap();
    let timed = |sql: &str| {
        let connection = fresh();
        connection.execute_batch("SELECT 1 FROM sqlite_schema").unwrap();
        let started = std::time::Instant::now();
        connection.execute_batch(sql).unwrap();
        started.elapsed()
    };
    // A fresh database has no statistics tables yet, so each run starts from
    // none, as the first one does.
    let forget = || {
        fresh()
            .execute_batch("DROP TABLE IF EXISTS sqlite_stat1; DROP TABLE IF EXISTS sqlite_stat4")
            .unwrap()
    };
    forget();
    let first = timed("PRAGMA optimize=0x10012");
    let unchanged = timed("PRAGMA optimize=0x10012");
    forget();
    let whole = timed("PRAGMA analysis_limit=0; ANALYZE");
    for (metric, time) in [
        ("first_optimize", first),
        ("optimize_nothing_changed", unchanged),
        ("analyze_every_row", whole),
    ] {
        crate::report_time(&format!("statistics/{metric}"), time);
    }
    eprintln!(
        "first optimize {first:?}; again, nothing changed {unchanged:?}; ANALYZE of every row {whole:?}"
    );
}

/// Who reads while the writer commits.
#[derive(Clone, Copy, Debug)]
enum Reading {
    /// Nobody.
    None,
    /// A live query over the whole table, run again after each commit.
    LiveQuery,
    /// A read of the whole table, again and again with no pause, for as
    /// long as the writes go on.
    Unpaused,
}

/// How long `commits` small writes take, each adding four rows of 4 KB,
/// while reads run as `reading` says; the largest size the WAL file reached;
/// and its size when the writes ended.
async fn timed_writes(
    commits: usize,
    reading: Reading,
    settings: SqliteSettings,
) -> (Duration, u64, u64) {
    let db = Arc::new(TestDatabase::open_with(
        "CREATE TABLE blobs(id INTEGER PRIMARY KEY, body BLOB NOT NULL)",
        options(settings),
    ));
    let wal = {
        let mut path = db.path().to_owned().into_os_string();
        path.push("-wal");
        std::path::PathBuf::from(path)
    };
    let size = || std::fs::metadata(&wal).map_or(0, |m| m.len());
    const WHOLE: &str = "SELECT count(*),sum(length(body)) FROM blobs";
    let read = |sql: TestRead<'_>| -> Result<(i64, Option<i64>), QueryError> {
        Ok(sql.query_row(WHOLE, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
    };
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = match reading {
        Reading::None => None,
        Reading::LiveQuery => {
            let mut query = db.subscribe_rows(WHOLE, no_values(), |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
            });
            Some(tokio::spawn(async move { while let Some(Ok(_)) = query.next_inline().await {} }))
        }
        Reading::Unpaused => {
            let reading = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            Some(tokio::task::spawn_blocking(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    reading.read_app(read).unwrap();
                }
            }))
        }
    };
    let mut largest = 0;
    let started = std::time::Instant::now();
    for _ in 0..commits {
        db.write("INSERT INTO blobs(body) SELECT randomblob(4000) FROM (VALUES(1),(2),(3),(4))")
            .unwrap();
        largest = largest.max(size());
    }
    let elapsed = started.elapsed();
    let ended = size();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(reader) = reader {
        reader.abort();
        drop(reader.await);
    }
    Arc::into_inner(db).expect("the readers let go of the database").close();
    (elapsed, largest, ended)
}

/// What a writer's commits cost while a live query over its table runs
/// again after each one, or a reader reads it with no pause at all, against
/// nobody reading: a reader keeps a snapshot open nearly all the time, which
/// a checkpoint must wait for.
pub async fn commits_under_live_query() {
    let off = SqliteSettings {
        wal_autocheckpoint: Some(WalAutocheckpoint::Off),
        ..SqliteSettings::default()
    };
    for (name, settings) in [("default checkpoints", SqliteSettings::default()), ("none", off)] {
        for reading in [Reading::None, Reading::LiveQuery, Reading::Unpaused] {
            let (elapsed, largest, ended) = timed_writes(2000, reading, settings.clone()).await;
            let metric = format!("commits/{name}/{reading:?}");
            crate::report_time(&format!("{metric}/elapsed"), elapsed);
            crate::report_cost(
                &format!("{metric}/wal_largest_kb"),
                (largest / 1024) as f64,
                "count",
            );
            crate::report_cost(&format!("{metric}/wal_end_kb"), (ended / 1024) as f64, "count");
            eprintln!(
                "{name}, reading {reading:?}: 2,000 commits in {elapsed:?}, WAL at most {} KB, {} KB at the end",
                largest / 1024,
                ended / 1024
            );
        }
    }
}

/// How many tracks [`credit`] credits an artist on. All of them belong to
/// releases other than the one the timed query reads.
const CREDITED: u32 = 1_000;

/// The median of `runs` writes that each credit another artist on
/// [`CREDITED`] tracks. None of them may mark `live` to run again.
async fn credit(
    db: &TestDatabase,
    runs: u32,
    live: Option<&LiveQuery<Vec<String>, QueryError>>,
) -> Duration {
    let mut times = Vec::new();
    for run in 0..runs {
        let started = std::time::Instant::now();
        db.commit(&format!(
            "UPDATE track_artists SET artist = {} WHERE track <= {CREDITED}",
            run % 500
        ));
        times.push(started.elapsed());
        if let Some(live) = live {
            assert!(
                !live.is_marked_for_rerun(),
                "a credit on another release's track reran the page"
            );
        }
    }
    times.sort();
    times[times.len() / 2]
}

/// Compare a joined query's live run with a one-shot read of the same SQL:
/// an album page's tracks with their credited artists, over 10,000 releases
/// of 12 tracks. A live run does no extra reads for its joins, so the two
/// times should match. Then measure what the open query adds to a write that
/// credits artists on 1,000 tracks of other releases: one lookup of each
/// track. A credit's key columns are NOT NULL, so sqlive finds the changed
/// row by its key; with a key that could hold NULL it couldn't, and every
/// query reading the table would run again.
pub async fn joined_live_query() {
    let db = TestDatabase::open("CREATE TABLE releases(id INTEGER PRIMARY KEY, album INTEGER);
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, release INTEGER, position INTEGER, title TEXT);
        CREATE INDEX tracks_release ON tracks(release);
        CREATE TABLE track_artists(track INTEGER NOT NULL, position INTEGER NOT NULL, artist INTEGER, PRIMARY KEY(track, position));
        CREATE TABLE artists(id INTEGER PRIMARY KEY, name TEXT);");
    db.commit("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000) INSERT INTO releases SELECT i, i FROM n;
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<120000) INSERT INTO tracks SELECT i, (i-1)/12+1, (i-1)%12, 'track ' || i FROM n;
        INSERT INTO track_artists SELECT id, 0, id % 500 FROM tracks;
        WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<499) INSERT INTO artists SELECT i, 'artist ' || i FROM n;");
    const SQL: &str = "SELECT t.title, a.name FROM tracks t LEFT JOIN track_artists c ON c.track = t.id LEFT JOIN artists a ON a.id = c.artist WHERE t.release = ?1 ORDER BY t.position, c.position";
    const RUNS: u32 = 200;
    let mut one_shot = Duration::ZERO;
    for _ in 0..RUNS {
        one_shot += db
            .read_app(|sql| {
                let started = std::time::Instant::now();
                sql.query(SQL, [5000], |r| r.get::<_, String>(0))?;
                Ok::<_, QueryError>(started.elapsed())
            })
            .unwrap();
    }
    let one_shot = one_shot / RUNS;
    let alone = credit(&db, RUNS / 4, None).await;
    let mut spent = Vec::new();
    let mut live = db.subscribe_rows(SQL, at(&[&5000]), |r| r.get::<_, String>(0));
    next(&mut live).await;
    for run in 0..RUNS {
        db.commit(&format!("UPDATE tracks SET title = 'run {run}' WHERE id = 59990"));
        let started = std::time::Instant::now();
        live.run_changed().expect("the write changed a title the query reads").unwrap();
        spent.push(started.elapsed());
        assert!(!live.is_marked_for_rerun());
    }
    db.commit("UPDATE tracks SET title = 'outside' WHERE id = 1");
    assert!(!live.is_marked_for_rerun());
    let beside = credit(&db, RUNS / 4, Some(&live)).await;
    let live_run = spent.iter().sum::<Duration>() / RUNS;
    for (metric, time) in [
        ("joined_query/one_shot_read", one_shot),
        ("joined_query/live_run", live_run),
        ("credit_write/no_live_query", alone),
        ("credit_write/query_open", beside),
    ] {
        crate::report_time(metric, time);
    }
    eprintln!("joined query: {one_shot:?} a one-shot read, {live_run:?} a live run");
    eprintln!(
        "a write crediting {CREDITED} tracks of other releases: {alone:?} with no live query, \
         {beside:?} with the query open, {:?} a track",
        beside.saturating_sub(alone) / CREDITED
    );
}

/// The median time and judging steps a row of `writes` writes of `rows`
/// new tracks each, the first key being `from`.
async fn spend(
    db: &TestDatabase,
    counter: &crate::ConnectionWorkCounter,
    from: usize,
    writes: usize,
    rows: usize,
) -> (std::time::Duration, f64) {
    let mut times = Vec::new();
    let mut steps = Vec::new();
    for run in 0..writes {
        let first = from + run * rows;
        let sql = format!(
            "WITH RECURSIVE n(i) AS (VALUES({first}) UNION ALL SELECT i+1 FROM n WHERE i<{}) \
             INSERT INTO tracks SELECT i, 'Title ' || i, i % 12, '' FROM n",
            first + rows - 1
        );
        counter.take();
        let started = std::time::Instant::now();
        db.commit(&sql);
        times.push(started.elapsed());
        steps.push(counter.take().lookup_steps);
    }
    times.sort();
    steps.sort();
    (times[times.len() / 2] / rows as u32, steps[steps.len() / 2] as f64 / rows as f64)
}

/// What a write pays: the steps and time per row of a write of 270 rows
/// with four queries open, each holding a judged condition on the written
/// table, against the same write with none open.
pub async fn judged_writes() {
    const ROWS: usize = 270;
    const WRITES: usize = 200;
    let db = TestDatabase::open(
        "CREATE TABLE tracks(id INTEGER PRIMARY KEY, title TEXT, position INTEGER, note TEXT)",
    );
    let counter = crate::ConnectionWorkCounter::new();
    db.track_work(&counter);
    let (alone, _) = spend(&db, &counter, 1, WRITES, ROWS).await;
    let mut queries = Vec::new();
    for sql in [
        "SELECT note FROM tracks WHERE lower(title) = 'title 5' ORDER BY id",
        "SELECT note FROM tracks WHERE title LIKE 'x%' ORDER BY id",
        "SELECT note FROM tracks WHERE position <> 3 AND id > 1000000 ORDER BY id",
        "SELECT note FROM tracks WHERE CASE WHEN position = 2 THEN 0 ELSE 1 END = 0 AND title GLOB 'zz*' ORDER BY id",
    ] {
        let mut query =
            db.subscribe_rows(sql, no_values(), |r| r.get::<_, String>(0));
        next(&mut query).await;
        queries.push(query);
    }
    let (beside, steps) = spend(&db, &counter, 1 + WRITES * ROWS, WRITES, ROWS).await;
    for (metric, time) in
        [("judged_write/no_live_query", alone), ("judged_write/four_queries_open", beside)]
    {
        crate::report_time(metric, time);
    }
    eprintln!(
        "a write of {ROWS} rows: {alone:?} a row with no live query, {beside:?} a row with four \
         open, {steps:.2} judging steps a row"
    );
    drop(queries);
    db.close();
}
