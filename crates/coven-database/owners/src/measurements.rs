//! The store database's measurements, which the crate's `measure` program
//! runs, one a process.
#![cfg(feature = "test-utils")]

use crate::test_support::files::{pins_agree, upload_queue_agrees};
use crate::test_support::{next, TestStore};
use crate::test_utils::{report_cost, report_time, LiveSql};
use crate::StoreDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, LiveQuery};
use std::time::Duration;

fn write(db: &StoreDatabase, sql: &str) {
    db.commit_writer(|db, _| db.batch(sql).unwrap());
}

/// How many tracks [`credit`] credits an artist on. All of them belong to
/// releases other than the one the timed query reads.
const CREDITED: u32 = 1_000;

/// The median of `runs` writes that each credit another artist on
/// [`CREDITED`] tracks. None of them may mark `live` to run again.
async fn credit(
    db: &StoreDatabase,
    runs: u32,
    live: Option<&LiveQuery<Vec<String>, DbError>>,
) -> Duration {
    let mut times = Vec::new();
    for run in 0..runs {
        let started = std::time::Instant::now();
        write(
            db,
            &format!("UPDATE track_artists SET artist = {} WHERE track <= {CREDITED}", run % 500),
        );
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
    let store = TestStore::new();
    let db = store.schema(vec![], "CREATE TABLE releases(id INTEGER PRIMARY KEY, album INTEGER);
        CREATE TABLE tracks(id INTEGER PRIMARY KEY, release INTEGER, position INTEGER, title TEXT);
        CREATE INDEX tracks_release ON tracks(release);
        CREATE TABLE track_artists(track INTEGER NOT NULL, position INTEGER NOT NULL, artist INTEGER, PRIMARY KEY(track, position));
        CREATE TABLE artists(id INTEGER PRIMARY KEY, name TEXT);").await.unwrap();
    write(&db, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000) INSERT INTO releases SELECT i, i FROM n;
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<120000) INSERT INTO tracks SELECT i, (i-1)/12+1, (i-1)%12, 'track ' || i FROM n;
        INSERT INTO track_artists SELECT id, 0, id % 500 FROM tracks;
        WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<499) INSERT INTO artists SELECT i, 'artist ' || i FROM n;");
    const SQL: &str = "SELECT t.title, a.name FROM tracks t LEFT JOIN track_artists c ON c.track = t.id LEFT JOIN artists a ON a.id = c.artist WHERE t.release = ?1 ORDER BY t.position, c.position";
    const RUNS: u32 = 200;
    let mut one_shot = Duration::ZERO;
    for _ in 0..RUNS {
        one_shot += db
            .read(|sql| {
                let started = std::time::Instant::now();
                sql.query(SQL, [5000], |r| r.get::<_, String>(0))?;
                Ok::<_, DbError>(started.elapsed())
            })
            .await
            .unwrap();
    }
    let one_shot = one_shot / RUNS;
    let alone = credit(&db, RUNS / 4, None).await;
    let mut spent = Vec::new();
    let mut live: LiveQuery<_, DbError> =
        db.subscribe(LiveSql::new(SQL, &[&5000], |r| r.get::<_, String>(0)));
    next(&mut live).await;
    for run in 0..RUNS {
        write(&db, &format!("UPDATE tracks SET title = 'run {run}' WHERE id = 59990"));
        let started = std::time::Instant::now();
        live.run_changed().expect("the write changed the rows").unwrap();
        spent.push(started.elapsed());
        assert!(!live.is_marked_for_rerun());
    }
    write(&db, "UPDATE tracks SET title = 'outside' WHERE id = 1");
    assert!(!live.is_marked_for_rerun());
    let beside = credit(&db, RUNS / 4, Some(&live)).await;
    let live_run = spent.iter().sum::<Duration>() / RUNS;
    for (metric, time) in [
        ("joined_query/one_shot_read", one_shot),
        ("joined_query/live_run", live_run),
        ("credit_write/no_live_query", alone),
        ("credit_write/query_open", beside),
    ] {
        report_time(metric, time);
    }
    eprintln!("joined query: {one_shot:?} a one-shot read, {live_run:?} a live run");
    eprintln!(
        "a write crediting {CREDITED} tracks of other releases: {alone:?} with no live query, \
         {beside:?} with the query open, {:?} a track",
        beside.saturating_sub(alone) / CREDITED
    );
}

/// A music library of `files` tracks, 10 per release, and the app's local
/// count of each release's queued tracks, first place and bytes, kept by
/// triggers on `coven_upload_queue`.
const LIBRARY: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL,
         file TEXT, bytes INTEGER NOT NULL);
     CREATE INDEX tracks_release ON tracks(release_id);
     CREATE INDEX tracks_file ON tracks(file);
     CREATE TABLE release_queue(release_id TEXT NOT NULL PRIMARY KEY, queued INTEGER NOT NULL,
         first INTEGER, bytes INTEGER NOT NULL);
     CREATE INDEX release_queue_queued ON release_queue(queued) WHERE queued>0;
     CREATE TRIGGER track_queued AFTER INSERT ON coven_upload_queue BEGIN
         INSERT INTO release_queue(release_id,queued,first,bytes)
             SELECT release_id,1,NEW.position,bytes FROM tracks WHERE file=NEW.file
             ON CONFLICT(release_id) DO UPDATE SET queued=queued+1,
                 first=min(coalesce(first,excluded.first),excluded.first), bytes=bytes+excluded.bytes;
     END;
     CREATE TRIGGER track_left AFTER DELETE ON coven_upload_queue BEGIN
         UPDATE release_queue SET queued=queued-1,
             bytes=bytes-(SELECT bytes FROM tracks WHERE file=OLD.file),
             first=(SELECT min(q.position) FROM tracks AS t JOIN coven_upload_queue AS q
                    ON q.file=t.file
                    WHERE t.release_id=release_queue.release_id)
         WHERE release_id=(SELECT release_id FROM tracks WHERE file=OLD.file);
     END;";

/// The library's tracks, all queued, and how long queuing them took. Without
/// `follow`, with no trigger keeping `coven_upload_queue` or the app's count,
/// as before coven kept the table.
async fn library(files: usize, follow: bool) -> (TestStore, StoreDatabase, std::time::Duration) {
    use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
    let store = TestStore::new();
    let db = store
        .schema(
            vec![SyncedTable::new("tracks", RowIdentity::SharedKey)
                .file_column(FileColumn::new("file"))],
            LIBRARY,
        )
        .await
        .unwrap();
    db.inspect_writer(|writer, _| {
        writer
            .batch(&format!(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{files})
                   INSERT INTO tracks(id,release_id,file,bytes) SELECT 't' || i, 'r' || ((i-1)/10+1), 'file t' || i, i FROM n;"
            ))
            .unwrap();
        if !follow {
            let triggers = writer
                .query(
                    "SELECT name FROM sqlite_schema WHERE type='trigger'
                     AND (name GLOB '_coven_upload_queue_*' OR tbl_name='coven_upload_queue')",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .unwrap();
            for trigger in triggers {
                writer.batch(&format!("DROP TRIGGER {trigger}")).unwrap();
            }
        }
    });
    let started = std::time::Instant::now();
    db.inspect_writer(|writer, _| {
        // One write staged every track for the cloud: one move, and one
        // upload of coven's copy of each track's bytes.
        writer.batch("BEGIN").unwrap();
        coven_database_base::file_moves::moving(writer, 1);
        coven_database_base::internal_schema::upload_queue::queue_tracks(writer);
        writer.batch("COMMIT").unwrap()
    });
    (store, db, started.elapsed())
}

/// What reading the queue by release costs at 10,000 and 20,000 queued
/// files: through `coven_uploads`, through `coven_upload_queue`, and from
/// the app's count its triggers keep; and what keeping the table and that
/// count adds to queuing.
pub async fn queue_by_release() {
    for files in [10_000, 20_000] {
        let (_store, db, queuing) = library(files, true).await;
        let (_bare_store, bare, bare_queuing) = library(files, false).await;
        assert!(upload_queue_agrees(&db));
        let mut timings = vec![format!(
            "queuing {queuing:?}, against {bare_queuing:?} without the table and the app's count"
        )];
        report_time(&format!("queue_by_release/{files}/queuing"), queuing);
        report_time(&format!("queue_by_release/{files}/queuing_without_the_table"), bare_queuing);
        let by_release = "SELECT count(*),sum(queued),sum(first) FROM (
             SELECT t.release_id,count(*) AS queued,min(u.position) AS first
             FROM {queue} AS u JOIN tracks AS t ON u.file=t.file
             GROUP BY t.release_id)";
        for (name, sql) in [
            ("whole queue, view", "SELECT count(*),0,0 FROM coven_uploads".to_owned()),
            ("whole queue, table", "SELECT count(*),0,0 FROM coven_upload_queue".to_owned()),
            ("by release, view", by_release.replace("{queue}", "coven_uploads")),
            ("by release, table", by_release.replace("{queue}", "coven_upload_queue")),
            (
                "by release, app's count",
                "SELECT count(*),sum(queued),sum(first) FROM release_queue WHERE queued>0"
                    .to_owned(),
            ),
            ("pause", "SELECT paused,0,0 FROM coven_upload_pause".to_owned()),
            (
                "one release, app's count",
                "SELECT queued,first,bytes FROM release_queue WHERE release_id='r500'".to_owned(),
            ),
        ] {
            let mut best = std::time::Duration::MAX;
            let mut answer = (0, 0, 0);
            for _ in 0..5 {
                let started = std::time::Instant::now();
                let sql = sql.clone();
                answer = db
                    .read(move |read| {
                        Ok::<_, DbError>(read.query_row(&sql, [], |r| {
                            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                        })?)
                    })
                    .await
                    .unwrap();
                best = best.min(started.elapsed());
            }
            report_time(&format!("queue_by_release/{files}/{name}"), best);
            timings.push(format!("{name} {answer:?} in {best:?}"));
        }
        eprintln!("{files} queued: {}", timings.join("; "));
        db.close().await.unwrap();
        bare.close().await.unwrap();
    }
}

/// 10,000 releases of 12 files, each release with its pinned files counted
/// by the app's local triggers.
const RELEASES: &str =
    "CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, stored INTEGER NOT NULL);
     CREATE TABLE release_files(id TEXT NOT NULL PRIMARY KEY, release_id TEXT NOT NULL,
         file TEXT);
     CREATE INDEX release_files_release ON release_files(release_id);
     CREATE INDEX release_files_file ON release_files(file);
     CREATE TABLE release_pins(release_id TEXT NOT NULL PRIMARY KEY,
         files INTEGER NOT NULL, pinned INTEGER NOT NULL);
     CREATE INDEX release_pins_cloud_only ON release_pins(release_id)
         WHERE pinned<files OR files=0;
     CREATE TRIGGER release_added AFTER INSERT ON releases BEGIN
         INSERT INTO release_pins VALUES(NEW.id,0,0);
     END;
     CREATE TRIGGER release_file_added AFTER INSERT ON release_files BEGIN
         UPDATE release_pins SET files=files+1 WHERE release_id=NEW.release_id;
     END;
     CREATE TRIGGER release_file_pinned AFTER INSERT ON coven_pins BEGIN
         UPDATE release_pins SET pinned=pinned+1 WHERE release_id=
             (SELECT release_id FROM release_files WHERE file=NEW.file);
     END;
     CREATE TRIGGER release_file_unpinned AFTER DELETE ON coven_pins BEGIN
         UPDATE release_pins SET pinned=pinned-1 WHERE release_id=
             (SELECT release_id FROM release_files WHERE file=OLD.file);
     END;";

/// The store's rows and files, then its pins: every file but the first of
/// every tenth release. Without `follow`, with none of the triggers behind
/// `coven_pins`, coven's or the app's, as before coven kept the table.
async fn releases(
    follow: bool,
) -> (TestStore, StoreDatabase, std::time::Duration, std::time::Duration) {
    use coven_database_base::{FileColumn, RowIdentity, SyncedTable};
    let store = TestStore::new();
    let db = store
        .schema(
            vec![
                SyncedTable::new("releases", RowIdentity::SharedKey),
                SyncedTable::new("release_files", RowIdentity::SharedKey)
                    .file_column(FileColumn::new("file")),
            ],
            RELEASES,
        )
        .await
        .unwrap();
    if !follow {
        db.inspect_writer(|writer, _| {
            let triggers = writer
                .query(
                    "SELECT name FROM sqlite_schema WHERE type='trigger'
                     AND (name GLOB '_coven_pins_*' OR tbl_name='coven_pins')",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .unwrap();
            for trigger in triggers {
                writer.batch(&format!("DROP TRIGGER {trigger}")).unwrap();
            }
        });
    }
    let timed = |write: &dyn Fn(&StoreSql)| {
        let started = std::time::Instant::now();
        db.inspect_writer(|writer, _| write(writer));
        started.elapsed()
    };
    let rows = timed(&|writer| {
        writer
            .batch(
                "BEGIN;
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
                   INSERT INTO releases SELECT 'r' || i, 1 FROM n;
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<120000)
                   INSERT INTO release_files(id,release_id,file) SELECT 'f' || i, 'r' || ((i-1)/12+1), 'file f' || i FROM n;",
            )
            .unwrap();
        coven_database_base::internal_schema::pins::store_release_files(writer);
        writer.batch("COMMIT").unwrap();
    });
    let pins = timed(&|writer| coven_database_base::internal_schema::pins::pin_releases(writer));
    (store, db, rows, pins)
}

/// What counting the releases whose files aren't all pinned costs: probing
/// `coven_pins` for every file, against reading the count the app's local
/// triggers keep per release; and what keeping the table and that count
/// costs as files and pins are written.
pub async fn unpinned_releases() {
    let (_store, db, rows, pins) = releases(true).await;
    let (_bare_store, bare, bare_rows, bare_pins) = releases(false).await;
    let count = |db: &StoreDatabase, sql: String| {
        let db = db.clone();
        async move {
            let mut best = std::time::Duration::MAX;
            let mut answer = 0;
            for _ in 0..5 {
                let started = std::time::Instant::now();
                let sql = sql.clone();
                answer = db
                    .read(move |read| {
                        Ok::<_, DbError>(read.query_row(&sql, [], |r| r.get::<_, i64>(0))?)
                    })
                    .await
                    .unwrap();
                best = best.min(started.elapsed());
            }
            (answer, best)
        }
    };
    let probe = "SELECT count(*) FROM releases AS r WHERE r.stored=1
           AND (NOT EXISTS(SELECT 1 FROM release_files AS f WHERE f.release_id=r.id)
                OR EXISTS(SELECT 1 FROM release_files AS f WHERE f.release_id=r.id
                          AND NOT EXISTS(SELECT 1 FROM coven_pins AS p WHERE p.file=f.file)))";
    let (probed, probing) = count(&db, probe.into()).await;
    let (kept, keeping) = count(
        &db,
        "SELECT count(*) FROM release_pins AS p JOIN releases AS r ON r.id=p.release_id
         WHERE (p.pinned<p.files OR p.files=0) AND r.stored=1"
            .into(),
    )
    .await;
    // The view coven_pins was, computed for every probe.
    let source = probe.replace("coven_pins", "_coven_pin_source");
    let mut computing = std::time::Duration::MAX;
    let mut computed = 0;
    for _ in 0..5 {
        let started = std::time::Instant::now();
        computed =
            bare.inspect_writer(|writer, _| writer.query_row(&source, [], |r| r.get(0)).unwrap());
        computing = computing.min(started.elapsed());
    }
    assert_eq!((probed, kept, computed), (1000, 1000, 1000));
    assert!(pins_agree(&db));
    for (metric, time) in [
        ("write_120000_files", rows),
        ("write_120000_files_without_the_table", bare_rows),
        ("write_110000_pins", pins),
        ("write_110000_pins_without_the_table", bare_pins),
        ("probe_the_view", computing),
        ("probe_the_table", probing),
        ("read_the_apps_count", keeping),
    ] {
        report_time(&format!("unpinned_releases/{metric}"), time);
    }
    eprintln!(
        "120,000 files {rows:?}, against {bare_rows:?} without the table and the app's count; \
         110,000 pins {pins:?}, against {bare_pins:?}; probing the view {computing:?}, \
         probing the table {probing:?}, reading the app's count {keeping:?}"
    );
    db.close().await.unwrap();
    bare.close().await.unwrap();
}

/// The bytes a store's database takes once it holds 10,000 rows.
pub async fn store_size() {
    let store = TestStore::new();
    let db = store.schema(
vec![coven_database_base::SyncedTable::new("notes", coven_database_base::RowIdentity::IndependentUuid)],
"CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL,body TEXT NOT NULL)",
).await.unwrap();
    crate::test_support::sql(
        &db,
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
 INSERT INTO notes SELECT printf('00000000-0000-4000-8000-%012x',i),
 'Note ' || i,printf('%0128d',i) FROM n",
    )
    .await
    .unwrap();
    db.close().await.unwrap();
    let bytes = std::fs::metadata(store.database_path()).unwrap().len();
    report_cost("ten_thousand_row_store_bytes", bytes as f64, "count");
    eprintln!("10,000-row store: {bytes} bytes");
}
