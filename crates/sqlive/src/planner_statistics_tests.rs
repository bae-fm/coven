use crate::test_database::{TestDatabase, TestError, TestOptions, TestRead, HANG_GUARD};

/// Scan candidates under a watched folder: every row of a scan holds the
/// same root, so only statistics tell SQLite that a file root finds a few
/// rows and the root all of them.
fn scan_candidates() -> TestDatabase {
    TestDatabase::open_with(
        "CREATE TABLE candidates(root TEXT NOT NULL, path TEXT NOT NULL,
             file_root TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY(root, path));
         CREATE INDEX candidates_file_root ON candidates(file_root)",
        TestOptions { statistics: true, ..TestOptions::default() },
    )
}

/// How each reader plans the lookup of a file root's candidates at its
/// next read.
fn readers_candidate_plans(db: &TestDatabase) -> Vec<String> {
    let mut plans = Vec::new();
    db.with_database(|database| {
        database.each_reader(|reader| {
            let plan = reader
                .read_snapshot(|reader| {
                    Ok::<_, TestError>(TestRead(reader).query(
                        "EXPLAIN QUERY PLAN SELECT path, kind FROM candidates \
                         WHERE root=?1 AND file_root=?2 ORDER BY path",
                        ["root", "folder 7"],
                        |r| r.get::<_, String>(3),
                    )?)
                })
                .unwrap();
            plans.push(plan.join("; "));
        })
    });
    plans
}

/// A table that fills from empty in one session gets its statistics while
/// the database stays open, so every reader, read-only as each is, looks a
/// file root's candidates up by their index instead of reading the whole
/// root in key order (SPEC.md section 10).
#[tokio::test]
async fn a_table_that_fills_in_one_session_gets_statistics_before_close() {
    let db = scan_candidates();
    let mut runs = db.with_database(|database| database.report_statistics_runs());
    let blind = "SEARCH candidates USING INDEX sqlite_autoindex_candidates_1 (root=?)";
    assert!(readers_candidate_plans(&db).iter().all(|plan| plan == blind));
    for batch in 0..3 {
        db.write(&format!(
            "WITH RECURSIVE n(i) AS (VALUES({}) UNION ALL SELECT i+1 FROM n WHERE i<{})
             INSERT INTO candidates SELECT 'root', printf('path %05d', i),
                 printf('folder %d', i / 3), 'valid' FROM n",
            batch * 500,
            batch * 500 + 499
        ))
        .unwrap();
    }
    tokio::time::timeout(HANG_GUARD, runs.recv())
        .await
        .expect("the thread gathers the candidates' statistics")
        .expect("the database stays open");
    let counted: Option<String> = db.host(|writer| {
        writer
            .query("SELECT stat FROM sqlite_stat1 WHERE idx='candidates_file_root'", [], |r| {
                r.get(0)
            })
            .unwrap()
            .pop()
    });
    assert!(counted.is_some(), "no statistics for the candidates");
    let indexed = "SEARCH candidates USING INDEX candidates_file_root (file_root=?)";
    for plan in readers_candidate_plans(&db) {
        assert!(plan.starts_with(indexed), "{plan}");
    }
    db.close();
}

/// Statistics replaced after each table fills count its rows as they are then,
/// though it grew less than the tenfold that has a run count it again: a table
/// with an index, and one with none.
#[test]
fn replaced_statistics_count_the_rows_a_table_has_now() {
    let db = TestDatabase::open_with(
        "CREATE TABLE candidates(root TEXT NOT NULL, path TEXT NOT NULL,
             file_root TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY(root, path));
         CREATE INDEX candidates_file_root ON candidates(file_root);
         CREATE TABLE scans(number INTEGER PRIMARY KEY, started TEXT NOT NULL)",
        TestOptions { statistics: true, ..TestOptions::default() },
    );
    let mut counted = Vec::new();
    for (first, last) in [(0, 499), (500, 1_499)] {
        let numbers = format!(
            "WITH RECURSIVE n(i) AS (VALUES({first}) UNION ALL SELECT i+1 FROM n WHERE i<{last})"
        );
        db.write(&format!(
            "{numbers} INSERT INTO candidates SELECT 'root', printf('path %05d', i),
                 printf('folder %d', i / 3), 'valid' FROM n"
        ))
        .unwrap();
        db.write(&format!("{numbers} INSERT INTO scans SELECT i, 'then' FROM n")).unwrap();
        db.with_database(|database| database.replace_statistics()).unwrap();
        counted.push(db.host(|writer| {
            writer
                .query(
                    "SELECT stat FROM sqlite_stat1
                     WHERE tbl='scans' OR idx='candidates_file_root' ORDER BY tbl",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .unwrap()
        }));
    }
    assert_eq!(counted, [["500 3", "500"], ["1500 3", "1500"]]);
    let indexed = "SEARCH candidates USING INDEX candidates_file_root (file_root=?)";
    for plan in readers_candidate_plans(&db) {
        assert!(plan.starts_with(indexed), "{plan}");
    }
    db.close();
}

/// A check takes SQLite's write lock: `PRAGMA optimize` does for two tables or
/// more, though it only names what it would analyze. SQLite refuses at once a
/// write that has read and then asks for that lock while another connection
/// holds it, so such a write at any step of a check must not be refused.
#[test]
fn a_write_that_reads_first_is_not_refused_during_a_check() {
    let db = TestDatabase::open_with(
        "CREATE TABLE notes(id INTEGER PRIMARY KEY); CREATE TABLE tags(id INTEGER PRIMARY KEY)",
        TestOptions { statistics: true, ..TestOptions::default() },
    );
    let writer = db.with_database(|database| database.weak_writer());
    let (step, steps) = std::sync::mpsc::channel();
    db.with_database(|database| {
        database.run_statistics_with_steps(move || {
            let writer = writer.upgrade().expect("the database is open");
            let wrote = writer.try_lock().ok().map(|writer| {
                writer.discarded_transaction(|writer| {
                    writer.query("SELECT id FROM notes", [], |r| r.get::<_, i64>(0))?;
                    writer.batch("INSERT INTO tags DEFAULT VALUES")?;
                    Ok::<_, TestError>(())
                })
            });
            step.send(wrote.and_then(Result::err).map(|error| error.to_string())).unwrap();
        })
    })
    .unwrap();
    let refusals: Vec<_> = steps.try_iter().collect();
    assert!(!refusals.is_empty(), "the check ran no step");
    assert_eq!(refusals.into_iter().flatten().next(), None);
    db.close();
}
