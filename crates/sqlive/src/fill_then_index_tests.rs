use super::{trigger_event, TriggerEvent, FEWEST_ROWS};
use crate::connection::HostSql;
use crate::sqlite_settings::SqliteSettings;
use crate::test_database::{options, TestDatabase, TestError, TestOptions, HANG_GUARD};
use crate::{Error, NoPolicy};
use panic_as_error::locks::lock_unpoisoned;
use std::cmp::Ordering;
use std::sync::Mutex;
use std::thread::ThreadId;

/// `t` has an index of each kind that an app can make, and its key's own.
const SCHEMA: &str = "
CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, place INTEGER NOT NULL);
CREATE INDEX T_Title ON T(title);
CREATE UNIQUE INDEX \"t place\" ON t(place);
CREATE INDEX t_early ON t(place) WHERE place<5;
CREATE INDEX t_lower ON t(lower(title));";

/// The names and SQL of the indexes of `t`, in the schema's order.
fn indexes(db: &HostSql<NoPolicy>) -> Vec<(String, Option<String>)> {
    db.query(
        "SELECT name,sql FROM main.sqlite_schema WHERE type='index' AND tbl_name='t' ORDER BY rowid",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

/// The names of the indexes of `t` that have SQL of their own.
fn made(db: &HostSql<NoPolicy>) -> Vec<String> {
    indexes(db).into_iter().filter(|(_, sql)| sql.is_some()).map(|(name, _)| name).collect()
}

/// Put `rows` rows in `t`, whose places start at `first`.
fn fill(db: &HostSql<NoPolicy>, first: i64, rows: i64) {
    db.execute(
        "WITH RECURSIVE n(i) AS (SELECT ?1 UNION ALL SELECT i+1 FROM n WHERE i+1<?1+?2)
         INSERT INTO t SELECT 'key '||i,'Title '||i,i FROM n",
        [first, rows],
    )
    .unwrap();
}

fn threads(db: &HostSql<NoPolicy>) -> i64 {
    db.query_row("PRAGMA threads", [], |r| r.get(0)).unwrap()
}

/// The indexes with SQL that `t` has while a fill of `rows` rows runs. The
/// ones it has after are those it had before.
fn during(db: &TestDatabase, rows: u64) -> Vec<String> {
    db.host(|writer| {
        let before = indexes(writer);
        let during = writer
            .transaction(|db| db.fill_then_index(&["t"], rows, |db| Ok::<_, TestError>(made(db))))
            .unwrap();
        let mut after = indexes(writer);
        after.sort();
        let mut sorted = before;
        sorted.sort();
        assert_eq!(after, sorted);
        during
    })
}

/// A store whose schema the open checked against the build's refuses other
/// changes of its schema, and fills its tables all the same.
#[test]
fn the_indexes_come_back_as_they_were_with_the_new_rows() {
    let db = TestDatabase::open_with(SCHEMA, TestOptions::default().checking(SCHEMA));
    db.host(|writer| {
        let before = indexes(writer);
        writer
            .transaction(|db| {
                fill(db, 0, 2);
                db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                    assert_eq!(made(db), Vec::<String>::new());
                    let refused = db.batch("DROP INDEX main.sqlite_autoindex_t_1; ");
                    assert!(refused.is_err());
                    assert!(matches!(
                        db.batch("CREATE INDEX t_more ON t(title)"),
                        Err(Error::StatementForbidden { .. })
                    ));
                    fill(db, 2, 8);
                    Ok::<_, TestError>(())
                })
            })
            .unwrap();
        assert_eq!(indexes(writer), before);
        let checked: String = writer.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(checked, "ok");
    });
    db.close();
}

#[test]
fn a_table_with_as_many_rows_as_come_in_keeps_its_indexes() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        writer
            .transaction(|db| {
                fill(db, 0, 8);
                Ok::<_, TestError>(())
            })
            .unwrap()
    });
    db.host(|writer| writer.test_fill_without_indexes_from(0));
    assert_eq!(during(&db, 8), ["T_Title", "t place", "t_early", "t_lower"]);
    assert_eq!(during(&db, 9), Vec::<String>::new());
    db.close();
}

/// A fill of few rows leaves the schema as it is, so no connection prepares a
/// statement again.
#[test]
fn a_small_fill_leaves_the_schema_alone() {
    let db = TestDatabase::open(SCHEMA);
    let changes = || db.host(|writer| writer.schema_cookie().unwrap());
    let before = changes();
    assert_eq!(during(&db, FEWEST_ROWS - 1), ["T_Title", "t place", "t_early", "t_lower"]);
    assert_eq!(changes(), before);
    assert_eq!(during(&db, FEWEST_ROWS), Vec::<String>::new());
    assert_ne!(changes(), before);
    db.close();
}

/// SQLite searches the referring table by a key's column as rows go into the
/// referred one, while the key is unsatisfied: the table itself here, whose
/// rows go in before the rows they name.
#[test]
fn an_index_that_a_key_of_the_filled_tables_refers_by_stays() {
    let db = TestDatabase::open(
        "CREATE TABLE folder(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES Folder(id),
           owner INTEGER REFERENCES person(id), name TEXT);
         CREATE TABLE person(id INTEGER PRIMARY KEY);
         CREATE INDEX folder_parent ON folder(Parent, name);
         CREATE INDEX folder_owner ON folder(owner);
         CREATE INDEX folder_name ON folder(name, parent);",
    );
    let during = |filled: &'static [&'static str]| {
        db.host(|writer| {
            writer
                .transaction(|db| {
                    db.fill_then_index(filled, FEWEST_ROWS, |db| {
                        db.query(
                            "SELECT name FROM main.sqlite_schema WHERE type='index' ORDER BY name",
                            [],
                            |r| r.get::<_, String>(0),
                        )
                    })
                })
                .unwrap()
        })
    };
    assert_eq!(during(&["folder"]), ["folder_parent"]);
    assert_eq!(during(&["folder", "person"]), ["folder_owner", "folder_parent"]);
    db.close();
}

#[test]
fn a_table_with_an_insert_trigger_keeps_its_indexes() {
    let db = TestDatabase::open(&format!(
        "{SCHEMA} CREATE TABLE log(place INTEGER PRIMARY KEY);
         CREATE TRIGGER \"t on\" AFTER INSERT ON T BEGIN INSERT INTO log VALUES(new.place); END;"
    ));
    assert_eq!(during(&db, FEWEST_ROWS), ["T_Title", "t place", "t_early", "t_lower"]);
    db.close();
}

/// No row that goes in runs a trigger on another change, such as a guard on
/// updates that a host puts on each table of the connection.
#[test]
fn a_table_with_other_triggers_fills_without_its_indexes() {
    let db = TestDatabase::open(&format!(
        "{SCHEMA} CREATE TABLE log(place INTEGER PRIMARY KEY);
         CREATE TRIGGER t_moved UPDATE OF title, place ON t BEGIN INSERT INTO log VALUES(new.place); END;
         CREATE TRIGGER t_gone AFTER DELETE ON t BEGIN INSERT INTO log VALUES(old.place); END;"
    ));
    db.host(|writer| {
        writer
            .batch("CREATE TEMP TRIGGER guard BEFORE UPDATE ON main.t BEGIN SELECT 1; END")
            .unwrap();
    });
    assert_eq!(during(&db, FEWEST_ROWS), Vec::<String>::new());
    db.close();
}

/// SQLite looks for the parent key's index at an insert into the parent.
#[test]
fn an_index_that_a_foreign_key_refers_to_stays() {
    let db = TestDatabase::open(&format!(
        "{SCHEMA} CREATE TABLE pin(id INTEGER PRIMARY KEY,
           place INTEGER REFERENCES T(Place) ON UPDATE CASCADE ON DELETE CASCADE);"
    ));
    assert_eq!(during(&db, FEWEST_ROWS), ["t place", "t_early"]);
    db.host(|writer| {
        writer
            .transaction(|db| {
                db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                    fill(db, 0, 8);
                    Ok::<_, TestError>(())
                })
            })
            .unwrap()
    });
    db.close();
}

/// A caller that drops the failure of a fill can't commit the tables without
/// their indexes.
#[test]
fn a_failed_fill_ends_the_transaction() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        let before = indexes(writer);
        let committed = writer.transaction(|db| {
            let filled = db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                fill(db, 0, 1);
                Err::<(), _>(TestError::from(Error::TransactionEnded))
            });
            assert!(filled.is_err());
            Ok::<_, TestError>(())
        });
        assert!(committed.is_err());
        assert_eq!(indexes(writer), before);
        let rows: i64 = writer.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(rows, 0);
    });
    db.write("INSERT INTO t VALUES('a','A',1)").unwrap();
    db.close();
}

/// SQLite forgets an index's statistics with the index. The thread that keeps
/// them gathers them once the fill commits.
#[tokio::test]
async fn a_filled_tables_indexes_get_statistics() {
    let db =
        TestDatabase::open_with(SCHEMA, TestOptions { statistics: true, ..TestOptions::default() });
    let mut runs = db.with_database(|database| database.report_statistics_runs());
    db.host(|writer| {
        writer
            .transaction(|db| {
                db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                    fill(db, 0, 1_000);
                    Ok::<_, TestError>(())
                })
            })
            .unwrap()
    });
    tokio::time::timeout(HANG_GUARD, runs.recv())
        .await
        .expect("the thread gathers the statistics")
        .expect("the database stays open");
    let counted: String = db.value("SELECT stat FROM sqlite_stat1 WHERE idx='T_Title'");
    assert_eq!(counted, "1000 1");
    db.close();
}

/// Note the calling thread in `threads`, and compare two entries.
fn noting(threads: &Mutex<Vec<ThreadId>>, left: &str, right: &str) -> Ordering {
    let thread = std::thread::current().id();
    let mut threads = lock_unpoisoned(threads);
    if !threads.contains(&thread) {
        threads.push(thread);
    }
    left.cmp(right)
}

/// How many threads compared entries in `noted`, which notes them in
/// `compared_on`, as a fill made an index of more rows than a sort keeps in
/// memory at once, on a connection whose app chose `threads`.
fn sorting_threads(
    chosen: Option<u32>,
    noted: fn(&str, &str) -> Ordering,
    compared_on: &Mutex<Vec<ThreadId>>,
) -> usize {
    const NOTED: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT COLLATE noted);
         CREATE INDEX t_name ON t(name);";
    let settings = SqliteSettings { threads: chosen, ..SqliteSettings::default() };
    let options = TestOptions { collations: vec![("noted", noted)], ..options(settings) };
    let db = TestDatabase::open_with(NOTED, options);
    db.host(|writer| {
        writer
            .transaction(|db| {
                db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                    db.execute(
                        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                         INSERT INTO t
                         SELECT i, printf('%08d %064d', (i*7919) % 100003, i) FROM n",
                        [i64::try_from(FEWEST_ROWS).unwrap()],
                    )?;
                    lock_unpoisoned(compared_on).clear();
                    Ok::<_, TestError>(())
                })
            })
            .unwrap();
        let checked: String = writer.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(checked, "ok");
        assert_eq!(threads(writer), 0);
    });
    db.close();
    let sorted_on = lock_unpoisoned(compared_on).len();
    sorted_on
}

/// Helper threads sort an index, calling a host's collation from each.
#[test]
fn helper_threads_sort_where_the_app_left_threads_unset() {
    static COMPARED_ON: Mutex<Vec<ThreadId>> = Mutex::new(Vec::new());
    fn noted(left: &str, right: &str) -> Ordering {
        noting(&COMPARED_ON, left, right)
    }
    let sorted_on = sorting_threads(None, noted, &COMPARED_ON);
    assert!(sorted_on > 1, "{sorted_on} threads");
}

#[test]
fn no_helper_thread_sorts_where_the_app_chose_none() {
    static COMPARED_ON: Mutex<Vec<ThreadId>> = Mutex::new(Vec::new());
    fn noted(left: &str, right: &str) -> Ordering {
        noting(&COMPARED_ON, left, right)
    }
    assert_eq!(sorting_threads(Some(0), noted, &COMPARED_ON), 1);
}

/// Fill `t`, which holds no row, with `rows` on a connection whose app chose
/// `threads`, and check that the connection has `kept` after, whether the
/// fill `made` its indexes again or failed at one.
fn threads_after_a_fill(chosen: Option<u32>, kept: i64, rows: &str, made: bool) {
    let settings = SqliteSettings { threads: chosen, ..SqliteSettings::default() };
    let db = TestDatabase::open_with(SCHEMA, options(settings));
    db.host(|writer| {
        let filled = writer.transaction(|db| {
            db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                db.batch(&format!("INSERT INTO t VALUES{rows}"))?;
                Ok::<_, TestError>(())
            })
        });
        assert_eq!(filled.is_ok(), made);
        assert_eq!(threads(writer), kept);
    });
    db.close();
}

/// Rows with places of their own, which the unique index takes.
const APART: &str = "('a','A',1),('b','B',2)";

/// Rows of one place, which the unique index can't be made of.
const AT_ONE_PLACE: &str = "('c','C',3),('d','D',3)";

#[test]
fn a_fill_leaves_no_thread_where_the_app_left_threads_unset() {
    threads_after_a_fill(None, 0, APART, true);
}

#[test]
fn a_failed_index_leaves_no_thread_where_the_app_left_threads_unset() {
    threads_after_a_fill(None, 0, AT_ONE_PLACE, false);
}

#[test]
fn a_fill_keeps_the_apps_threads() {
    threads_after_a_fill(Some(1), 1, APART, true);
}

#[test]
fn a_failed_index_keeps_the_apps_threads() {
    threads_after_a_fill(Some(1), 1, AT_ONE_PLACE, false);
}

/// A write holds the schema cookie, which a fill in it changes.
#[test]
fn a_fill_in_a_write_leaves_no_earlier_cookie_held() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        writer
            .write_with(
                |_, _| Ok::<_, TestError>(()),
                |db, _, ()| {
                    let held = db.app_schema_cookie().unwrap();
                    db.fill_then_index(&["t"], FEWEST_ROWS, |_| Ok::<_, TestError>(()))?;
                    let cookie = db.schema_cookie().unwrap();
                    assert_ne!(cookie, held);
                    assert_eq!(db.app_schema_cookie().unwrap(), cookie);
                    Ok(())
                },
            )
            .unwrap();
    });
    db.close();
}

/// Dropping an index deletes its statistics, which no write's capture takes for
/// a change of data: neither the session's, nor the hook's of a streamed write.
#[test]
fn a_fill_drops_an_index_that_has_statistics() {
    let db = TestDatabase::open(SCHEMA);
    db.host(|writer| {
        writer
            .transaction(|db| {
                fill(db, 0, 4);
                Ok::<_, TestError>(())
            })
            .unwrap();
        let filled = |db: &HostSql<NoPolicy>, first| {
            db.fill_then_index(&["t"], FEWEST_ROWS, |db| {
                fill(db, first, 4);
                Ok::<_, TestError>(())
            })
        };
        writer.batch("ANALYZE").unwrap();
        writer.transaction(|db| filled(db, 4)).unwrap();
        writer.batch("ANALYZE").unwrap();
        writer.stream_transaction(|db| filled(db, 8)).unwrap();
    });
    db.close();
}

/// Two triggers that keep `kept` from `t`, and one that keeps `other`.
const TRIGGERS: &str = "
CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE kept(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE other(id TEXT NOT NULL PRIMARY KEY);
CREATE TRIGGER t_in AFTER INSERT ON t BEGIN INSERT INTO kept VALUES(new.id); END;
CREATE TRIGGER \"t other\" AFTER INSERT ON t BEGIN INSERT INTO other VALUES(new.id); END;
CREATE TRIGGER T_Out AFTER DELETE ON t BEGIN DELETE FROM kept WHERE id=old.id; END;";

/// The names and SQL of the triggers of the main schema, in its order.
fn triggers(db: &HostSql<NoPolicy>) -> Vec<(String, String)> {
    db.query(
        "SELECT name,sql FROM main.sqlite_schema WHERE type='trigger' ORDER BY rowid",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

fn ids(db: &HostSql<NoPolicy>, table: &str) -> Vec<String> {
    db.query(&format!("SELECT id FROM {table} ORDER BY id"), [], |r| r.get(0)).unwrap()
}

#[test]
fn dropped_triggers_run_for_no_row_and_come_back() {
    let db = TestDatabase::open_with(TRIGGERS, TestOptions::default().checking(TRIGGERS));
    db.host(|writer| {
        let before = triggers(writer);
        writer
            .transaction(|db| {
                db.without_triggers(&["T_IN", "t_out"], |db| {
                    let during: Vec<_> = triggers(db).into_iter().map(|(name, _)| name).collect();
                    assert_eq!(during, ["t other"]);
                    assert!(matches!(
                        db.batch("DROP TABLE other"),
                        Err(Error::StatementForbidden { .. })
                    ));
                    db.execute("INSERT INTO t VALUES('a')", [])?;
                    Ok::<_, TestError>(())
                })
            })
            .unwrap();
        assert_eq!(ids(writer, "kept"), Vec::<String>::new());
        assert_eq!(ids(writer, "other"), ["a"]);
        // `t other` was made after `t_in`, so it is made again after it.
        assert_eq!(triggers(writer), before);
        writer
            .transaction(|db| {
                db.execute("INSERT INTO t VALUES('b')", [])?;
                Ok::<_, TestError>(())
            })
            .unwrap();
        assert_eq!(ids(writer, "kept"), ["b"]);
    });
    db.close();
}

#[test]
fn a_failed_run_without_triggers_ends_the_transaction() {
    let db = TestDatabase::open(TRIGGERS);
    db.host(|writer| {
        let before = triggers(writer);
        let committed = writer.transaction(|db| {
            let ran = db.without_triggers(&["t_in"], |db| {
                db.execute("INSERT INTO t VALUES('a')", [])?;
                Err::<(), _>(TestError::from(Error::TransactionEnded))
            });
            assert!(ran.is_err());
            Ok::<_, TestError>(())
        });
        assert!(committed.is_err());
        assert_eq!(triggers(writer), before);
        assert_eq!(ids(writer, "t"), Vec::<String>::new());
    });
    db.close();
}

/// A temporary table of a table's name would take an unqualified trigger.
#[test]
fn a_trigger_comes_back_on_the_main_table_that_a_temporary_one_hides() {
    let db = TestDatabase::open(TRIGGERS);
    db.host(|writer| {
        writer.batch("CREATE TEMP TABLE t(id TEXT PRIMARY KEY)").unwrap();
        writer
            .transaction(|db| db.without_triggers(&["t_in"], |_| Ok::<_, TestError>(())))
            .unwrap();
        writer
            .transaction(|db| {
                db.execute("INSERT INTO main.t VALUES('a')", [])?;
                Ok::<_, TestError>(())
            })
            .unwrap();
        assert_eq!(ids(writer, "kept"), ["a"]);
    });
    db.close();
}

#[test]
fn an_event_is_read_before_the_triggers_table() {
    for (sql, event) in [
        ("CREATE TRIGGER a AFTER INSERT ON t BEGIN SELECT 1; END", TriggerEvent::Insert),
        ("CREATE TRIGGER a BEFORE UPDATE OF x, y ON t BEGIN SELECT 1; END", TriggerEvent::Update),
        ("CREATE TRIGGER \"insert\" DELETE ON t BEGIN SELECT 1; END", TriggerEvent::Delete),
        (
            "CREATE TRIGGER a INSTEAD OF DELETE ON v BEGIN INSERT INTO t VALUES(1); END",
            TriggerEvent::Delete,
        ),
    ] {
        assert_eq!(trigger_event(sql).unwrap(), Some(event), "{sql}");
    }
}
