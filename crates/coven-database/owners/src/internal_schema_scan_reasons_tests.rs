//! Every internal statement's query plan, against a populated schema, scans
//! only what `internal_schema_scan_reasons.rs` names, and each reason it
//! names, every alternative of its pattern included, still allows a scan;
//! and the tables coven's triggers keep agree with what they keep, however
//! that schema was filled.

use crate::database::tests::builder::internal_schema::scans::{reason, Statement};

/// coven-database's folder, from the owners part's, where the test runs:
/// cargo and Bazel both set it, and the folder the crate compiled in may be
/// gone (a Bazel sandbox).
fn database_folder() -> std::path::PathBuf {
    std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"))
        .join("..")
}

/// Every shipping source file of coven-database's four parts, in their
/// folders. The folders of tests and of test support are test code.
fn source_files() -> Vec<std::path::PathBuf> {
    fn walk(folder: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                let name = path.file_name().unwrap().to_str().unwrap();
                if name != "test_support" && !name.ends_with("_tests") {
                    walk(&path, files);
                }
            } else {
                files.push(path);
            }
        }
    }
    let mut files = Vec::new();
    for part in ["base", "domains", "transactions", "owners"] {
        walk(&database_folder().join(part).join("src"), &mut files);
    }
    files
}

#[path = "internal_schema_scan_literals.rs"]
mod literals;
use sqlive::rusqlite::Connection;
use std::collections::BTreeSet;

/// A populated internal schema the plan checks explain every statement
/// against.
mod fixture {
    use sqlive::rusqlite::{
        fallible_iterator::FallibleIterator, functions::FunctionFlags, Batch, Connection,
    };
    use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

    /// The populated schema, which the test process fills once, lent to one
    /// test at a time. What the test changes rolls back as it ends.
    pub(super) struct Populated(MutexGuard<'static, Connection>);

    pub(super) fn populated() -> Populated {
        static FILLED: LazyLock<Mutex<Connection>> = LazyLock::new(|| Mutex::new(fill()));
        // A test that failed left nothing behind: its changes rolled back as
        // it unwound.
        let db = FILLED.lock().unwrap_or_else(PoisonError::into_inner);
        db.execute_batch("BEGIN").unwrap();
        Populated(db)
    }

    impl std::ops::Deref for Populated {
        type Target = Connection;

        fn deref(&self) -> &Connection {
            &self.0
        }
    }

    impl Drop for Populated {
        fn drop(&mut self) {
            self.0.execute_batch("ROLLBACK").unwrap();
        }
    }

    /// Thousands of rows, shared devices/audiences, multiple cells per row and
    /// nullable/partial-index cases; singleton tables retain their real constraints.
    fn fill() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
        db.create_scalar_function("counter", 1, flags, |ctx| {
            Ok(ctx.get::<i64>(0)?.to_be_bytes().to_vec())
        })
        .unwrap();
        // These expressions only need to prepare, never execute, in EXPLAIN.
        db.create_scalar_function("_coven_loss_order", 2, flags, |_| Ok(Vec::<u8>::new())).unwrap();
        for (name, arguments) in [
            ("_coven_unix_ms", 1),
            ("_coven_unix_seconds", 1),
            ("_coven_unix_nanos", 1),
            ("_coven_request_member", 1),
            ("_coven_request_joiner", 1),
            ("coven_key", -1),
            ("_coven_file_id", 1),
            ("_coven_file_of_key", 1),
            ("_coven_stored_device", 1),
            ("coven_file_device", 1),
            ("_coven_stored_object", 1),
            ("_coven_stored_object_path", 1),
            ("coven_file_device", 1),
            ("_coven_sync_state", coven_database_domains::sql::sync_facts::FACTS),
            ("_coven_upload_phase", coven_database_domains::sql::sync_facts::UPLOAD_PHASE_FACTS),
        ] {
            db.create_scalar_function(name, arguments, flags, |_| Ok(Vec::<u8>::new())).unwrap();
        }
        // The pending records' triggers call these when the fixture inserts
        // its records. Those records name no subject or reason, so coven's
        // own `_coven_variant_kind` and `_coven_json_bytes` return NULL for
        // them, and these stand-ins return NULL too.
        for name in ["_coven_variant_kind", "_coven_json_bytes"] {
            db.create_scalar_function(name, 1, flags, |_| Ok(sqlive::rusqlite::types::Value::Null))
                .unwrap();
        }
        // Like coven's own, this varies, so SQLite never evaluates it while
        // planning a statement.
        db.create_scalar_function("_coven_device", 0, FunctionFlags::SQLITE_UTF8, |_| {
            Ok(Vec::<u8>::new())
        })
        .unwrap();
        sqlive::Setup::on_test_connection(
            &db,
            coven_database_base::app_policy::CovenPolicy::new(&[]),
            |setup| {
                coven_database_domains::sql::memory_facts::ProcessFacts::new(
                    coven_database_base::store_failure::StoreHandle::recording_all(
                        coven_foundation::task::HeardBugs::shared(),
                    ),
                    &coven_database_base::app_host_tables::AppHostTables::default(),
                )?
                .register(setup)
            },
        )
        .unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA automatic_index=OFF;").unwrap();
        let schema = coven_database_base::internal_schema::initial_schema();
        let mut migration = Batch::new(&db, &schema);
        while let Some(mut statement) = migration.next().unwrap() {
            // Initial schema DDL may scan: it runs once, before the store has rows.
            let sql = statement.expanded_sql().unwrap();
            let mut explain = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let mut plans = explain.raw_query();
            while plans.next().unwrap().is_some() {}
            statement.execute([]).unwrap();
        }
        db.execute_batch(&super::source::staging_schema()).unwrap();
        db.execute_batch(
    "BEGIN;
     -- Each domain fills its own tables, parents and children in any order:
     -- the transaction's rows answer to their foreign keys as it commits.
     PRAGMA defer_foreign_keys=ON;
     CREATE TEMP TABLE fixture AS
     WITH RECURSIVE numbers(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM numbers WHERE i<4096)
     SELECT i, counter(i) AS n, counter((i-1)%64+1) AS device,
            'table_' || ((i-1)%32) AS tab, 'audience_' || ((i-1)%64) AS audience,
            CAST(printf('%032d',i) AS BLOB) AS key,
            printf('00000000-0000-0000-0000-%012d',i) AS member FROM numbers;
     INSERT INTO coven_files SELECT 'file_' || i,audience,1,zeroblob(32),'device 1','files' FROM fixture;
     INSERT INTO _coven_install_fixture SELECT key,audience,counter(1),device,n,1,x'00',device,n,key,audience,counter(1) FROM fixture;
     INSERT INTO _coven_install_generations SELECT tab,key,audience,counter(1),device,n FROM fixture;
     INSERT INTO _coven_install_parts SELECT CAST(device || n AS BLOB),audience,x'00' FROM fixture;
     INSERT INTO _coven_install_authored SELECT CAST(device || n AS BLOB),audience,tab,key,x'00',NULL,NULL FROM fixture;
     INSERT INTO _coven_install_before SELECT tab,key,audience,i%2 FROM fixture;
     INSERT INTO _coven_install_region SELECT tab,key,audience FROM fixture WHERE i%16=0;
     INSERT INTO _coven_download_replaced SELECT DISTINCT audience FROM fixture WHERE i<=4;
     INSERT INTO _coven_received_records SELECT CAST(device || n AS BLOB),audience,tab,key,x'00' FROM fixture;
"
    ).unwrap();
        // Each domain fills its own tables from the same rows.
        coven_database_domains::store::store_state_tables::fill_for_plans(&db);
        coven_database_domains::history::published::fill_for_plans(&db);
        coven_database_domains::sending::claim::fill_for_plans(&db);
        coven_database_domains::merge::loss_record::fill_for_plans(&db);
        coven_database_domains::history::write_sources::fill_for_plans(&db);
        coven_database_domains::history::forget_records::fill_for_plans(&db);
        coven_database_domains::store::ownership::fill_for_plans(&db);
        crate::database::file_database::cache::tests::fill_for_plans(&db);
        coven_database_domains::files::file_removals::fill_for_plans(&db);
        coven_database_base::user_file::fill_for_plans(&db);
        coven_database_base::migration_records::fill_for_plans(&db);
        coven_database_base::pending::fill_for_plans(&db);
        coven_database_domains::sending::provider_access::fill_for_plans(&db);
        coven_database_base::object_removals::fill_for_plans(&db);
        coven_database_base::sequence::fill_for_plans(&db);
        coven_database_transactions::migrations::raise_capture::fill_for_plans(&db);
        crate::database::tests::operations::fill_for_plans(&db);
        crate::database::file_retention::tests::fill_for_plans(&db);
        coven_database_domains::files::file_queue::fill_for_plans(&db);
        crate::database::library_bytes::tests::fill_for_plans(&db);
        coven_database_domains::sending::operation::fill_for_plans(&db);
        coven_database_domains::merge::write_commit::fill_for_plans(&db);
        coven_database_domains::merge::file_protection::fill_for_plans(&db);
        crate::database::file_database::copies::tests::fill_for_plans(&db);
        coven_database_base::row_queries::fill_for_plans(&db);
        coven_database_transactions::migrations::captured_changes::fill_for_plans(&db);
        coven_database_transactions::migrations::migration_receive::fill_for_plans(&db);
        coven_database_base::reload_gate::fill_for_plans(&db);
        coven_database_base::file_moves::fill_for_plans(&db);
        coven_database_domains::files::file_pins::fill_for_plans(&db);
        coven_database_base::file_table::fill_for_plans(&db);
        coven_database_base::device_reset::fill_for_plans(&db);
        coven_database_domains::sending::upload::fill_for_plans(&db);
        coven_database_base::retry::fill_for_plans(&db);
        coven_database_transactions::slots::write_boundary::fill_for_plans(&db);
        coven_database_base::source_names::fill_for_plans(&db);
        coven_database_domains::sql::sql_versions::fill_for_plans(&db);
        coven_database_domains::merge::written_values::fill_for_plans(&db);
        coven_database_base::write_headers::fill_for_plans(&db);
        coven_database_transactions::slots::sequence_apply::fill_for_plans(&db);
        coven_database_domains::history::authorship::fill_for_plans(&db);
        db.execute_batch("DROP TABLE fixture; COMMIT;").unwrap();
        let violations: i64 = db
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(violations, 0);
        let tables: Vec<String> = db
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB '_coven_*'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<sqlive::rusqlite::Result<_>>()
            .unwrap();
        for table in tables {
            let count: i64 =
                db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)).unwrap();
            match table.as_str() {
                "_coven_store"
                | "_coven_published"
                | "_coven_migration_prefix"
                | "_coven_sequence"
                | "_coven_forgotten"
                | "_coven_snapshot_reservation"
                | "_coven_snapshot_schema"
                | "_coven_device_reset"
                | "_coven_device_id_in_use"
                | "_coven_upload_pause"
                | "_coven_unmetered_only"
                | "_coven_write_pause"
                | "_coven_claim_journal"
                | "_coven_sync_record" => {
                    assert_eq!(count, 1)
                }
                _ => assert!(count >= 4096, "populate {table} before explaining its queries"),
            }
        }
        db
    }

    #[tokio::test]
    #[ignore = "one database-size measurement, run explicitly"]
    async fn ten_thousand_row_store_size() {
        let store = crate::test_support::TestStore::new();
        let db = store.schema(
    vec![coven_database_base::SyncedTable::new("notes", coven_database_base::RowIdentity::IndependentUuid)],
    "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL,body TEXT NOT NULL)",
    ).await.unwrap();
        crate::write::tests::sql(
            &db,
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
     INSERT INTO notes SELECT printf('00000000-0000-4000-8000-%012x',i),
     'Note ' || i,printf('%0128d',i) FROM n",
        )
        .await
        .unwrap();
        db.close().await.unwrap();
        let bytes = std::fs::metadata(store.database_path()).unwrap().len();
        crate::test_utils::report_cost("ten_thousand_row_store_bytes", bytes as f64, "count");
        eprintln!("10,000-row store: {bytes} bytes");
    }
}

#[path = "internal_schema_scan_source.rs"]
mod source;

/// Coven's triggers keep `coven_pins` what `_coven_pin_source` says, however
/// the tables behind it were filled: the fixture writes each of them in turn.
#[test]
fn the_pins_table_holds_what_its_source_says() {
    let db = fixture::populated();
    let differ = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
    let kept = differ("SELECT count(*) FROM coven_pins");
    assert!(kept > 0);
    assert_eq!(
        differ("SELECT count(*) FROM (SELECT * FROM coven_pins EXCEPT SELECT * FROM _coven_pin_source)"),
        0
    );
    assert_eq!(
        differ("SELECT count(*) FROM (SELECT * FROM _coven_pin_source EXCEPT SELECT * FROM coven_pins)"),
        0
    );
}

/// Coven's triggers keep `coven_pin_requests` the files `_coven_pin_requests`
/// holds, however the table was filled.
#[test]
fn the_pin_requests_table_holds_what_coven_keeps() {
    let db = fixture::populated();
    let differ = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
    assert!(differ("SELECT count(*) FROM coven_pin_requests") > 0);
    for (from, to) in [
        ("coven_pin_requests", "_coven_pin_requests"),
        ("_coven_pin_requests", "coven_pin_requests"),
    ] {
        assert_eq!(
            differ(&format!(
                "SELECT count(*) FROM (SELECT file FROM {from} EXCEPT SELECT file FROM {to})"
            )),
            0,
            "{from} beyond {to}"
        );
    }
}

/// Coven's triggers keep `coven_moves` each file `_coven_move_files` lists,
/// with its move's state, however the tables were filled.
#[test]
fn the_moves_table_holds_what_coven_keeps() {
    let db = fixture::populated();
    let differ = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
    assert!(differ("SELECT count(*) FROM coven_moves") > 0);
    let kept = "SELECT l.move,m.state,l.file FROM _coven_move_files AS l
        JOIN _coven_moves AS m ON m.id=l.move";
    let shown = "SELECT move,state,file FROM coven_moves";
    for (from, to) in [(shown, kept), (kept, shown)] {
        assert_eq!(
            differ(&format!("SELECT count(*) FROM ({from} EXCEPT {to})")),
            0,
            "{from} beyond {to}"
        );
    }
}

/// Coven's triggers keep `coven_pending` equal to `_coven_pending_source`
/// after the fixture fills the tables behind it, and after the domains'
/// test functions update and delete uploads, their files, stored files and
/// records.
#[test]
fn the_pending_table_holds_what_its_source_says() {
    // The table's own key, `id`, isn't a column of its source.
    const COLUMNS: &str =
        "record,file,position,cause,move,operation,subject_kind,reason_kind,original_path";
    let db = fixture::populated();
    let differ = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
    let agrees = || {
        for (from, to) in
            [("coven_pending", "_coven_pending_source"), ("_coven_pending_source", "coven_pending")]
        {
            assert_eq!(
                differ(&format!(
                    "SELECT count(*) FROM (SELECT {COLUMNS} FROM {from}
                     EXCEPT SELECT {COLUMNS} FROM {to})"
                )),
                0,
                "{from} has rows that {to} lacks"
            );
        }
    };
    assert!(differ("SELECT count(*) FROM coven_pending WHERE file IS NOT NULL") > 0);
    agrees();
    coven_database_domains::files::file_queue::change_for_plans(&db);
    coven_database_domains::merge::file_protection::change_for_plans(&db);
    coven_database_base::pending::change_for_plans(&db);
    agrees();
}

/// Coven's triggers keep `coven_upload_queue` the files `coven_uploads`
/// lists, however the tables behind it were filled.
#[test]
fn the_upload_queue_table_holds_what_coven_uploads_lists() {
    let db = fixture::populated();
    let differ = |sql: &str| -> i64 { db.query_row(sql, [], |r| r.get(0)).unwrap() };
    assert!(differ("SELECT count(*) FROM coven_upload_queue") > 0);
    for (from, to) in
        [("coven_upload_queue", "coven_uploads"), ("coven_uploads", "coven_upload_queue")]
    {
        assert_eq!(
            differ(&format!(
                "SELECT count(*) FROM (SELECT file,position FROM {from}
                 EXCEPT SELECT file,position FROM {to})"
            )),
            0,
            "{from} beyond {to}"
        );
    }
}

#[test]
fn internal_query_plans() {
    let db = fixture::populated();
    let statements = source::statements(&db);
    assert!(statements.len() > 300, "internal SQL inventory unexpectedly empty");
    let mut used = BTreeSet::new();
    // Unique indexes also enforce integrity when EQP does not name them.
    let indexes: BTreeSet<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='index' AND sql LIKE 'CREATE INDEX %'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<sqlive::rusqlite::Result<_>>()
        .unwrap();
    let mut failures = Vec::new();
    let mut answered = Answered::new();
    // A freshly opened store has no statistics. Also check populated/analyzed
    // stores, so neither skip-scans nor one accidental join order hide a gap.
    for analyzed in [false, true] {
        if analyzed {
            db.execute_batch("ANALYZE").unwrap();
        }
        for statement in &statements {
            let plans = plans(&db, statement);
            for plan in &plans {
                used.extend(
                    plan.split_whitespace()
                        .filter(|word| indexes.contains(*word))
                        .map(str::to_owned),
                );
            }
            if plans.iter().any(|plan| unapproved_scan(statement, plan, &mut answered)) {
                failures.push(format!(
                    "{}:{} (analyzed={analyzed}): {}\n{}",
                    statement.file,
                    statement.line,
                    statement.sql,
                    plans.join("\n")
                ));
            }
            // EQP labels an unindexed max() as SEARCH even when its VM walks
            // every entry. Execute parameter-free reads with no reported scans
            // as well; this covers both the cache counter and the write clock.
            if plans.iter().all(|plan| !plan.starts_with("SCAN ")) {
                let mut read = db.prepare(&statement.sql).unwrap();
                if read.readonly() && read.parameter_count() == 0 {
                    let mut rows = read.raw_query();
                    while rows.next().unwrap().is_some() {}
                    drop(rows);
                    // VM counters have no relation name. Only a statement
                    // listed for "database" may walk unnamed entries.
                    if read.get_status(sqlive::rusqlite::StatementStatus::FullscanStep) != 0
                        && answered.reason(statement, "database").is_none()
                    {
                        failures.push(format!(
                            "{}:{}: hidden scan in {}",
                            statement.file, statement.line, statement.sql
                        ));
                    }
                }
            }
        }
    }
    for index in indexes.difference(&used) {
        failures.push(format!("unused secondary index: {index}"));
    }
    failures.extend(arms::unmatched(&answered));
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

fn plans(db: &Connection, statement: &Statement) -> Vec<String> {
    let mut prepared =
        db.prepare(&format!("EXPLAIN QUERY PLAN {}", statement.sql)).unwrap_or_else(|error| {
            panic!("{}:{}: {}\n{error}", statement.file, statement.line, statement.sql)
        });
    let mut rows = prepared.raw_query();
    let mut plans = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        plans.push(row.get::<_, String>(3).unwrap());
    }
    plans
}

fn unapproved_scan(statement: &Statement, plan: &str, answered: &mut Answered) -> bool {
    let Some(scan) = plan.strip_prefix("SCAN ") else {
        return false;
    };
    // Constant rows and materialized compound-query results aren't table reads.
    if scan == "CONSTANT ROW" || scan.starts_with("(subquery-") {
        return false;
    }
    let relation = scan.split_whitespace().next().unwrap();
    answered.reason(statement, relation).is_none()
}

/// Each scan a reason allowed: the statement's file and template, the
/// relation scanned, and the reason.
struct Answered(BTreeSet<(String, String, String, &'static str)>);

impl Answered {
    fn new() -> Self {
        Self(BTreeSet::new())
    }

    /// The reason for `statement` scanning `relation`, kept when there is one.
    fn reason(&mut self, statement: &Statement, relation: &str) -> Option<&'static str> {
        let found = reason(statement, relation);
        if let Some(found) = found {
            self.0.insert((
                statement.file.clone(),
                statement.template.clone(),
                relation.to_owned(),
                found,
            ));
        }
        found
    }
}

#[path = "internal_schema_scan_arms.rs"]
mod arms;

#[test]
fn an_allowed_enumeration_does_not_hide_a_scanning_join() {
    let db = fixture::populated();
    let statements = source::statements(&db);
    let statement = statements
        .iter()
        .find(|s| s.file == "queued_writes.rs" && s.sql.contains("JOIN _coven_writes"))
        .unwrap();
    let answered = &mut Answered::new();
    assert!(plans(&db, statement).iter().all(|plan| !unapproved_scan(statement, plan, answered)));
    db.execute_batch("DROP INDEX _coven_write_identity; DROP INDEX _coven_write_slot").unwrap();
    assert!(plans(&db, statement).iter().any(|plan| unapproved_scan(statement, plan, answered)));
}
