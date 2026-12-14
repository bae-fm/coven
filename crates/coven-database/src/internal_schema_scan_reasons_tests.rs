//! Every internal statement's query plan, against a populated schema, scans
//! only what `internal_schema_scan_reasons.rs` names, and each reason it
//! names, every alternative of its pattern included, still allows a scan;
//! and the tables coven's triggers keep agree with what they keep, however
//! that schema was filled.

use super::{reason, Statement};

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

    /// Thousands of rows, shared devices/audiences, multiple cells per row and
    /// nullable/partial-index cases; singleton tables retain their real constraints.
    pub(super) fn populated() -> Connection {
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
            ("_coven_sync_state", crate::sync_facts::FACTS),
            ("_coven_upload_phase", crate::sync_facts::UPLOAD_PHASE_FACTS),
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
        sqlive::Setup::on_test_connection(&db, crate::app_policy::CovenPolicy::new(&[]), |setup| {
            crate::memory_facts::ProcessFacts::new(
                crate::store_failure::StoreHandle::recording_all(
                    coven_foundation::task::HeardBugs::shared(),
                ),
                &crate::app_host_tables::AppHostTables::default(),
            )?
            .register(setup)
        })
        .unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA automatic_index=OFF;").unwrap();
        let schema = crate::internal_schema::initial_schema();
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
        crate::store_state_tables::tests::fill_for_plans(&db);
        crate::published::tests::fill_for_plans(&db);
        crate::claim::tests::fill_for_plans(&db);
        crate::loss_record::tests::fill_for_plans(&db);
        crate::write_sources::tests::fill_for_plans(&db);
        crate::forget_records::tests::fill_for_plans(&db);
        crate::ownership::tests::fill_for_plans(&db);
        crate::database::file_database::cache::tests::fill_for_plans(&db);
        crate::file_removals::tests::fill_for_plans(&db);
        crate::user_file::tests::fill_for_plans(&db);
        crate::migration_records::tests::fill_for_plans(&db);
        crate::pending::tests::fill_for_plans(&db);
        crate::provider_access::tests::fill_for_plans(&db);
        crate::object_removals::tests::fill_for_plans(&db);
        crate::sequence::tests::fill_for_plans(&db);
        crate::raise_capture::tests::fill_for_plans(&db);
        crate::database::operation_tests::fill_for_plans(&db);
        crate::database::file_retention::tests::fill_for_plans(&db);
        crate::file_queue::tests::fill_for_plans(&db);
        crate::database::library_bytes::tests::fill_for_plans(&db);
        crate::operation::tests::fill_for_plans(&db);
        crate::write_commit::tests::fill_for_plans(&db);
        crate::file_protection::tests::fill_for_plans(&db);
        crate::database::file_database::copies::tests::fill_for_plans(&db);
        crate::row_queries::tests::fill_for_plans(&db);
        crate::captured_changes::tests::fill_for_plans(&db);
        crate::migration_receive::tests::fill_for_plans(&db);
        crate::reload_gate::tests::fill_for_plans(&db);
        crate::file_moves::tests::fill_for_plans(&db);
        crate::file_pins::tests::fill_for_plans(&db);
        crate::file_table::tests::fill_for_plans(&db);
        crate::device_reset::tests::fill_for_plans(&db);
        crate::upload::tests::fill_for_plans(&db);
        crate::retry::tests::fill_for_plans(&db);
        crate::write_boundary::tests::fill_for_plans(&db);
        crate::source_names::tests::fill_for_plans(&db);
        crate::sql_versions::tests::fill_for_plans(&db);
        crate::written_values::tests::fill_for_plans(&db);
        crate::write_headers::tests::fill_for_plans(&db);
        crate::sequence_apply::tests::fill_for_plans(&db);
        crate::authorship::tests::fill_for_plans(&db);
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
        let store = crate::tests::TestStore::new();
        let db = store.schema(
    vec![crate::SyncedTable::new("notes", crate::RowIdentity::IndependentUuid)],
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

/// Every internal SQL statement in the crate's sources, as the plan checks
/// explain them.
mod source {
    use super::Statement;
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::Path,
    };

    use sqlive::rusqlite::Connection;
    use syn::{spanned::Spanned, visit::Visit};
    struct Source {
        strings: Vec<(usize, String)>,
        table_loops: Vec<TableLoop>,
    }
    struct TableLoop {
        variable: String,
        start: usize,
        end: usize,
        tables: Vec<String>,
    }

    impl<'ast> Visit<'ast> for Source {
        fn visit_expr_for_loop(&mut self, node: &'ast syn::ExprForLoop) {
            if let (syn::Pat::Ident(variable), syn::Expr::Array(array)) = (&*node.pat, &*node.expr)
            {
                if variable.ident == "table" || variable.ident == "child" {
                    let tables = array
                        .elems
                        .iter()
                        .map(|expr| match expr {
                            syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(value), .. }) => {
                                value.value()
                            }
                            _ => panic!(
                                "table loop needs an explicit SQL expansion at line {}",
                                expr.span().start().line
                            ),
                        })
                        .collect();
                    self.table_loops.push(TableLoop {
                        variable: variable.ident.to_string(),
                        start: node.body.span().start().line,
                        end: node.body.span().end().line,
                        tables,
                    });
                }
            }
            syn::visit::visit_expr_for_loop(self, node);
        }
    }

    /// Read the shipping SQL, including format strings, rather than maintaining a
    /// second copy of each query that can keep passing after its caller changes.
    pub(super) fn statements(db: &Connection) -> Vec<Statement> {
        let sources = sources();
        let tables: BTreeSet<String> = db
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB '_coven_*'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<sqlive::rusqlite::Result<_>>()
            .unwrap();
        let pending = select_constant(&sources["pending.rs"].strings, "SELECT subject,");
        let losses = select_constant(&sources["loss_record.rs"].strings, "SELECT l.table_name,");
        let mut statements = Vec::new();
        for (file, source) in &sources {
            if matches!(
                file.as_str(),
                "internal_schema.rs"
                    | "internal_schema_ownership.rs"
                    | "internal_schema_sequence.rs"
                    | "claim_schema.rs"
                    | "published_schema.rs"
                    | "store_state_schema.rs"
                    | "loss_record_schema.rs"
                    | "write_sources_schema.rs"
                    | "forget_records_schema.rs"
                    | "ownership_schema.rs"
                    | "file_cache_schema.rs"
                    | "local_bytes_schema.rs"
                    | "file_removals_schema.rs"
                    | "user_file_schema.rs"
                    | "migration_run_schema.rs"
                    | "pending_schema.rs"
                    | "provider_access_schema.rs"
                    | "object_removals_schema.rs"
                    | "raise_capture_schema.rs"
                    | "database_operations_schema.rs"
                    | "database_file_retention_schema.rs"
                    | "sequence_schema.rs"
                    | "file_queue_schema.rs"
                    | "operation_schema.rs"
                    | "write_commit_schema.rs"
                    | "file_protection_schema.rs"
                    | "file_database_copies_schema.rs"
                    | "row_queries_schema.rs"
                    | "captured_changes_schema.rs"
                    | "migration_receive_schema.rs"
                    | "reload_gate_schema.rs"
                    | "file_moves_schema.rs"
                    | "file_pins_schema.rs"
                    | "file_table_schema.rs"
                    | "device_reset_schema.rs"
                    | "upload_schema.rs"
                    | "retry_schema.rs"
                    | "write_boundary_schema.rs"
                    | "source_names_schema.rs"
                    | "sql_versions_schema.rs"
                    | "written_values_schema.rs"
                    | "write_headers_schema.rs"
                    | "sequence_apply_schema.rs"
                    | "authorship_schema.rs"
                    | "internal_schema_views.rs"
                    | "internal_schema_pins.rs"
                    | "internal_schema_pin_requests.rs"
                    | "internal_schema_moves.rs"
                    | "internal_schema_upload_queue.rs"
                    | "internal_schema_pending.rs"
            ) {
                // The fixture explains each initial DDL statement before executing
                // it; generated trigger bodies are explained separately below.
                continue;
            }
            for (line, sql) in &source.strings {
                let template = normalize(sql);
                // These constants are fragments; their callers below append the
                // predicate/order. Pending's SELECT is also executed on its own.
                if file == "loss_record.rs" && sql == &losses {
                    continue;
                }
                let sql = sql
                    .trim_start()
                    .replace("{WRITE_DEVICE_SQL}", crate::internal_schema::WRITE_DEVICE_SQL)
                    .replace("{FILE_NAMED_SQL}", crate::internal_schema::FILE_NAMED_SQL)
                    .replace("{CACHE_NAME_USED_SQL}", crate::internal_schema::CACHE_NAME_USED_SQL)
                    .replace("{RULES_REMOVED_SQL}", crate::internal_schema::RULES_REMOVED_SQL)
                    .replace("{STAGED_WRITES}", crate::snapshot_metadata::STAGED_WRITES)
                    .replace("{select}", &losses)
                    .replace("{SELECT}", if file == "pending.rs" { &pending } else { &losses });
                let sql = if sql.starts_with("{} WHERE l.") || sql.starts_with("{} ORDER BY l.") {
                    sql.replacen("{}", &losses, 1)
                } else {
                    sql
                };
                let sql =
                    if file == "published_migration.rs" && sql.starts_with("CREATE TEMP TABLE") {
                        // The table exists in this fixture; explain the copied rows.
                        sql.split_once(" AS ").unwrap().1.split(';').next().unwrap().to_owned()
                    } else {
                        sql
                    };
                let keyword = sql.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
                if !matches!(
                    keyword.as_str(),
                    "SELECT" | "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "WITH" | "CREATE"
                ) {
                    continue;
                }
                for sql in expand(db, file, *line, &sql, source) {
                    // App schema introspection and app-defined tables do not use the
                    // internal schema's indexes. Temporary staging is covered when
                    // the same statement also reads a persistent internal table.
                    if !sql
                        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                        .any(|word| tables.contains(&word.to_ascii_lowercase()))
                    {
                        continue;
                    }
                    assert!(!sql.contains('{'), "unexpanded SQL in {file}:{line}: {sql}");
                    statements.push(Statement {
                        file: file.clone(),
                        line: *line,
                        template: template.clone(),
                        sql,
                    });
                }
            }
        }
        // Explain the actual generated trigger bodies, with OLD and NEW values
        // represented by bound parameters. SQLite's top-level query plan omits trigger bodies.
        let mut triggers =
            db.prepare("SELECT name,sql FROM sqlite_schema WHERE type='trigger'").unwrap();
        for trigger in triggers
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
        {
            let (name, sql) = trigger.unwrap();
            let (_, body) = sql.split_once("BEGIN").unwrap();
            let (body, _) = body.rsplit_once("END").unwrap();
            let mut body = body.to_owned();
            for (index, column) in [
                "table_name",
                "key",
                "column_name",
                "column_id",
                "identity",
                // Before `object`, which it starts with.
                "object_path",
                "namespace",
                "size",
                "device",
                "object",
                "file",
                "copy",
                "account",
                "access_key_id",
                "upload",
                "chunk",
                "path",
                "move",
                "state",
                "pinned",
                "id",
            ]
            .iter()
            .enumerate()
            {
                for row in ["OLD", "NEW"] {
                    body = body.replace(&format!("{row}.{column}"), &format!("?{}", index + 1));
                }
            }
            // RAISE() runs only inside a trigger; its lookups are explained
            // with a plain value in its place.
            while let Some(start) = body.find("RAISE(") {
                let end = start + body[start..].find(')').expect("RAISE closes") + 1;
                body.replace_range(start..end, "NULL");
            }
            // A body may run several statements; each is explained.
            for statement in body.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                statements.push(Statement {
                    file: name.clone(),
                    line: 0,
                    template: normalize(statement),
                    sql: statement.to_owned(),
                });
            }
        }
        // What the app's SQL reads, each read whole as a list shows it.
        let mut views = db
            .prepare(
                "SELECT name FROM sqlite_schema WHERE type IN ('view','table') AND name GLOB 'coven_*'",
            )
            .unwrap();
        for view in views.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            let view = view.unwrap();
            let sql = format!("SELECT * FROM {view}");
            statements.push(Statement { file: view, line: 0, template: normalize(&sql), sql });
        }
        statements
    }

    fn normalize(sql: &str) -> String {
        sql.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    fn sources() -> BTreeMap<String, Source> {
        let mut sources = BTreeMap::new();
        // The crate's folder as the test runs (internal_schema_scan_arms.rs).
        let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
        let manifest_dir = Path::new(&manifest_dir);
        for entry in std::fs::read_dir(manifest_dir.join("src")).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            // The scan reasons are this test's own table, not shipping SQL.
            if path.extension().is_some_and(|e| e == "rs")
                && !name.ends_with("_tests.rs")
                && name != "test_utils.rs"
                && name != "internal_schema_scan_reasons.rs"
            {
                sources.insert(name.to_owned(), read_source(&path));
            }
        }
        let writes = "sync_status/writes.rs";
        sources.insert(
            writes.to_owned(),
            read_source(&manifest_dir.join("../coven-schema/src").join(writes)),
        );
        sources
    }

    fn read_source(path: &Path) -> Source {
        let text = std::fs::read_to_string(path).unwrap();
        let mut source = Source { strings: Vec::new(), table_loops: Vec::new() };
        super::literals::literals(text.parse().unwrap(), &mut source.strings);
        source.visit_file(&syn::parse_file(&text).unwrap());
        source
    }

    pub(super) fn staging_schema() -> String {
        let sources = sources();
        let mut sql = select_constant(
            &sources["snapshot_state.rs"].strings,
            "CREATE TEMP TABLE _coven_snapshot_columns",
        ) + &select_constant(
            &sources["snapshot_view.rs"].strings,
            "CREATE TEMP TABLE _coven_snapshot_losses",
        ) + &select_constant(
            &sources["snapshot_install.rs"].strings,
            "CREATE TEMP TABLE _coven_install_generations",
        ) + &select_constant(
            &sources["staged_rows.rs"].strings,
            "CREATE TEMP TABLE IF NOT EXISTS _coven_download_rows",
        );
        // One synced table's install table, laid out as `TableLayout` lays
        // out every one: a column of values, setters and parents each.
        sql.push_str(
            "CREATE TEMP TABLE _coven_install_fixture(coven_key,coven_audience,
               coven_generation,coven_device,coven_number,coven_present,
               coven_v0,coven_d0,coven_n0,coven_k0,coven_a0,coven_g0,UNIQUE(coven_key,coven_audience));",
        );
        for name in ["published_migration.rs", "migration_run.rs"] {
            for (_, literal) in &sources[name].strings {
                for statement in literal.split(';').map(str::trim).filter(|s| {
                    s.starts_with("CREATE TEMP TABLE _coven_carried_")
                        || s.starts_with("CREATE TEMP TABLE _coven_migration_frozen")
                        || s.starts_with("CREATE INDEX temp._coven_carried_")
                }) {
                    sql.push_str(statement);
                    sql.push(';');
                }
            }
        }
        sql
    }

    fn select_constant(strings: &[(usize, String)], prefix: &str) -> String {
        let values: Vec<_> = strings.iter().filter(|(_, sql)| sql.starts_with(prefix)).collect();
        assert_eq!(values.len(), 1, "SQL constant {prefix}");
        values[0].1.clone()
    }

    fn expand(db: &Connection, file: &str, line: usize, sql: &str, source: &Source) -> Vec<String> {
        if !sql.contains('{') {
            return vec![sql.to_owned()];
        }
        if file == "rowid_policy.rs"
            && normalize(sql) == "CREATE TEMP TRIGGER {} BEFORE UPDATE ON {}.{} WHEN old.{alias} IS NOT new.{alias} BEGIN SELECT _coven_rowid_changed(); END"
        {
            // The guard compares an app row's addresses and calls a function;
            // it reads no persistent internal table or index.
            return Vec::new();
        }
        if matches!(
            file,
            "snapshot_install.rs"
                | "snapshot_conflicts.rs"
                | "snapshot_materialize.rs"
                | "snapshot_files.rs"
                | "staged_rows.rs"
        ) {
            // A synced table's install table, as the fixture lays out one.
            let expanded = [
                ("{installed}", "temp._coven_install_fixture"),
                ("{key}", "coven_key"),
                ("{audience_column}", "coven_audience"),
                ("{generation}", "coven_generation"),
                ("{device}", "coven_device"),
                ("{number}", "coven_number"),
                ("{present}", "coven_present"),
                ("{stored}", "i.coven_d0 IS NOT NULL"),
                ("{setter_device}", "coven_d0"),
                ("{setter_number}", "coven_n0"),
                ("{parent_key}", "coven_k0"),
                ("{parent_audience}", "coven_a0"),
                ("{parent_generation}", "coven_g0"),
                ("{value}", "coven_v0"),
                ("{column}", "coven_v0"),
                (
                    "{clean}",
                    "i.coven_present=1 AND NOT EXISTS(SELECT 1 FROM temp._coven_install_region g WHERE g.table_name=?1 AND g.key=i.coven_key AND g.audience=i.coven_audience)",
                ),
            ]
            .into_iter()
            .fold(sql.to_owned(), |expanded, (name, value)| {
                expanded.replace(name, value)
            });
            if !expanded.contains('{') {
                return vec![expanded];
            }
            // The others read the install's own temporary tables and the
            // app's.
            assert!(
                !sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .any(|word| word.starts_with("_coven_") && !word.starts_with("_coven_install_")),
                "internal SQL builder: {sql}"
            );
            return Vec::new();
        }
        // A row's cells, and the written values it keeps, bound as lists of
        // a length only the row knows; two of each stand for any.
        // Rows of the statement's column list's length, two standing for any
        // number.
        if matches!(
            file,
            "write_commit.rs"
                | "write_commit_store.rs"
                | "file_queue.rs"
                | "file_moves.rs"
                | "published.rs"
        ) && sql.contains("{values}")
        {
            let columns = sql.split_once('(').and_then(|(_, rest)| rest.split_once(')')).unwrap().0;
            let group = format!("({})", vec!["?"; columns.split(',').count()].join(","));
            return vec![sql.replace("{values}", &format!("{group},{group}"))];
        }
        if file == "merge_store.rs" && sql.contains("{values}") {
            return vec![sql.replace("{values}", "(?,?),(?,?)")];
        }
        if file == "published.rs" && sql.contains("{}") && sql.contains("VALUES {}") {
            return vec![sql.replacen("{}", "(?,?,?),(?,?,?)", 1).replacen(
                "{}",
                &crate::loss_record::select_listed(),
                1,
            )];
        }
        if file == "row_queries.rs" && sql.contains("{values}") {
            return vec![sql.replace("{values}", "(?,?,?),(?,?,?)")];
        }
        // A write's whole records while it is judged and applied: a received
        // write's staged in the slot, this device's migration write's kept.
        if matches!(file, "download_stage.rs" | "judge.rs") && sql.contains("{records}") {
            return ["temp._coven_received_records", "_coven_migration_records"]
                .into_iter()
                .map(|table| sql.replace("{records}", table))
                .collect();
        }
        if file == "written_values.rs" && sql.contains("{others}") {
            return vec![sql.replace("{others}", "?,?")];
        }
        if file == "loss_record.rs" && sql.contains("{table}") {
            return ["_coven_lost", "temp._coven_snapshot_losses"]
                .into_iter()
                .map(|table| sql.replace("{table}", table))
                .collect();
        }
        if sql.contains("{table}") || sql.contains("{child}") {
            let variable = if sql.contains("{table}") { "table" } else { "child" };
            let loops: Vec<_> = source
                .table_loops
                .iter()
                .filter(|binding| {
                    binding.variable == variable && (binding.start..=binding.end).contains(&line)
                })
                .collect();
            assert_eq!(loops.len(), 1, "unclassified table expansion in {file}:{line}: {sql}");
            let tables = &loops[0].tables;
            return tables
                .iter()
                .map(|table| {
                    let sql = sql.replace("{table}", table).replace("{child}", table);
                    if sql.contains("{placeholders}") {
                        let count: i64 = db
                            .query_row("SELECT count(*) FROM pragma_table_info(?1)", [table], |r| {
                                r.get(0)
                            })
                            .unwrap();
                        sql.replace("{placeholders}", &vec!["?"; count as usize].join(","))
                    } else {
                        sql
                    }
                })
                .collect();
        }
        // The remaining builders address app tables or their per-schema temporary
        // mirrors, not tables declared by initial_schema. Keep this list explicit:
        // a new builder must be classified instead of disappearing from the audit.
        assert!(
            matches!(
                file,
                "audience_database.rs"
                    | "change_capture.rs"
                    | "database_file_retention.rs"
                    | "derived.rs"
                    | "file_database.rs"
                    | "file_write_copies.rs"
                    | "migration_run.rs"
                    | "migration_snapshot.rs"
                    | "removal.rs"
                    | "removal_schema.rs"
                    | "removal_sql.rs"
                    | "removal_view.rs"
                    | "scope_term.rs"
                    | "scope_lookup.rs"
                    | "scope_row.rs"
                    | "snapshot_layout.rs"
                    | "snapshot_load.rs"
                    | "snapshot_preparation.rs"
                    | "snapshot_staging.rs"
                    | "sql_versions.rs"
                    | "staged_damage.rs"
                    | "write_rows.rs"
                    | "write_schema.rs"
            ),
            "unclassified SQL builder in {file}: {sql}"
        );
        assert!(
            !sql.contains("_coven_")
                || matches!(file, "migration_snapshot.rs" | "audience_database.rs"),
            "internal SQL builder: {sql}"
        );
        Vec::new()
    }
}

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
    crate::file_queue::tests::change_for_plans(&db);
    crate::file_protection::tests::change_for_plans(&db);
    crate::pending::tests::change_for_plans(&db);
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
