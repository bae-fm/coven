//! Every internal SQL statement in the crate's sources, as the plan checks
//! explain them.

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
        if let (syn::Pat::Ident(variable), syn::Expr::Array(array)) = (&*node.pat, &*node.expr) {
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
        .prepare(
            "SELECT name FROM sqlite_schema WHERE type='table'
             AND (name GLOB '_coven_*' OR name='coven_downloads')",
        )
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
                | "forget_records_schema.rs"
                | "ownership_schema.rs"
                | "file_cache_schema.rs"
                | "local_bytes_schema.rs"
                | "keeping_schema.rs"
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
                | "file_downloads_schema.rs"
                | "row_queries_schema.rs"
                | "own_states_schema.rs"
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
                | "downloads.rs"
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
                .replace(
                    "{WRITE_DEVICE_SQL}",
                    coven_database_base::internal_schema::WRITE_DEVICE_SQL,
                )
                .replace("{FILE_NAMED_SQL}", coven_database_base::internal_schema::FILE_NAMED_SQL)
                .replace(
                    "{CACHE_NAME_USED_SQL}",
                    coven_database_base::internal_schema::CACHE_NAME_USED_SQL,
                )
                .replace(
                    "{CELL_WRITERS_SQL}",
                    coven_database_base::internal_schema::CELL_WRITERS_SQL,
                )
                .replace(
                    "{RULES_REMOVED_SQL}",
                    coven_database_base::internal_schema::RULES_REMOVED_SQL,
                )
                .replace("{select}", &losses)
                .replace("{SELECT}", if file == "pending.rs" { &pending } else { &losses });
            let sql = if sql.starts_with("{} WHERE l.") || sql.starts_with("{} ORDER BY l.") {
                sql.replacen("{}", &losses, 1)
            } else {
                sql
            };
            let sql = if file == "published_migration.rs" && sql.starts_with("CREATE TEMP TABLE") {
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
    for trigger in
        triggers.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).unwrap()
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
            "stored",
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
    // Files of different crates can share a name, such as lib.rs. A unique
    // name keys its file; a shared name keys each of its files by its path,
    // so the scan reads their SQL and no lookup by name finds one of them.
    let mut by_name: BTreeMap<String, Vec<std::path::PathBuf>> = BTreeMap::new();
    for path in super::source_files() {
        let name = path.file_name().unwrap().to_str().unwrap();
        // The scan reasons are this test's own table, not shipping SQL.
        if path.extension().is_some_and(|e| e == "rs")
            && !name.ends_with("_tests.rs")
            && name != "internal_schema_scan_reasons.rs"
            && name != "internal_schema_scan_source.rs"
        {
            by_name.entry(name.to_owned()).or_default().push(path);
        }
    }
    for (name, paths) in by_name {
        if let [path] = paths.as_slice() {
            sources.insert(name, read_source(path));
        } else {
            for path in paths {
                let key =
                    path.strip_prefix(super::database_folder()).unwrap().display().to_string();
                sources.insert(key, read_source(&path));
            }
        }
    }
    let writes = "sync_status/writes.rs";
    sources.insert(
        writes.to_owned(),
        read_source(&super::database_folder().join("../coven-schema/src").join(writes)),
    );
    sources
}

/// The lines of an item that only a build with `test-utils` compiles.
fn tests_only_lines(item: &syn::Item) -> Option<std::ops::RangeInclusive<usize>> {
    let attributes = match item {
        syn::Item::Const(item) => &item.attrs,
        syn::Item::Enum(item) => &item.attrs,
        syn::Item::Fn(item) => &item.attrs,
        _ => return None,
    };
    let span = syn::spanned::Spanned::span(item);
    tests_only(attributes).then(|| span.start().line..=span.end().line)
}

/// Whether only a build with `test-utils` compiles what has `attributes`.
fn tests_only(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("cfg")
            && attribute
                .meta
                .require_list()
                .is_ok_and(|list| list.tokens.to_string().contains("\"test-utils\""))
    })
}

fn read_source(path: &Path) -> Source {
    let text = std::fs::read_to_string(path).unwrap();
    let mut source = Source { strings: Vec::new(), table_loops: Vec::new() };
    super::literals::literals(text.parse().unwrap(), &mut source.strings);
    let file = syn::parse_file(&text).unwrap();
    // What only a build with `test-utils` compiles is no statement of the
    // store's: a file whose own `cfg` says so, or an item of one.
    let whole_file = tests_only(&file.attrs);
    let items: Vec<_> = file.items.iter().filter_map(tests_only_lines).collect();
    source
        .strings
        .retain(|(line, _)| !whole_file && !items.iter().any(|lines| lines.contains(line)));
    source.visit_file(&file);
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
        &sources["snapshot_view.rs"].strings,
        "CREATE TEMP TABLE _coven_snapshot_listed",
    ) + &select_constant(
        &sources["snapshot_write.rs"].strings,
        "CREATE TEMP TABLE _coven_snapshot_writes",
    ) + &select_constant(
        &sources["snapshot_install.rs"].strings,
        "CREATE TEMP TABLE _coven_install_generations",
    ) + &select_constant(
        &sources["snapshot_install.rs"].strings,
        "CREATE TEMP TABLE _coven_install_sets",
    ) + &select_constant(
        &sources["staged_rows.rs"].strings,
        "CREATE TEMP TABLE IF NOT EXISTS _coven_download_rows",
    );
    // One synced table's install table, laid out as `TableLayout` lays
    // out every one: a column of values, setters and parents each.
    sql.push_str(
        "CREATE TEMP TABLE _coven_install_table_fixture(coven_key,coven_audience,
           coven_generation,coven_device,coven_number,coven_present,
           coven_v0,coven_d0,coven_n0,coven_k0,coven_a0,coven_g0,coven_passes,
           coven_row INTEGER PRIMARY KEY,UNIQUE(coven_key,coven_audience));",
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
    if file.ends_with("staged_tables.rs") || file == "snapshot_metadata.rs" {
        // The tables of a staging, or of a load's snapshot, and no other.
        return Vec::new();
    }
    if matches!(
        file,
        "snapshot_install.rs"
            | "snapshot_conflicts.rs"
            | "snapshot_materialize.rs"
            | "snapshot_files.rs"
            | "snapshot_fills.rs"
            | "staged_rows.rs"
    ) {
        // The keys that file protection takes, in a load of each form.
        if sql.contains("{changed}") {
            return [
                "SELECT i.{key} AS key FROM {installed} AS i WHERE {clean}",
                "SELECT key FROM temp._coven_install_changed WHERE table_name=?1",
            ]
            .into_iter()
            .flat_map(|changed| expand(db, file, line, &sql.replace("{changed}", changed), source))
            .collect();
        }
        // A synced table's install table, as the fixture lays out one.
        let expanded = [
            ("{installed}", "temp._coven_install_table_fixture"),
            ("{key}", "coven_key"),
            ("{audience_column}", "coven_audience"),
            ("{generation}", "coven_generation"),
            ("{device}", "coven_device"),
            ("{number}", "coven_number"),
            ("{present}", "coven_present"),
            ("{passes}", "coven_passes"),
            ("{rows}", "i.coven_row>0"),
            ("{stored}", "i.coven_d0 IS NOT NULL"),
            ("{own}", "(i.coven_d0 IS i.coven_device AND i.coven_n0 IS i.coven_number)"),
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
            &coven_database_domains::merge::loss_record::select_listed(),
            1,
        )];
    }
    if file == "row_queries.rs" && sql.contains("{values}") {
        return vec![sql.replace("{values}", "(?,?,?),(?,?,?)")];
    }
    // A write's whole records while it is judged and applied: a received
    // write's staged in the slot, this device's migration write's kept.
    if matches!(file, "changed_rows.rs" | "download_stage.rs" | "judge.rs" | "queued_writes.rs")
        && sql.contains("{records}")
    {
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
            "app_rows.rs"
                | "audience_database.rs"
                | "change_capture.rs"
                | "database_file_retention.rs"
                | "derived.rs"
                | "file_database.rs"
                | "file_write_copies.rs"
                | "fills.rs"
                | "migration_deleted_circles.rs"
                | "migration_run.rs"
                | "migration_snapshot.rs"
                | "removal.rs"
                | "removal_schema.rs"
                | "removal_sql.rs"
                | "removal_view.rs"
                | "scope_term.rs"
                | "scope_lookup.rs"
                | "scope_row.rs"
                | "snapshot_batch.rs"
                | "snapshot_judging.rs"
                | "snapshot_layout.rs"
                | "snapshot_load.rs"
                | "snapshot_preparation.rs"
                | "snapshot_staging.rs"
                | "sql_versions.rs"
                | "staged_damage.rs"
                | "staged_tables.rs"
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
