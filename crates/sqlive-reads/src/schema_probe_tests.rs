use super::{SchemaProbe, StandInFunction};
use crate::{ColumnNulls, ReadReport, ReadRows};

const SCHEMA: &str =
    "CREATE TABLE people (id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL, note TEXT) STRICT;
CREATE TABLE issues (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, assignee_id TEXT) STRICT;
CREATE INDEX issues_folded ON issues (fold_case(title) COLLATE folded);";

fn probe() -> SchemaProbe {
    SchemaProbe::open(
        &[SCHEMA.to_owned()],
        &[StandInFunction { name: "fold_case".into(), arguments: 1, deterministic: true }],
        &["folded".to_owned()],
    )
    .unwrap()
}

#[test]
fn a_stand_in_function_and_collation_let_the_schema_and_statements_prepare() {
    let probe = probe();
    probe.prepare("SELECT fold_case(title) FROM issues ORDER BY title COLLATE folded").unwrap();
    let missing = probe.prepare("SELECT unknown_function(1)").unwrap_err();
    assert!(missing.to_string().contains("unknown_function"), "{missing}");
}

#[test]
fn a_column_names_its_table_column_unless_it_is_computed() {
    let statement = probe()
        .prepare("SELECT p.id AS person_id, p.note, upper(p.name) AS shout, i.title FROM people AS p, issues AS i")
        .unwrap();
    let origins: Vec<_> = statement
        .columns
        .iter()
        .map(|column| {
            let origin = column.origin.as_ref();
            (
                column.name.as_str(),
                origin.map(|origin| (origin.table.as_str(), origin.declared_type.as_deref())),
                column.nulls.as_ref().is_some_and(|nulls| !nulls.nullable()),
            )
        })
        .collect();
    assert_eq!(
        origins,
        [
            ("person_id", Some(("people", Some("TEXT"))), true),
            ("note", Some(("people", Some("TEXT"))), false),
            ("shout", None, false),
            ("title", Some(("issues", Some("TEXT"))), true),
        ]
    );
}

/// A view that `run` creates counts in its piece alone, and later statements
/// read through it as through a table: its column keeps its table's NOT NULL.
#[test]
fn a_view_run_after_the_schema_is_its_pieces_one_entry_and_statements_read_it() {
    let mut probe = probe();
    let piece = probe.run("CREATE VIEW named AS SELECT p.name FROM people AS p;").unwrap();
    let entries: Vec<Vec<String>> = serde_json::from_str(&piece.encode()).unwrap();
    let names: Vec<(&str, &str)> =
        entries.iter().map(|entry| (entry[0].as_str(), entry[1].as_str())).collect();
    assert_eq!(names, [("view", "named")]);
    let statement = probe.prepare("SELECT n.name FROM named AS n").unwrap();
    assert!(statement.columns[0].nulls.as_ref().is_some_and(|nulls| !nulls.nullable()));
    assert!(!probe.fingerprint().encode().contains("named"));
}

/// Whether the one column of `sql` never holds NULL, on a
/// schema of every kind of primary key.
fn never_null(sql: &str) -> bool {
    let schema = "
        CREATE TABLE verdicts (verdict_id INTEGER PRIMARY KEY, kind TEXT) STRICT;
        CREATE TABLE loose (id INT PRIMARY KEY, name TEXT);
        CREATE TABLE backwards (id INTEGER PRIMARY KEY DESC, name TEXT);
        CREATE TABLE paired (first INTEGER, second INTEGER, PRIMARY KEY (first, second));
        CREATE TABLE named (rowid TEXT, name TEXT);
        CREATE VIRTUAL TABLE docs USING fts5(body);";
    let probe = SchemaProbe::open(&[schema.to_owned()], &[], &[]).unwrap();
    first_column_never_null(&probe, sql)
}

fn first_column_never_null(probe: &SchemaProbe, sql: &str) -> bool {
    let statement = probe.prepare(sql).unwrap();
    assert!(statement.columns[0].origin.is_some(), "{sql}");
    statement.columns[0].nulls.as_ref().is_some_and(|nulls| !nulls.nullable())
}

#[test]
fn the_rowid_never_holds_null_under_any_of_its_names() {
    for sql in [
        "SELECT verdict_id FROM verdicts",
        "SELECT rowid FROM verdicts",
        "SELECT _rowid_ FROM paired",
        "SELECT oid FROM loose",
        "SELECT rowid FROM docs",
    ] {
        assert!(never_null(sql), "{sql}");
    }
}

#[test]
fn a_primary_key_that_is_not_the_rowid_can_hold_null() {
    for sql in [
        "SELECT id FROM loose",
        "SELECT id FROM backwards",
        "SELECT first FROM paired",
        "SELECT rowid FROM named",
        "SELECT kind FROM verdicts",
    ] {
        assert!(!never_null(sql), "{sql}");
    }
}

fn probe_rowid_aliases() -> SchemaProbe {
    let schema = "CREATE TABLE aliased (rowid INTEGER PRIMARY KEY, oid TEXT)";
    SchemaProbe::open(&[schema.to_owned()], &[], &[]).unwrap()
}

#[test]
fn an_integer_primary_key_named_rowid_never_holds_null() {
    assert!(first_column_never_null(&probe_rowid_aliases(), "SELECT rowid FROM aliased"));
}

#[test]
fn an_unshadowed_alias_for_an_integer_primary_key_never_holds_null() {
    assert!(first_column_never_null(&probe_rowid_aliases(), "SELECT _rowid_ FROM aliased"));
}

#[test]
fn a_column_that_shadows_a_rowid_alias_can_hold_null() {
    assert!(!first_column_never_null(&probe_rowid_aliases(), "SELECT oid FROM aliased"));
}

#[test]
fn a_statement_lists_its_parameters_once_each() {
    let statement = probe()
        .prepare("SELECT 1 FROM issues WHERE id = :issue OR title = :issue OR assignee_id = :who")
        .unwrap();
    assert_eq!(statement.parameters, [":issue", ":who"]);
    assert_eq!(statement.unnamed_parameters, 0);
    assert_eq!(probe().prepare("SELECT :a, ?").unwrap().unnamed_parameters, 1);
}

#[test]
fn a_statement_says_whether_it_writes() {
    let probe = probe();
    assert!(!probe.prepare("SELECT title FROM issues").unwrap().writes);
    for sql in [
        "INSERT INTO people (id, name) VALUES (:id, :name)",
        "UPDATE issues SET title = :title WHERE id = :id",
        "DELETE FROM issues WHERE id = :id",
        "REPLACE INTO people (id, name) VALUES (:id, :name)",
        "INSERT INTO people (id, name) VALUES (:id, :name) RETURNING id",
        "WITH gone AS (SELECT id FROM issues) DELETE FROM issues WHERE id IN gone",
    ] {
        assert!(probe.prepare(sql).unwrap().writes, "{sql}");
    }
}

#[test]
fn a_table_lists_its_columns_with_their_not_null() {
    let columns: Vec<_> = probe()
        .table_columns("People")
        .unwrap()
        .into_iter()
        .map(|column| (column.name, column.not_null))
        .collect();
    assert_eq!(
        columns,
        [("id".to_owned(), true), ("name".to_owned(), true), ("note".to_owned(), false)]
    );
}

#[test]
fn a_missing_write_target_has_no_column_list() {
    let error = probe().table_columns("missing").unwrap_err();
    assert!(error.to_string().contains("missing"), "{error}");
}

#[test]
fn a_write_target_lists_only_columns_an_insert_can_fill() {
    let mut probe = probe();
    probe.run("CREATE TABLE totals (id INTEGER, twice INTEGER AS (2 * id));").unwrap();
    let columns = probe.table_columns("totals").unwrap();
    assert_eq!(columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["id"]);
}

#[test]
fn a_read_report_says_what_the_statement_depends_on() {
    let probe = probe();
    let ReadReport::Entries(entries) =
        probe.read_report("SELECT title FROM issues WHERE id = :issue").unwrap()
    else {
        panic!("the footprint builder reads the statement")
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].rows, ReadRows::Keyed { column: "id".into() });
    let ReadReport::Entries(entries) =
        probe.read_report("SELECT (SELECT count(*) FROM issues AS every) AS total").unwrap()
    else {
        panic!("the footprint builder reads the statement")
    };
    assert!(matches!(entries[0].rows, ReadRows::Whole { .. }));
    assert!(matches!(
        probe.read_report("SELECT p.name FROM people AS p NATURAL JOIN people AS q").unwrap(),
        ReadReport::Whole { .. }
    ));
}

#[test]
fn a_table_functions_column_names_the_function_and_can_hold_null() {
    let probe = probe();
    for sql in [
        "SELECT value FROM json_each('[1]')",
        "SELECT s.value FROM (SELECT j.value FROM json_each(:list) AS j) AS s",
        "INSERT INTO people (id, name) VALUES (:id, :name)
         RETURNING (SELECT value FROM json_each('[1]')) AS value",
    ] {
        let statement = probe.prepare(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let column = &statement.columns[0];
        let origin = column.origin.as_ref().unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(
            (origin.table.as_str(), origin.column.as_str(), origin.declared_type.as_deref()),
            ("json_each", "value", None),
            "{sql}"
        );
        assert!(column.nulls.as_ref().is_some_and(ColumnNulls::nullable), "{sql}");
    }
    let every = probe.prepare("SELECT * FROM json_each('[1]')").unwrap();
    let names: Vec<_> = every.columns.iter().map(|column| column.name.as_str()).collect();
    assert_eq!(names, ["key", "value", "type", "atom", "id", "parent", "fullkey", "path"]);
}

#[test]
fn a_column_of_sqlites_own_schema_table_names_its_declared_type() {
    let statement = probe().prepare("SELECT name FROM sqlite_schema").unwrap();
    let origin = statement.columns[0].origin.as_ref().unwrap();
    assert_eq!(origin.declared_type.as_deref(), Some("TEXT"));
}

#[test]
fn a_statement_reads_a_with_table_after_more_than_1000_tables() {
    let probe = SchemaProbe::open(&["CREATE TABLE t(x)".to_owned()], &[], &[]).unwrap();
    let columns = vec!["(SELECT x FROM t)"; 1_100].join(", ");
    probe
        .prepare(&format!("WITH w AS (SELECT x FROM t) SELECT {columns}, (SELECT x FROM w)"))
        .unwrap();
}
