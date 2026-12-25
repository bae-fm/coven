use crate::sqlite::tests::app_connection;
use crate::sqlite::StoreSql;
use crate::{schema::Schema, DbError};
use coven_format::value::Value;
use coven_merge::UniqueConstraint;
use std::collections::BTreeMap;

/// A database holding the app's `notes` table, its schema and what coven
/// reads of the table's constraints.
struct Notes {
    db: StoreSql,
    schema: Schema,
    rules: BTreeMap<String, super::TableRules>,
    _directory: tempfile::TempDir,
}

/// The table `notes` as `sql` makes it.
fn read(sql: &str) -> Notes {
    let directory = tempfile::tempdir().unwrap();
    let db = app_connection(&directory.path().join("store.db"), sql);
    let schema = Schema::read(&db, &[]).unwrap();
    let rules = super::TableRules::read(&db, &schema.tables["notes"]).unwrap();
    Notes { db, schema, rules: [("notes".to_owned(), rules)].into(), _directory: directory }
}

fn an_unnamed_checks_identity_is_its_whole_expression(table_constraint: bool, expression: &str) {
    let schema = format!(
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,n INT{} CHECK({expression}))",
        if table_constraint { "," } else { "" }
    );
    let notes = read(&schema);
    let error = DbError::from(notes.db.execute("INSERT INTO notes VALUES('n',0)", []).unwrap_err());
    let DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(_, Some(message))) = error else {
        panic!("expected SQLite CHECK failure: {error:?}")
    };
    let reported = message.strip_prefix("CHECK constraint failed: ").unwrap();
    let (identity, evaluation) = &notes.rules["notes"].checks[0];
    assert_eq!(identity, expression.trim_ascii());
    assert!(!reported.is_empty());
    assert_eq!(evaluation, expression);
}

coven_foundation::test_cases! {
    test;
    an_unnamed_checks_identity_is_its_whole_expression;
    a_columns_check_in_spaces_keeps_its_whole_expression(false, " n > 0 ");
    a_columns_check_in_other_whitespace_keeps_its_whole_expression(false, "\t\n n > 0 \r\u{000c}");
    a_columns_check_between_comments_keeps_its_whole_expression(
        false,
        " /* first */ n > 0 /* last */ "
    );
    a_columns_check_of_a_quoted_name_keeps_its_whole_expression(false, " \"n\" > 0 ");
    a_columns_check_of_a_bracketed_name_keeps_its_whole_expression(false, " [n] > 0 ");
    a_columns_check_of_a_backticked_name_keeps_its_whole_expression(false, " `n` > 0 ");
    a_columns_check_of_string_literals_keeps_its_whole_expression(
        false,
        " '0''quoted' != '0''quoted' "
    );
    a_tables_check_in_spaces_keeps_its_whole_expression(true, " n > 0 ");
    a_tables_check_in_other_whitespace_keeps_its_whole_expression(true, "\t\n n > 0 \r\u{000c}");
    a_tables_check_between_comments_keeps_its_whole_expression(
        true,
        " /* first */ n > 0 /* last */ "
    );
    a_tables_check_of_a_quoted_name_keeps_its_whole_expression(true, " \"n\" > 0 ");
    a_tables_check_of_a_bracketed_name_keeps_its_whole_expression(true, " [n] > 0 ");
    a_tables_check_of_a_backticked_name_keeps_its_whole_expression(true, " `n` > 0 ");
    a_tables_check_of_string_literals_keeps_its_whole_expression(
        true,
        " '0''quoted' != '0''quoted' "
    );
}
#[test]
fn parsed_constraints_keep_names_expressions_collations_and_generated_values() {
    let notes = read(
        r#"
        CREATE TABLE notes(
            id TEXT NOT NULL PRIMARY KEY,
            title TEXT CONSTRAINT title_key UNIQUE,
            body TEXT CONSTRAINT "body""valid" CHECK( length(body) > 0 ) CHECK(body NOT NULL),
            active INT,
            folded TEXT GENERATED ALWAYS AS (lower(title)) STORED,
            tagged TEXT AS ('CHECK, UNIQUE(' || title || ')') VIRTUAL COLLATE RTRIM,
            CONSTRAINT other_key UNIQUE(body COLLATE BINARY DESC, active ASC),
            CHECK( active IN (0, /* comma , */ 1) ),
            CONSTRAINT folded_ok CHECK(folded = lower(title))
        );
        CREATE UNIQUE INDEX expr_key ON notes(lower( title ) COLLATE BINARY DESC) WHERE active == 1;
        CREATE UNIQUE INDEX partial_key ON notes(title) WHERE active IS NOT NULL;
    "#,
    );
    let rules = &notes.rules["notes"];
    assert_eq!(
        rules.checks,
        vec![
            ("body\"valid".into(), " length(body) > 0 ".into()),
            ("body NOT NULL".into(), "body NOT NULL".into()),
            ("active IN (0, /* comma , */ 1)".into(), " active IN (0, /* comma , */ 1) ".into()),
            ("folded_ok".into(), "folded = lower(title)".into()),
        ]
    );
    let unique: std::collections::BTreeSet<_> =
        rules.unique.iter().map(|u| u.identity.clone()).collect();
    assert_eq!(
        unique,
        [
            UniqueConstraint::from(["title"]),
            UniqueConstraint::from(["body COLLATE BINARY", "active"]),
            UniqueConstraint {
                terms: vec!["lower( title ) COLLATE BINARY".into()],
                partial: Some("active == 1".into())
            },
            UniqueConstraint {
                terms: vec!["title".into()],
                partial: Some("active IS NOT NULL".into())
            },
        ]
        .into()
    );
    let values = [
        ("id", Value::Text("1".into())),
        ("title", Value::Text("Title".into())),
        ("body", Value::Text("body".into())),
        ("active", Value::Integer(1)),
    ]
    .into_iter()
    .map(|(column, value)| (column.to_owned(), value))
    .collect();
    let table = &notes.schema.tables["notes"];
    let evaluated =
        crate::write_schema::with_rule_evaluators(&notes.db, &notes.schema, &notes.rules, || {
            crate::removal_sql::evaluate_values(&notes.db, table, &values)
        })
        .unwrap();
    assert_eq!(evaluated["folded"], Value::Text("title".into()));
    assert_eq!(evaluated["tagged"], Value::Text("CHECK, UNIQUE(Title)".into()));
}
#[test]
fn adjacent_table_constraints_and_sqlite_expression_spellings_keep_their_source() {
    let notes = read(
        r#"CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,n INT,
        CHECK(n IS DISTINCT FROM NULL) CONSTRAINT "has title" CHECK(title NOT NULL)
        UNIQUE(title COLLATE BINARY) CHECK(n != 0))"#,
    );
    assert_eq!(
        notes.rules["notes"].checks,
        vec![
            ("n IS DISTINCT FROM NULL".into(), "n IS DISTINCT FROM NULL".into()),
            ("has title".into(), "title NOT NULL".into()),
            ("n != 0".into(), "n != 0".into()),
        ]
    );
    assert_eq!(
        notes.rules["notes"].unique[0].identity,
        UniqueConstraint::from(["title COLLATE BINARY"])
    );
}
#[test]
fn distinct_unique_terms_survive_sqlite_sharing_their_physical_index() {
    let notes = read("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT UNIQUE,UNIQUE(title COLLATE BINARY))");
    assert_eq!(notes.schema.tables["notes"].indices.iter().filter(|i| !i.primary).count(), 1);
    let unique: std::collections::BTreeSet<_> =
        notes.rules["notes"].unique.iter().map(|u| u.identity.clone()).collect();
    assert_eq!(
        unique,
        [UniqueConstraint::from(["title"]), UniqueConstraint::from(["title COLLATE BINARY"])]
            .into()
    );
}
#[test]
fn index_boolean_literals_are_not_column_names() {
    let notes = read("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT); CREATE UNIQUE INDEX constant ON notes(TRUE)");
    assert_eq!(notes.rules["notes"].unique[0].identity, UniqueConstraint::from(["TRUE"]));
    assert!(notes.rules["notes"].unique[0].dependencies.is_empty());
}
#[test]
fn parenthesized_unique_columns_keep_their_expression_text() {
    let notes = read("CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,UNIQUE((title) COLLATE BINARY))");
    assert_eq!(
        notes.rules["notes"].unique[0].identity,
        UniqueConstraint::from(["(title) COLLATE BINARY"])
    );
}
