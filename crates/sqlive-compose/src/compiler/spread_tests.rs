use sqlive_reads::SchemaProbe;

use super::{
    empty_relation, expand, spread_paths, with_ctes, without_parent, Expansion, Place, Registry,
    Spreads,
};
use crate::compiler::entries::Entries;
use crate::compiler::error::Cause;
use crate::compiler::header::{Parameter, Relation, RustType};
use crate::compiler::model::{Body, Class, Entry, Record};

const SCHEMA: &str = "
    CREATE TABLE people (id TEXT PRIMARY KEY, name TEXT) STRICT;
    CREATE TABLE issues (id TEXT PRIMARY KEY, title TEXT) STRICT;
    CREATE TABLE comments (id TEXT PRIMARY KEY, issue_id TEXT, author_id TEXT) STRICT;
    CREATE VIEW people__person AS SELECT p.id AS person_id FROM people AS p;";

fn record(path: &str, class: Class) -> Record {
    Record {
        path: path.into(),
        parameters: vec![],
        parent: None,
        relations: vec![],
        class,
        width: 1,
        required: vec![0],
        one_row: false,
    }
}

fn body(sql: &str) -> Body {
    Body { sql: sql.into(), needs: vec![], inline: vec![] }
}

fn parameter(name: &str) -> Parameter {
    Parameter { name: name.into(), ty: RustType("String".into()) }
}

fn registry() -> Registry {
    let mut registry = Registry::new("tracker");
    let view = Class::View { name: "people__person".into() };
    registry.add(record("people::Person", view));
    registry.add(Record {
        parent: Some("issues".into()),
        parameters: vec![parameter("viewer")],
        one_row: true,
        ..record(
            "comments::UnreadCount",
            Class::Inline(body("SELECT count(*) AS unread FROM comments AS c WHERE c.issue_id = @parent.id AND c.author_id = :viewer")),
        )
    });
    registry.add(Record {
        relations: vec![Relation {
            name: "chosen".into(),
            columns: vec![("issue_id".into(), "TEXT".into())],
        }],
        ..record(
            "labels::LabelUse",
            Class::Entry(body("SELECT chosen.issue_id FROM labels__LabelUse__chosen AS chosen")),
        )
    });
    registry.add(Record {
        parameters: vec![parameter("name")],
        ..record(
            "people::Named",
            Class::Entry(body("SELECT p.id AS person_id FROM people AS p WHERE p.name = :name")),
        )
    });
    // A fragment that spreads `Named` with its own parameter.
    let need = Entry {
        prefix: "people__Named".into(),
        name: "people__Named__1".into(),
        columns: None,
        sql: "SELECT p.id AS person_id FROM people AS p WHERE p.name = :viewer".into(),
    };
    registry.add(Record {
        parameters: vec![parameter("viewer")],
        ..record(
            "issues::Mine",
            Class::Entry(Body {
                needs: vec![need],
                ..body("SELECT n.person_id FROM people__Named__1 AS n")
            }),
        )
    });
    registry
}

/// `sql` with its spreads expanded, and the statement with its entries.
fn expanded(registry: &Registry, sql: &str) -> Result<(Expansion, String), Cause> {
    let probe = SchemaProbe::open(&[SCHEMA.into()], &[], &[]).unwrap();
    let spreads = Spreads { registry, probe: &probe, concerns: "Page" };
    let mut entries = Entries::new();
    let expansion = expand(&spreads, &mut entries, false, sql)?;
    let statement = entries.statement(sql, &expansion.edits, &expansion.added);
    Ok((expansion, statement.sql))
}

fn statement(sql: &str) -> String {
    expanded(&registry(), sql).unwrap().1
}

#[test]
fn a_view_spread_names_the_view_and_keeps_its_alias() {
    let (expansion, sql) =
        expanded(&registry(), "SELECT a.* FROM @people::Person AS a JOIN @people::Person b ON 1")
            .unwrap();
    assert_eq!(sql, "SELECT a.* FROM people__person AS a JOIN people__person b ON 1");
    let aliases: Vec<_> = expansion.placed.iter().map(|placed| placed.alias.clone()).collect();
    assert_eq!(aliases, [Some("a".into()), Some("b".into())]);
}

#[test]
fn a_value_spread_binds_its_parameters_and_its_parent_row() {
    let (expansion, sql) = expanded(
        &registry(),
        "SELECT i.title, @comments::UnreadCount(parent: i, viewer: :me) AS unread FROM issues AS i",
    )
    .unwrap();
    assert_eq!(
        sql,
        "SELECT i.title, (SELECT count(*) AS unread FROM comments AS c WHERE c.issue_id = i.id AND c.author_id = :me) AS unread FROM issues AS i"
    );
    assert!(matches!(&expansion.placed[0].place, Place::Value { parent, .. } if parent == "i"));
}

#[test]
fn a_spread_with_parameters_as_a_value_reads_its_entry_in_a_subquery() {
    assert_eq!(
        statement("UPDATE issues SET title = @people::Named(name: :me) WHERE id = :issue"),
        "WITH people__Named__1 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :me) \
         UPDATE issues SET title = (SELECT * FROM people__Named__1) WHERE id = :issue"
    );
}

#[test]
fn spreads_with_the_same_inputs_read_one_entry_and_other_inputs_another() {
    assert_eq!(
        statement(
            "SELECT * FROM @people::Named(name: :me) AS a, @people::Named(name:  :me) AS b, @people::Named(name: :you) AS c"
        ),
        "WITH people__Named__1 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :me), \
         people__Named__2 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :you) \
         SELECT * FROM people__Named__1 AS a, people__Named__1 AS b, people__Named__2 AS c"
    );
}

#[test]
fn an_entry_a_fragment_reads_is_one_with_the_statements_own_and_takes_its_name() {
    assert_eq!(
        statement("SELECT * FROM @people::Named(name: :me) AS a, @issues::Mine(viewer: :me) AS b"),
        "WITH people__Named__1 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :me), \
         issues__Mine__1 AS (SELECT n.person_id FROM people__Named__1 AS n) \
         SELECT * FROM people__Named__1 AS a, issues__Mine__1 AS b"
    );
    assert_eq!(
        statement("SELECT * FROM @people::Named(name: :you) AS a, @issues::Mine(viewer: :me) AS b"),
        "WITH people__Named__1 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :you), \
         people__Named__2 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :me), \
         issues__Mine__1 AS (SELECT n.person_id FROM people__Named__2 AS n) \
         SELECT * FROM people__Named__1 AS a, issues__Mine__1 AS b"
    );
}

#[test]
fn a_relation_is_an_entry_that_equal_rows_share() {
    assert_eq!(
        statement(
            "SELECT * FROM @labels::LabelUse(chosen: (SELECT id FROM issues)) AS a \
             JOIN @labels::LabelUse(chosen: (SELECT id  FROM issues)) AS b ON 1"
        ),
        "WITH labels__LabelUse__chosen__1 (issue_id) AS (SELECT id FROM issues), \
         labels__LabelUse__1 AS (SELECT chosen.issue_id FROM labels__LabelUse__chosen__1 AS chosen) \
         SELECT * FROM labels__LabelUse__1 AS a JOIN labels__LabelUse__1 AS b ON 1"
    );
}

#[test]
fn a_relation_that_reads_a_row_around_it_stays_in_the_spreads_subquery() {
    assert_eq!(
        statement(
            "SELECT i.id, (SELECT count(*) FROM @labels::LabelUse(chosen: (SELECT c.id FROM comments AS c WHERE c.issue_id = i.id))) AS n FROM issues AS i"
        ),
        "SELECT i.id, (SELECT count(*) FROM (WITH labels__LabelUse__chosen__1 (issue_id) AS (SELECT c.id FROM comments AS c WHERE c.issue_id = i.id) SELECT chosen.issue_id FROM labels__LabelUse__chosen__1 AS chosen)) AS n FROM issues AS i"
    );
}

#[test]
fn a_relation_may_be_another_spread() {
    assert_eq!(
        statement("SELECT * FROM @labels::LabelUse(chosen: @people::Person) AS used"),
        "WITH labels__LabelUse__chosen__1 (issue_id) AS (SELECT * FROM people__person), \
         labels__LabelUse__1 AS (SELECT chosen.issue_id FROM labels__LabelUse__chosen__1 AS chosen) \
         SELECT * FROM labels__LabelUse__1 AS used"
    );
}

#[test]
fn a_spread_that_binds_wrongly_fails() {
    let fail = |sql: &str| expanded(&registry(), sql).err().unwrap().to_string();
    assert_eq!(
        fail("SELECT @comments::UnreadCount(parent: i) FROM issues AS i"),
        "the spread of comments::UnreadCount binds no value to its parameter viewer"
    );
    assert_eq!(
        fail("SELECT @comments::UnreadCount(viewer: :v) FROM issues AS i"),
        "the spread of comments::UnreadCount binds no parent row, and the fragment reads one"
    );
    assert_eq!(
        fail("SELECT * FROM @people::Person(parent: i) AS p"),
        "the spread of people::Person binds a parent row, and the fragment reads none"
    );
    assert_eq!(
        fail("SELECT @comments::UnreadCount(parent: i, viewer: :v, extra: :x) FROM issues AS i"),
        "the spread of comments::UnreadCount binds extra, which the fragment does not declare"
    );
    assert_eq!(
        fail("SELECT @comments::UnreadCount(parent: i, parent: i, viewer: :v) FROM issues AS i"),
        "the spread of comments::UnreadCount binds parent twice"
    );
    assert_eq!(
        fail("SELECT * FROM @labels::LabelUse AS u"),
        "the spread of labels::LabelUse binds no rows to its relation chosen"
    );
    assert_eq!(
        fail("SELECT * FROM @nobody::Nothing AS n"),
        "Page spreads nobody::Nothing, which is no fragment of this crate or of a dependency"
    );
    assert_eq!(
        fail("SELECT @x"),
        "Page writes @x: `@` marks a spread or a parent column, and it is no parameter"
    );
    assert_eq!(
        fail("SELECT @parent.id"),
        "Page writes @parent, and only a fragment with a parent row can"
    );
}

/// A relation's rows are a subquery in parentheses or a spread, and never a
/// table's bare name.
#[test]
fn a_relation_bound_to_a_tables_name_fails() {
    assert_eq!(
        expanded(&registry(), "SELECT * FROM @labels::LabelUse(chosen: issues) AS u")
            .err()
            .unwrap()
            .to_string(),
        "the spread of labels::LabelUse binds chosen to a value that is not the form it takes"
    );
}

#[test]
fn crate_paths_name_the_crates_own_fragments() {
    let mut registry = Registry::new("my-app");
    registry.add(record("my_app::menu::Entry", Class::View { name: "my_app__menu".into() }));
    assert_eq!(registry.key("crate::menu::Entry"), "my_app::menu::Entry");
    assert_eq!(registry.code_path("my_app::menu::Entry"), "crate::menu::Entry");
    assert_eq!(registry.code_path("people::Person"), "people::Person");
    let (_, sql) = expanded(&registry, "SELECT e.* FROM @crate::menu::Entry AS e").unwrap();
    assert_eq!(sql, "SELECT e.* FROM my_app__menu AS e");
    assert_eq!(
        spread_paths("SELECT @crate::a::B, @parent.x, @c::D(p: :q)"),
        ["crate::a::B", "c::D"]
    );
}

#[test]
fn ctes_merge_in_front_of_a_fragments_own() {
    assert_eq!(with_ctes(&["a AS (SELECT 1)".into()], "SELECT 2"), "WITH a AS (SELECT 1) SELECT 2");
    assert_eq!(
        with_ctes(&["a AS (SELECT 1)".into()], "WITH b AS (SELECT 2) SELECT * FROM b"),
        "WITH a AS (SELECT 1), b AS (SELECT 2) SELECT * FROM b"
    );
    assert_eq!(
        with_ctes(&["a AS (SELECT 1)".into()], "WITH RECURSIVE b AS (SELECT 2) SELECT * FROM b"),
        "WITH RECURSIVE a AS (SELECT 1), b AS (SELECT 2) SELECT * FROM b"
    );
    assert_eq!(with_ctes(&[], " SELECT 2 "), "SELECT 2");
}

#[test]
fn a_parent_column_prepares_as_a_read_of_the_table_and_a_relation_as_no_rows() {
    assert_eq!(
        without_parent("SELECT 1 WHERE x = @parent.id AND y = @parent.\"odd col\"", "issues"),
        "SELECT 1 WHERE x = (SELECT id FROM issues WHERE 0) AND y = (SELECT \"odd col\" FROM issues WHERE 0)"
    );
    let relation = Relation {
        name: "chosen".into(),
        columns: vec![("a".into(), "TEXT".into()), ("b".into(), "INTEGER".into())],
    };
    assert_eq!(
        empty_relation("p__F", &relation),
        "p__F__chosen (a, b) AS (SELECT CAST(NULL AS TEXT), CAST(NULL AS INTEGER) WHERE 0)"
    );
}
