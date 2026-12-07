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
        record: None,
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
        record: None,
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

mod skipped_columns {
    //! Which shapes of a fragment SQLite skips the work of when a fragment over
    //! it selects fewer of its columns (`SPEC.md`, section 4), as the SQLite that
    //! coven builds plans them. A domain's fragment computes two columns with
    //! correlated subqueries, a count and a `json_group_array`, and an interface's
    //! fragment over it selects only `issue_id`, so a plan that skips their work
    //! runs neither subquery.

    use crate::compiler::crate_compile::tests::{compile_lib, statement_of, SCHEMA};
    use sqlive_reads::rusqlite::{params_from_iter, types::Null, Connection};

    /// The two columns whose work a narrowed fragment skips.
    const WORK: &str =
        "(SELECT count(*) FROM comments AS c WHERE c.issue_id = i.id) AS comment_count, \
        (SELECT json_group_array(l.name) FROM issue_labels AS il \
         JOIN labels AS l ON l.id = il.label_id WHERE il.issue_id = i.id) AS labels";

    /// A crate with the fragment `Domain`, whose header declares `declared` and
    /// whose SQL is `domain`, the fragment `Narrow`, which selects `Domain`'s
    /// `issue_id` alone, and the read `Read`, whose SQL is `read`.
    fn crate_of(declared: &str, domain: &str, read: &str) -> String {
        format!(
            "sqlive_compose::fragment!(Domain {{ comment_count: i64, labels: String, {declared} }}, r#\"{domain}\"#);
    sqlive_compose::fragment!(Narrow, r#\"SELECT d.issue_id FROM @crate::Domain AS d\"#);
    sqlive_compose::read!(Read, r#\"{read}\"#);
    "
        )
    }

    /// As `crate_of`, with each fragment and the read taking a project, so that
    /// both fragments are WITH entries of the read.
    fn entries_of(declared: &str, domain: &str) -> String {
        format!(
            "sqlive_compose::fragment!(Domain(project: String) {{ comment_count: i64, labels: String, {declared} }}, r#\"{domain}\"#);
    sqlive_compose::fragment!(Narrow(project: String), r#\"SELECT d.issue_id FROM @crate::Domain(project: :project) AS d\"#);
    sqlive_compose::read!(Read(project: String), r#\"SELECT n.issue_id FROM @crate::Narrow(project: :project) AS n\"#);
    "
        )
    }

    /// How many correlated subqueries SQLite's plan of the read `Read` of the
    /// crate whose `src/lib.rs` is `lib` runs.
    fn subqueries_run(lib: &str) -> usize {
        let output = compile_lib(lib).unwrap();
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(SCHEMA).unwrap();
        connection.execute_batch(&output.view_part.sql).unwrap();
        let sql = statement_of(&output, "Read.rs");
        let mut statement = connection.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let nulls = vec![Null; statement.parameter_count()];
        let steps = statement.query_map(params_from_iter(nulls), |row| row.get::<_, String>(3));
        let steps: Vec<String> = steps.unwrap().map(Result::unwrap).collect();
        steps.iter().filter(|step| step.starts_with("CORRELATED SCALAR SUBQUERY")).count()
    }

    const NARROW: &str = "SELECT n.issue_id FROM @crate::Narrow AS n";

    #[test]
    fn a_plain_select_with_a_join_skips_the_unused_columns() {
        let domain = format!(
            "SELECT i.id AS issue_id, p.name, {WORK} FROM issues AS i JOIN people AS p ON p.id = i.author_id"
        );
        assert_eq!(subqueries_run(&crate_of("", &domain, NARROW)), 0);
    }

    #[test]
    fn a_left_join_onto_the_fragment_skips_the_unused_columns() {
        let domain = format!("SELECT i.id AS issue_id, {WORK} FROM issues AS i");
        let read = "SELECT j.name, n.issue_id FROM projects AS j LEFT JOIN @crate::Narrow AS n ON n.issue_id = j.id";
        assert_eq!(subqueries_run(&crate_of("", &domain, read)), 0);
    }

    #[test]
    fn a_union_all_skips_the_unused_columns() {
        let domain = format!(
            "SELECT i.id AS issue_id, {WORK} FROM issues AS i WHERE i.state = 'open' \
             UNION ALL SELECT i.id AS issue_id, {WORK} FROM issues AS i WHERE i.state = 'closed'"
        );
        assert_eq!(subqueries_run(&crate_of("issue_id: String", &domain, NARROW)), 0);
    }

    #[test]
    fn a_limit_inside_the_fragment_skips_the_unused_columns() {
        let domain =
            format!("SELECT i.id AS issue_id, {WORK} FROM issues AS i ORDER BY i.number LIMIT 10");
        assert_eq!(subqueries_run(&crate_of("", &domain, NARROW)), 0);
    }

    #[test]
    fn a_group_by_computes_every_column() {
        let domain = format!(
            "SELECT i.id AS issue_id, max(i.number) AS top, {WORK} FROM issues AS i GROUP BY i.id"
        );
        assert_eq!(subqueries_run(&crate_of("top: i64", &domain, NARROW)), 2);
    }

    #[test]
    fn distinct_computes_every_column() {
        let domain = format!("SELECT DISTINCT i.id AS issue_id, {WORK} FROM issues AS i");
        assert_eq!(subqueries_run(&crate_of("", &domain, NARROW)), 2);
    }

    #[test]
    fn a_window_function_computes_every_column() {
        let domain = format!(
            "SELECT i.id AS issue_id, row_number() OVER (ORDER BY i.number) AS place, {WORK} FROM issues AS i"
        );
        assert_eq!(subqueries_run(&crate_of("place: i64", &domain, NARROW)), 2);
    }

    #[test]
    fn a_with_entry_skips_the_unused_columns_as_a_view_does() {
        let domain = format!(
            "SELECT i.id AS issue_id, {WORK} FROM issues AS i WHERE i.project_id = :project"
        );
        assert_eq!(subqueries_run(&entries_of("", &domain)), 0);
    }

    #[test]
    fn a_with_entry_that_groups_computes_every_column() {
        let domain = format!(
            "SELECT i.id AS issue_id, max(i.number) AS top, {WORK} FROM issues AS i \
             WHERE i.project_id = :project GROUP BY i.id"
        );
        assert_eq!(subqueries_run(&entries_of("top: i64", &domain)), 2);
    }
}
