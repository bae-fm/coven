use crate::compiler::core::{every_item, outline};
use crate::compiler::crate_compile::tests::{code_of, compile_lib, messages};
use crate::compiler::lex::tokens;

#[test]
fn a_rowid_is_no_option_and_tells_a_missing_row_from_a_row() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Verdict, r#"SELECT v.verdict_id FROM verdicts AS v"#);
"##,
    )
    .unwrap();
    let code = code_of(&output, "Verdict.rs");
    assert!(code.contains("pub (crate) verdict_id : i64"), "{code}");
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    assert_eq!(manifest["fragments"][0]["required"], serde_json::json!([0]));
}

#[test]
fn a_left_join_gives_a_rowid_null() {
    let errors = messages(compile_lib(
        r##"
sqlive_compose::read!(Judged { verdict_id: i64 }, r#"
    SELECT v.verdict_id FROM issues AS i LEFT JOIN verdicts AS v ON v.kind = i.state
"#);
"##,
    ));
    assert_eq!(
        errors,
        ["src/lib.rs:2:1: verdict_id can be NULL, and the header types it i64, which holds no NULL"]
    );
}

#[test]
fn a_json_column_that_can_be_null_needs_an_option() {
    for sql in [
        // A column that the table lets hold NULL.
        "SELECT d.body AS value FROM drafts AS d",
        // A NOT NULL column that a LEFT JOIN gives NULL.
        "SELECT p.name AS value FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id",
        // A scalar subquery that can return no row.
        "SELECT (SELECT json_array(p.name) FROM people AS p) AS value",
    ] {
        let lib = format!(
            "sqlive_compose::fragment!(Case {{ value: json<Vec<String>> }}, r#\"{sql}\"#);"
        );
        assert_eq!(
            messages(compile_lib(&lib)),
            ["src/lib.rs:1:1: value can be NULL, and the header types it \
              json<Vec<String>>, which holds no NULL"],
            "{sql}"
        );
        let optional = lib.replace("json<Vec<String>>", "json<Option<Vec<String>>>");
        let output = compile_lib(&optional).unwrap();
        let code = code_of(&output, "Case.rs");
        assert!(code.contains("optional_json_column (row , offset) ?"), "{code}");
        let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
        // The column can be NULL in a row, so it tells no missing row.
        assert_eq!(manifest["fragments"][0]["required"], serde_json::json!([]), "{sql}");
    }
}

#[test]
fn a_column_read_through_a_query_in_from_is_null_where_that_query_gives_null() {
    let left = "FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id";
    for sql in [
        // A LEFT JOIN of the inner query.
        format!("SELECT s.name AS value FROM (SELECT p.name {left}) AS s"),
        format!("WITH s AS (SELECT p.name {left}) SELECT s.name AS value FROM s"),
        "SELECT s.name AS value FROM assignees AS s".to_owned(),
        format!("SELECT s.name AS value FROM (SELECT * FROM (SELECT p.name {left})) AS s"),
        // A scalar subquery that can return no row.
        "SELECT s.name AS value FROM (SELECT (SELECT p.name FROM people AS p) AS name) AS s"
            .to_owned(),
        // A later SELECT of a compound.
        "SELECT s.name AS value FROM (SELECT NULL AS name UNION ALL SELECT name FROM people) AS s"
            .to_owned(),
        "SELECT s.name AS value FROM \
         (SELECT assignee_id AS name FROM issues UNION ALL SELECT name FROM people) AS s"
            .to_owned(),
        // An aggregate over no rows gives its one row NULL in each column.
        "SELECT s.name AS value FROM (SELECT p.name, count(*) FROM people AS p) AS s".to_owned(),
        // A bare name, a `*` and a join in parentheses.
        "SELECT name AS value FROM issues AS i \
         LEFT JOIN (SELECT id, name FROM people) AS s ON s.id = i.assignee_id"
            .to_owned(),
        "SELECT p.name AS value FROM issues AS i \
         LEFT JOIN (people AS p LEFT JOIN projects AS j ON j.id = p.id) ON p.id = i.assignee_id"
            .to_owned(),
    ] {
        let lib = format!("sqlive_compose::fragment!(Case {{ value: String }}, r#\"{sql}\"#);");
        assert_eq!(
            messages(compile_lib(&lib)),
            ["src/lib.rs:1:1: value can be NULL, and the header types it String, which holds no NULL"],
            "{sql}"
        );
    }
}

#[test]
fn a_spread_in_a_join_in_parentheses_is_an_option_where_a_join_gives_it_null() {
    for (from, ty) in [
        // The LEFT JOIN of the parentheses pads each item in them.
        (
            "issues AS i LEFT JOIN (@crate::Person AS a LEFT JOIN projects AS j \
             ON j.id = a.person_id) ON a.person_id = i.assignee_id",
            "Option < crate :: Person >",
        ),
        (
            "issues AS i LEFT JOIN (projects AS j LEFT JOIN @crate::Person AS a \
             ON a.person_id = j.id) ON j.id = i.project_id",
            "Option < crate :: Person >",
        ),
        // A LEFT JOIN between the items in the parentheses.
        (
            "issues AS i JOIN (projects AS j LEFT JOIN @crate::Person AS a \
             ON a.person_id = j.id) ON j.id = i.project_id",
            "Option < crate :: Person >",
        ),
        (
            "issues AS i JOIN (projects AS j JOIN (projects AS k \
             LEFT JOIN @crate::Person AS a ON a.person_id = k.id) ON k.id = j.id) \
             ON j.id = i.project_id",
            "Option < crate :: Person >",
        ),
        // No join gives the spread NULL.
        (
            "issues AS i JOIN (projects AS j JOIN @crate::Person AS a ON a.person_id = j.id) \
             ON j.id = i.project_id",
            "crate :: Person",
        ),
        (
            "issues AS i JOIN (@crate::Person AS a LEFT JOIN projects AS j \
             ON j.id = a.person_id) ON a.person_id = i.assignee_id",
            "crate :: Person",
        ),
    ] {
        let lib = format!(
            "sqlive_compose::fragment!(Person, r#\"SELECT p.id AS person_id FROM people AS p\"#);\n\
             sqlive_compose::fragment!(Case, r#\"SELECT a.* FROM {from}\"#);"
        );
        let output = compile_lib(&lib).unwrap_or_else(|errors| panic!("{from}: {errors:?}"));
        let code = code_of(&output, "Case.rs");
        assert!(code.contains(&format!("pub (crate) a : {ty} ,")), "{from}: {code}");
    }
}

#[test]
fn sql_in_a_join_in_parentheses_is_read_as_the_rest_of_from_is() {
    // A CTE the call declares, and the parent row of a value spread.
    let lib = r##"
sqlive_compose::fragment!(
    Said on comments { said: String },
    r#"SELECT json_array(c.body) AS said FROM comments AS c WHERE c.id = @parent.id"#
);
sqlive_compose::read!(Case { said: Option<String> }, r#"
    WITH mine AS (SELECT id, issue_id FROM comments)
    SELECT i.title, @crate::Said(parent: c) AS said
    FROM issues AS i JOIN (mine AS m JOIN comments AS c ON c.id = m.id) ON m.issue_id = i.id
"#);
"##;
    let output = compile_lib(lib).unwrap_or_else(|errors| panic!("{errors:?}"));
    let case = output.calls.iter().find(|call| call.name == "Case").unwrap();
    assert_eq!(case.reads.iter().collect::<Vec<_>>(), ["comments", "issues"]);
}

#[test]
fn a_table_functions_column_takes_a_declared_type_that_holds_null() {
    for sql in [
        "SELECT w.value FROM json_each(:list) AS w",
        "SELECT s.value FROM (SELECT j.value FROM json_each(:list) AS j) AS s",
    ] {
        let lib = format!(
            "sqlive_compose::read!(Case(list: String) {{ value: Option<String> }}, r#\"{sql}\"#);"
        );
        let output = compile_lib(&lib).unwrap_or_else(|errors| panic!("{sql}: {errors:?}"));
        let code = code_of(&output, "Case.rs");
        assert!(code.contains("pub (crate) value : Option < String >"), "{sql}: {code}");
        assert_eq!(
            messages(compile_lib(&lib.replace("Option<String> }", "String }"))),
            ["src/lib.rs:1:1: value can be NULL, and the header types it String, which holds no NULL"],
            "{sql}"
        );
    }
}

#[test]
fn is_distinct_from_in_a_result_column_starts_no_from_clause() {
    for operator in ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"] {
        let lib = format!(
            "sqlive_compose::fragment!(Person, r#\"SELECT p.id AS person_id FROM people AS p\"#);\n\
             sqlive_compose::fragment!(Case {{ other: i64 }}, r#\"SELECT a.*, \
             j.name {operator} 'x' AS other \
             FROM projects AS j LEFT JOIN @crate::Person AS a ON a.person_id = j.id\"#);\n\
             sqlive_compose::fragment!(First {{ other: i64 }}, r#\"SELECT a.*, \
             a.person_id {operator} 'x' AS other FROM @crate::Person AS a\"#);"
        );
        let output = compile_lib(&lib).unwrap_or_else(|errors| panic!("{operator}: {errors:?}"));
        assert!(code_of(&output, "Case.rs").contains("pub (crate) a : Option < crate :: Person >"));
        assert!(code_of(&output, "First.rs").contains("pub (crate) a : crate :: Person ,"));
        let sql = format!("SELECT j.name {operator} 'x' FROM projects AS j");
        let core = outline(&sql, &tokens(&sql));
        let from: Vec<_> =
            every_item(&core.from).into_iter().map(|item| item.qualifier.as_deref()).collect();
        assert_eq!(from, [Some("j")], "{operator}");
    }
}

#[test]
fn a_spread_beside_an_aggregate_with_no_group_by_is_an_option() {
    for (rest, count, ty) in [
        ("count(*) AS n FROM @crate::Person AS a", "i64", "Option < crate :: Person >"),
        (
            "max(a.name) AS n FROM @crate::Person AS a",
            "Option<String>",
            "Option < crate :: Person >",
        ),
        // SQLite gives this aggregate to the query around its subquery.
        (
            "(SELECT count(a.person_id)) AS n FROM @crate::Person AS a",
            "Option<i64>",
            "Option < crate :: Person >",
        ),
        // No row comes of no rows.
        ("count(*) AS n FROM @crate::Person AS a GROUP BY a.name", "i64", "crate :: Person"),
        ("count(*) OVER () AS n FROM @crate::Person AS a", "i64", "crate :: Person"),
        ("(SELECT count(*) FROM issues) AS n FROM @crate::Person AS a", "i64", "crate :: Person"),
    ] {
        let lib = format!(
            "sqlive_compose::fragment!(Person, \
             r#\"SELECT p.id AS person_id, p.name FROM people AS p\"#);\n\
             sqlive_compose::fragment!(Case {{ n: {count} }}, r#\"SELECT a.*, {rest}\"#);"
        );
        let output = compile_lib(&lib).unwrap_or_else(|errors| panic!("{rest}: {errors:?}"));
        let code = code_of(&output, "Case.rs");
        assert!(code.contains(&format!("pub (crate) a : {ty} ,")), "{rest}: {code}");
    }
}

#[test]
fn a_spread_is_an_option_where_a_later_select_gives_it_no_row() {
    for (later, ty) in [
        ("SELECT NULL, NULL", "Option < crate :: Person >"),
        ("VALUES (NULL, NULL)", "Option < crate :: Person >"),
        ("SELECT i.assignee_id, i.assignee_id FROM issues AS i", "Option < crate :: Person >"),
        (
            "SELECT p.id, p.name FROM issues AS i LEFT JOIN people AS p ON p.id = i.assignee_id",
            "Option < crate :: Person >",
        ),
        // Each later row is a row of the fragment.
        ("SELECT p.id, NULL FROM people AS p", "crate :: Person"),
        ("SELECT b.* FROM @crate::Person AS b", "crate :: Person"),
    ] {
        let lib = format!(
            "sqlive_compose::fragment!(Person {{ note: Option<String> }}, \
             r#\"SELECT p.id AS person_id, nullif(p.name, '') AS note FROM people AS p\"#);\n\
             sqlive_compose::fragment!(Case, \
             r#\"SELECT a.* FROM @crate::Person AS a UNION ALL {later}\"#);"
        );
        let output = compile_lib(&lib).unwrap_or_else(|errors| panic!("{later}: {errors:?}"));
        let code = code_of(&output, "Case.rs");
        assert!(code.contains(&format!("pub (crate) a : {ty} ,")), "{later}: {code}");
    }
}

/// The errors of the fragment `Case`, whose header declares `declarations`,
/// after the fragment `Person`, or none when it builds.
fn compound_errors(declarations: &str, sql: &str) -> Vec<String> {
    let lib = format!(
        "sqlive_compose::fragment!(Person {{ note: Option<String> }}, r#\"\
         SELECT p.id AS person_id, p.name, nullif(p.name, '') AS note FROM people AS p\"#);\n\
         sqlive_compose::fragment!(Case {declarations}, r#\"{sql}\"#);"
    );
    compile_lib(&lib).map_or_else(|errors| messages(Err(errors)), |_| Vec::new())
}

#[test]
fn a_compound_column_that_a_select_can_give_null_needs_an_option() {
    for (sql, select) in [
        ("SELECT p.name AS value FROM people AS p UNION ALL SELECT NULL", 2),
        ("SELECT d.body AS value FROM drafts AS d UNION ALL SELECT 'x'", 1),
        (
            "SELECT p.name AS value FROM people AS p UNION ALL SELECT 'x' \
             UNION ALL SELECT i.assignee_id FROM issues AS i",
            3,
        ),
        (
            "SELECT p.name AS value FROM people AS p \
             UNION ALL SELECT s.name FROM issues AS i LEFT JOIN people AS s ON 1",
            2,
        ),
        ("SELECT p.name AS value FROM people AS p UNION ALL VALUES ('x'), (NULL)", 2),
        (
            "SELECT p.name AS value FROM people AS p \
             UNION ALL SELECT (SELECT s.name FROM people AS s)",
            2,
        ),
    ] {
        assert_eq!(
            compound_errors("{ value: String }", sql),
            [format!(
                "src/lib.rs:2:1: value can be NULL in SELECT {select} of the compound, \
                 and the header types it String, which holds no NULL"
            )],
            "{sql}"
        );
        assert_eq!(compound_errors("{ value: Option<String> }", sql), [""; 0], "{sql}");
    }
    // No SELECT gives NULL, or the header's type says what a computed one gives.
    for sql in [
        "SELECT p.name AS value FROM people AS p UNION ALL SELECT i.title FROM issues AS i",
        "SELECT upper(p.name) AS value FROM people AS p UNION ALL SELECT 'x' UNION VALUES (:v)",
    ] {
        let declarations =
            if sql.contains(":v") { "(v: String) { value: String }" } else { "{ value: String }" };
        assert_eq!(compound_errors(declarations, sql), [""; 0], "{sql}");
    }
}

#[test]
fn a_compound_gives_a_spread_a_row_or_no_row() {
    let first = "SELECT a.* FROM @crate::Person AS a UNION ALL";
    for (later, column) in [
        ("SELECT 'x', NULL, 'y'", "name"),
        ("SELECT p.id, d.body, 'y' FROM people AS p, drafts AS d", "name"),
        // The id and the name come from rows that can be missing apart.
        (
            "SELECT p.id, s.name, 'y' FROM issues AS i LEFT JOIN people AS p ON 1 \
             LEFT JOIN people AS s ON 1",
            "name",
        ),
        ("SELECT i.assignee_id, NULL, 'y' FROM issues AS i", "name"),
    ] {
        assert_eq!(
            compound_errors("", &format!("{first} {later}")),
            [format!(
                "src/lib.rs:2:1: Case: SELECT 2 of the compound can give NULL in a.{column}, \
                 where each row of tracker::Person holds a value"
            )],
            "{later}"
        );
    }
    // Each later row is a row of the fragment, or none.
    for later in [
        "SELECT NULL, NULL, NULL",
        // The reader tells no row by the id alone.
        "SELECT NULL, d.body, 'y' FROM drafts AS d",
        "SELECT p.id, p.name, NULL FROM people AS p",
        "SELECT p.id, p.name, 'y' FROM issues AS i LEFT JOIN people AS p ON 1",
        "SELECT b.* FROM issues AS i LEFT JOIN @crate::Person AS b ON 1",
        "SELECT b.* FROM @crate::Person AS b",
    ] {
        assert_eq!(compound_errors("", &format!("{first} {later}")), [""; 0], "{later}");
    }
}

#[test]
fn a_column_of_a_statement_the_probe_cant_read_can_be_null() {
    // SQLite reads a comment that never ends, and the probe's parser doesn't.
    // No live query runs a write, so nothing else refuses one.
    let lib = r##"sqlive_compose::write!(Redraft(id: String) { value: String }, r#"
    UPDATE drafts SET body = 'x' WHERE id = :id RETURNING upper(id) AS value /* never ends"#);"##;
    assert_eq!(
        messages(compile_lib(lib)),
        ["src/lib.rs:1:1: value can be NULL, and the header types it String, which holds no NULL"]
    );
    compile_lib(&lib.replace("value: String", "value: Option<String>"))
        .unwrap_or_else(|errors| panic!("{errors:?}"));
}

#[test]
fn a_subquery_of_a_compound_is_never_null_where_it_is_on_its_own() {
    for sql in [
        "SELECT (SELECT count(*) FROM issues) AS value UNION ALL SELECT 0",
        "SELECT 0 AS value UNION ALL SELECT (SELECT count(*) FROM issues)",
        // A query the column passes through, in a later SELECT and in a plain one.
        "SELECT 0 AS value UNION ALL SELECT s.n FROM (SELECT (SELECT count(*) FROM issues) AS n) AS s",
        "SELECT s.n AS value FROM (SELECT (SELECT count(*) FROM issues) AS n) AS s",
    ] {
        let errors = compound_errors("{ value: i64 }", sql);
        assert!(errors.is_empty(), "{sql}: {errors:?}");
    }
    // One that can be NULL on its own names the SELECT that holds it.
    assert_eq!(
        compound_errors(
            "{ value: i64 }",
            "SELECT 0 AS value UNION ALL SELECT (SELECT max(number) FROM issues)"
        ),
        ["src/lib.rs:2:1: value can be NULL in SELECT 2 of the compound, and the header types \
          it i64, which holds no NULL"]
    );
}

#[test]
fn a_spread_in_a_later_select_keeps_its_never_null_subqueries() {
    let lib = r##"
sqlive_compose::fragment!(Counted { n: i64 }, r#"
    SELECT i.id, (SELECT count(*) FROM comments AS c WHERE c.issue_id = i.id) AS n FROM issues AS i
"#);
sqlive_compose::fragment!(Both, r#"
    SELECT a.* FROM @crate::Counted AS a UNION ALL SELECT b.* FROM @crate::Counted AS b
"#);
"##;
    let output = compile_lib(lib).unwrap_or_else(|errors| panic!("{errors:?}"));
    let code = code_of(&output, "Both.rs");
    assert!(code.contains("pub (crate) a : crate :: Counted ,"), "{code}");
}

#[test]
fn a_value_spread_that_adds_a_with_clause_types_its_alias_as_the_fragment() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Counted on projects with wanted(id TEXT) { n: i64 }, r#"
    SELECT count(*) AS n FROM wanted AS w WHERE w.id = @parent.id
"#);
sqlive_compose::read!(Counts, r#"
    SELECT @crate::Counted(parent: j, wanted: (SELECT i.project_id FROM issues AS i)) AS counted
    FROM projects AS j
"#);
"##,
    )
    .unwrap();
    let code = code_of(&output, "Counts.rs");
    assert!(code.contains("pub (crate) counted : crate :: Counted"), "{code}");
}

#[test]
fn a_fragment_whose_limit_or_compound_can_drop_its_row_is_not_one_row() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Counted { n: i64 }, r#"SELECT count(*) AS n FROM issues"#);
sqlive_compose::fragment!(Skipped { n: i64 }, r#"SELECT count(*) AS n FROM issues LIMIT 1 OFFSET 1"#);
sqlive_compose::fragment!(Crossed { n: i64 }, r#"SELECT count(*) AS n FROM issues INTERSECT SELECT 1"#);
"##,
    )
    .unwrap();
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    let one_row: Vec<_> = (0..3).map(|at| manifest["fragments"][at]["one_row"].clone()).collect();
    assert_eq!(one_row, [true, false, false]);
}

#[test]
fn a_column_that_the_where_requires_not_null_needs_no_option() {
    // Each SELECT of a compound, as a plain one.
    for sql in [
        "SELECT d.body AS value FROM drafts AS d WHERE d.body IS NOT NULL",
        "SELECT d.body AS value FROM drafts AS d WHERE d.body IS NOT NULL \
         UNION ALL SELECT e.body FROM drafts AS e WHERE e.id <> '' AND e.body IS NOT NULL",
    ] {
        let errors = compound_errors("{ value: String }", sql);
        assert!(errors.is_empty(), "{sql}: {errors:?}");
    }
}

/// A statement selects one column of a spread as it selects any column: a
/// table's column takes its STRICT type, an `Option` where a join leaves the
/// spread without a row, and a computed one takes the type the statement's
/// own header declares, beside the whole spread or not.
#[test]
fn a_read_selects_one_column_of_a_spread() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Entry { number: u32, shout: String }, r#"
    SELECT i.id AS issue_id, i.number, i.assignee_id, upper(i.title) AS shout FROM issues AS i
"#);
sqlive_compose::fragment!(Person, r#"SELECT p.id AS person_id, p.name FROM people AS p"#);
sqlive_compose::read!(Window { shout: Title }, r#"
    SELECT entry.number, entry.shout, assignee.name, entry.*, assignee.person_id AS who
    FROM @crate::Entry AS entry
    LEFT JOIN @crate::Person AS assignee ON assignee.person_id = entry.assignee_id
    ORDER BY entry.number
"#);
"##,
    )
    .unwrap();
    let code = code_of(&output, "Window.rs");
    for field in [
        // The statement's own types: the fragment declares `number` a `u32`.
        "pub (crate) number : i64",
        "pub (crate) shout : Title",
        "pub (crate) name : Option < String >",
        "pub (crate) entry : crate :: Entry",
        "pub (crate) who : Option < String >",
    ] {
        assert!(code.contains(field), "{field} in {code}");
    }
    let errors = messages(compile_lib(
        r##"
sqlive_compose::fragment!(Entry { shout: String }, r#"
    SELECT upper(i.title) AS shout FROM issues AS i
"#);
sqlive_compose::read!(Shouts, r#"SELECT entry.shout FROM @crate::Entry AS entry"#);
"##,
    ));
    assert_eq!(
        errors,
        ["src/lib.rs:5:1: Shouts computes the column shout, and its header gives shout no type"]
    );
}

/// A read of one column of a spread whose fragment is a recursive CTE takes
/// the column's NOT NULL through the CTE, as it does through any query: the
/// compiler writes the fragment's WITH inside the spread's entry.
#[test]
fn a_column_of_a_recursive_fragment_keeps_its_not_null() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Chain(project: ProjectId) { id: String }, r#"
    WITH RECURSIVE chain(id) AS (
        SELECT i.id FROM issues AS i WHERE i.project_id = :project
        UNION
        SELECT c.issue_id FROM comments AS c JOIN chain ON c.author_id = chain.id)
    SELECT chain.id FROM chain
"#);
sqlive_compose::read!(Chained(project: ProjectId), r#"
    SELECT work.id FROM @crate::Chain(project: :project) AS work
"#);
"##,
    )
    .unwrap();
    let code = code_of(&output, "Chained.rs");
    assert!(code.contains("WITH tracker__Chain__1 AS (WITH RECURSIVE"), "{code}");
    assert!(code.contains("pub (crate) id : String"), "{code}");
}

#[test]
fn a_column_for_sql_alone_has_no_field() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Keyed { project_id: sql }, r#"
    SELECT i.id AS issue_id, i.project_id FROM issues AS i
"#);
sqlive_compose::read!(Ordered { sort_key: sql }, r#"
    SELECT keyed.issue_id, upper(keyed.issue_id) AS sort_key
    FROM @crate::Keyed AS keyed ORDER BY sort_key
"#);
"##,
    )
    .unwrap();
    let ordered = code_of(&output, "Ordered.rs");
    assert!(ordered.contains("pub (crate) issue_id : String"), "{ordered}");
    // `sort_key` is computed and declares no type, and no field holds it.
    assert!(!ordered.contains("sort_key :"), "{ordered}");
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    // The fragment still returns both columns to the SQL that spreads it,
    // and each row holds a value in both, which can tell a missing row.
    assert_eq!(manifest["fragments"][0]["width"], 2);
    assert_eq!(manifest["fragments"][0]["required"], serde_json::json!([0, 1]));
}

#[test]
fn a_value_spread_for_sql_alone_has_no_field() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(LabelCount on issues { n: i64 }, r#"
    SELECT count(*) AS n FROM issue_labels AS il WHERE il.issue_id = @parent.id
"#);
sqlive_compose::fragment!(Labeled { label_count: sql }, r#"
    SELECT i.id AS issue_id, @crate::LabelCount(parent: i) AS label_count
    FROM issues AS i ORDER BY label_count
"#);
"##,
    )
    .unwrap();
    let labeled = code_of(&output, "Labeled.rs");
    assert!(labeled.contains("pub (crate) issue_id : String"), "{labeled}");
    assert!(!labeled.contains("label_count :"), "{labeled}");
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    let labeled = &manifest["fragments"][1];
    assert_eq!(labeled["width"], 2);
    // A count gives a value for every issue, so its column can tell a
    // missing row as any scalar subquery that never gives NULL does.
    assert_eq!(labeled["required"], serde_json::json!([0, 1]));
}

#[test]
fn a_column_for_sql_alone_tells_a_missing_row() {
    let lib = r##"
sqlive_compose::fragment!(Assigned { issue_id: sql }, r#"
    SELECT i.id AS issue_id, i.assignee_id FROM issues AS i
"#);
sqlive_compose::read!(Assignments, r#"
    SELECT p.name, assigned.* FROM people AS p
    LEFT JOIN @crate::Assigned AS assigned ON assigned.assignee_id = p.id
"#);
"##;
    let output = compile_lib(lib).unwrap();
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    assert_eq!(manifest["fragments"][0]["required"], serde_json::json!([0]));
    let code = code_of(&output, "Assignments.rs");
    assert!(code.contains("pub (crate) assigned : Option < crate :: Assigned >"), "{code}");
    assert!(code.contains("is_null (row , offset + 1usize) ?"), "{code}");
    // A computed column for SQL alone declares no type that says it holds a
    // value, so it tells nothing.
    let computed = lib.replace("i.id AS issue_id", "upper(i.id) AS issue_id");
    assert_eq!(
        messages(compile_lib(&computed)),
        ["src/lib.rs:5:1: Assignments spreads tracker::Assigned where its row can be missing, and it has no NOT NULL column to tell"]
    );
}

#[test]
fn a_reader_of_no_field_names_its_row_unused() {
    let output = compile_lib(
        r##"
pub mod laid {
    sqlive_compose::fragment!(Laid { issue_id: sql, project_id: sql }, r#"
        SELECT i.id AS issue_id, i.project_id FROM issues AS i
    "#);
    sqlive_compose::read!(Planned { id: sql }, r#"SELECT i.id FROM issues AS i"#);
}
"##,
    )
    .unwrap();
    let laid = code_of(&output, "Laid.rs");
    assert!(laid.contains("fn read (_row : & :: sqlive_compose"), "{laid}");
    assert!(laid.contains("_offset : usize"), "{laid}");
    let planned = code_of(&output, "Planned.rs");
    assert!(planned.contains("fn read (_row : & :: sqlive_compose"), "{planned}");
}

#[test]
fn a_column_for_sql_alone_is_one_the_sql_returns() {
    let errors = messages(compile_lib(
        r##"sqlive_compose::read!(Ordered { gone: sql }, r#"SELECT i.id FROM issues AS i"#);"##,
    ));
    assert_eq!(
        errors,
        ["src/lib.rs:1:1: Ordered declares the column gone, which its SQL does not return"]
    );
}

fn types_of(lib: &str, name: &str) -> Vec<String> {
    let output = compile_lib(lib).unwrap();
    let (_, code) = output.files.iter().find(|(file, _)| file == &format!("{name}.rs")).unwrap();
    let file = syn::parse_file(code).unwrap();
    let syn::Item::Struct(item) = &file.items[0] else { panic!("a struct comes first") };
    item.fields
        .iter()
        .map(|field| {
            let ty = &field.ty;
            format!("{}: {}", field.ident.as_ref().unwrap(), quote::quote!(#ty))
        })
        .collect()
}

#[test]
fn a_column_on_the_right_of_a_left_join_can_be_null() {
    let lib = r##"
sqlive_compose::fragment!(Assigned, r#"
    SELECT i.id, a.name, a.photo
    FROM issues AS i LEFT JOIN people AS a ON a.id = i.assignee_id
"#);
"##;
    assert_eq!(
        types_of(lib, "Assigned"),
        ["id: String", "name: Option < String >", "photo: Option < Vec < u8 > >"]
    );
}

#[test]
fn a_bare_column_is_placed_by_its_table() {
    let lib = r##"
sqlive_compose::fragment!(Assigned, r#"
    SELECT title, name
    FROM issues LEFT JOIN people ON people.id = issues.assignee_id
"#);
"##;
    assert_eq!(types_of(lib, "Assigned"), ["title: String", "name: Option < String >"]);
}

#[test]
fn a_star_takes_the_columns_the_other_items_leave() {
    let lib = r##"
sqlive_compose::fragment!(Starred, r#"
    SELECT j.*, i.title FROM projects AS j JOIN issues AS i ON i.project_id = j.id
"#);
"##;
    assert_eq!(types_of(lib, "Starred"), ["id: String", "name: String", "title: String"]);
    let errors = messages(compile_lib(
        r##"sqlive_compose::fragment!(Starred, r#"SELECT j.*, i.* FROM projects AS j JOIN issues AS i ON i.project_id = j.id"#);"##,
    ));
    assert_eq!(errors, ["src/lib.rs:1:1: Starred selects more than one `*`, so name the columns"]);
}

#[test]
fn a_scalar_subquery_can_be_null_and_a_declaration_may_say_so() {
    let lib = r##"
sqlive_compose::fragment!(Latest { latest: Option<i64> }, r#"
    SELECT i.id, (SELECT max(c.written_at) FROM comments AS c WHERE c.issue_id = i.id) AS latest
    FROM issues AS i
"#);
"##;
    assert_eq!(types_of(lib, "Latest"), ["id: String", "latest: Option < i64 >"]);
}

const NUMBERED_COMMENT: &str = r##"
sqlive_compose::fragment!(Numbered with chosen(id TEXT, issue_id TEXT, written_at INTEGER) {
    comment_id: sql, number: i64
}, r#"
    SELECT r.id AS comment_id,
           row_number() OVER (PARTITION BY r.issue_id ORDER BY r.written_at) AS number
    FROM chosen AS r
"#);
sqlive_compose::fragment!(Comment { number: i64 }, r#"
    SELECT c.id,
           (SELECT n.number
            FROM @crate::Numbered(chosen: (SELECT o.id, o.issue_id, o.written_at
                                           FROM comments AS o WHERE o.issue_id = c.issue_id)) AS n
            WHERE n.comment_id = c.id) AS number,
           (SELECT p.name FROM people AS p WHERE p.id = c.author_id) AS name
    FROM comments AS c
"#);
"##;

#[test]
fn a_subquery_that_finds_its_row_takes_the_type_its_header_gives() {
    assert_eq!(
        types_of(NUMBERED_COMMENT, "Comment"),
        ["id: String", "number: i64", "name: String"]
    );
}

#[test]
fn a_subquery_that_can_filter_out_its_row_rejects_a_non_optional_type() {
    let filtered = NUMBERED_COMMENT
        .replace("o.issue_id = c.issue_id", "o.issue_id = c.issue_id AND o.body <> ''");
    assert_eq!(
        messages(compile_lib(&filtered)),
        ["src/lib.rs:9:1: number can be NULL, and the header types it i64, which holds no NULL"]
    );
}

#[test]
fn a_computed_scalar_subquery_with_a_sql_field_adds_no_required_column() {
    let output =
        compile_lib(&NUMBERED_COMMENT.replace("{ number: i64 }", "{ number: sql }")).unwrap();
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    assert_eq!(manifest["fragments"][1]["required"], serde_json::json!([0, 2]));
}

const NUMBERED_COMMENT_THROUGH_VIEW: &str = r##"
sqlive_compose::fragment!(Numbered with chosen(id TEXT, issue_id TEXT, written_at INTEGER) {
    comment_id: sql, number: i64
}, r#"
    SELECT r.id AS comment_id,
           row_number() OVER (PARTITION BY r.issue_id ORDER BY r.written_at) AS number
    FROM chosen AS r
"#);
sqlive_compose::fragment!(Written { id: sql, issue_id: sql, written_at: sql }, r#"
    SELECT o.id, o.issue_id, o.written_at FROM comments AS o
"#);
sqlive_compose::fragment!(Comment { number: i64 }, r#"
    SELECT c.id,
           (SELECT n.number
            FROM @crate::Numbered(chosen: (SELECT w.* FROM @crate::Written AS w
                                           WHERE w.issue_id = c.issue_id)) AS n
            WHERE n.comment_id = c.id) AS number,
           (SELECT p.name FROM people AS p WHERE p.id = c.author_id) AS name
    FROM comments AS c
"#);
"##;

#[test]
fn a_subquery_that_finds_its_row_through_a_view_takes_the_type_its_header_gives() {
    assert_eq!(
        types_of(NUMBERED_COMMENT_THROUGH_VIEW, "Comment"),
        ["id: String", "number: i64", "name: String"]
    );
}

#[test]
fn a_subquery_whose_view_can_filter_out_its_row_rejects_a_non_optional_type() {
    let filtered = NUMBERED_COMMENT_THROUGH_VIEW
        .replace("FROM comments AS o\n", "FROM comments AS o WHERE o.body <> ''\n");
    assert_ne!(filtered, NUMBERED_COMMENT_THROUGH_VIEW);
    assert_eq!(
        messages(compile_lib(&filtered)),
        ["src/lib.rs:12:1: number can be NULL, and the header types it i64, which holds no NULL"]
    );
}

#[test]
fn two_columns_with_one_name_fail() {
    let output =
        compile_lib(r##"sqlive_compose::fragment!(Same { a: i64 }, r#"SELECT 1 AS a, 2 AS a"#);"##);
    assert_eq!(messages(output), ["src/lib.rs:1:1: Same returns the column a twice"]);
}

#[test]
fn a_bare_column_that_using_compares_comes_from_the_item_on_the_left() {
    let lib = r##"sqlive_compose::fragment!(Twice, r#"
    SELECT id FROM people AS a LEFT JOIN people AS b USING (id)
"#);"##;
    assert_eq!(types_of(lib, "Twice"), ["id: String"]);
}
