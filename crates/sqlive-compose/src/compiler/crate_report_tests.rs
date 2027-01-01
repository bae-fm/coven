use super::{unread_sql_columns, ReportedSpread};
use crate::compiler::crate_compile::tests::{compile, compile_lib};
use crate::compiler::CallKind;

#[test]
fn each_call_is_reported_with_its_place_sql_and_own_reads() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Person, r#"SELECT p.id AS person_id, p.name FROM people AS p"#,);
sqlive_compose::read!(
    Titles,
    r#"
    WITH recent AS (SELECT i.id, i.author_id FROM main.Issues AS i)
    SELECT t.title, author.*
    FROM recent AS r
    JOIN issues AS t ON t.id = r.id
    JOIN @tracker::Person AS author ON author.person_id = r.author_id
    WHERE t.project_id IN (SELECT id FROM "Projects")
"#
);
"##,
    )
    .unwrap();
    let found: Vec<_> = output
        .calls
        .iter()
        .map(|call| {
            (
                call.kind,
                call.name.as_str(),
                call.location.to_string(),
                call.reads.iter().map(String::as_str).collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (CallKind::Fragment, "Person", "src/lib.rs:2:1".to_owned(), vec!["people"]),
            (CallKind::Read, "Titles", "src/lib.rs:3:1".to_owned(), vec!["issues", "projects"]),
        ]
    );
    assert_eq!(output.calls[0].sql, "SELECT p.id AS person_id, p.name FROM people AS p");
    assert!(output.calls[1].sql.contains("JOIN @tracker::Person AS author"));
}

/// The list of a crate's reads gives each read's SQL as it runs, with its
/// spreads expanded and a statement for each variant of its choice, and leaves
/// out a read that only tests compile.
#[test]
fn a_crates_reads_are_listed_with_the_statements_they_run() {
    let output = compile_lib(
        r##"
sqlive_compose::choice!(Order { Name = name, Added = id });
sqlive_compose::fragment!(Person, r#"SELECT p.id AS person_id, p.name FROM people AS p"#);
sqlive_compose::read!(
    People(order: crate::Order, least: i64),
    r#"SELECT p.id FROM people AS p WHERE p.id > :least ORDER BY p.{order}"#
);
#[cfg(test)]
sqlive_compose::read!(Planted, r#"SELECT p.id FROM people AS p"#);
#[cfg(any(test, feature = "test-utils"))]
sqlive_compose::read!(Fixture, r#"SELECT p.id FROM people AS p"#);
#[cfg(feature = "export")]
sqlive_compose::read!(Exported, r#"SELECT p.id FROM people AS p"#);
"##,
    )
    .unwrap();
    let [people, exported] = &output.reads[..] else { panic!("{:?}", output.reads) };
    assert_eq!(people.path, "tracker::People");
    assert_eq!(exported.path, "tracker::Exported", "a feature that the app may turn on");
    let parameters: Vec<_> =
        people.parameters.iter().map(|one| (one.name.as_str(), one.ty.as_str())).collect();
    assert_eq!(parameters, [("least", "i64")]);
    let statements: Vec<_> = people
        .statements
        .iter()
        .map(|one| (one.variant.as_deref().unwrap(), one.sql.rsplit("ORDER BY ").next().unwrap()))
        .collect();
    assert_eq!(statements, [("Name", "p.name"), ("Added", "p.id")]);
}

/// The list of a crate's writes gives each write's SQL as it runs, and leaves
/// out a write that only tests compile.
#[test]
fn a_crates_writes_are_listed_with_the_sql_they_run() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Person { person_id: sql }, r#"SELECT p.id AS person_id FROM people AS p"#);
sqlive_compose::write!(
    Rename(name: String),
    r#"UPDATE people SET name = :name WHERE id IN (SELECT one.person_id FROM @crate::Person AS one)"#
);
#[cfg(test)]
sqlive_compose::write!(Plant(name: String), r#"UPDATE people SET name = :name"#);
"##,
    )
    .unwrap();
    let [rename] = &output.writes[..] else { panic!("{:?}", output.writes) };
    assert_eq!(rename.path, "tracker::Rename");
    assert!(rename.sql.starts_with("UPDATE people SET name = :name"), "{}", rename.sql);
    assert!(!rename.sql.contains("@crate"), "its spread is expanded: {}", rename.sql);
    assert!(output.reads.is_empty(), "{:?}", output.reads);
}

/// The people crate's fragments: `Person` keeps its id for SQL alone, which
/// its own `ORDER BY` names, and `Named` keeps one that only other
/// statements can name.
const PEOPLE: &str = r##"
sqlive_compose::fragment!(Person { person_id: sql }, r#"
    SELECT p.id AS person_id, p.name FROM people AS p ORDER BY person_id LIMIT 10
"#);
sqlive_compose::fragment!(Named { person_id: sql }, r#"SELECT p.id AS person_id, p.name FROM people AS p"#);
sqlive_compose::fragment!(Everyone, r#"SELECT named.* FROM @crate::Named AS named"#);
"##;

#[test]
fn each_call_reports_its_spreads_and_its_columns_for_sql_alone() {
    let output = compile_lib(PEOPLE).unwrap();
    let everyone = &output.calls[2];
    assert_eq!(everyone.path, "tracker::Everyone");
    assert_eq!(
        everyone.spreads,
        [ReportedSpread {
            fragment: "tracker::Named".into(),
            alias: Some("named".into()),
            in_from: true,
        }]
    );
    assert_eq!(output.calls[1].sql_alone, ["person_id"]);
}

/// The tracker crate's read of the authors, which spreads `Everyone` and
/// joins on the column `column` of it.
fn authors(column: &str) -> String {
    format!(
        r##"
sqlive_compose::read!(Authors, r#"
    SELECT i.title FROM issues AS i JOIN @people::Everyone AS who ON who.{column} = i.author_id
"#);
"##
    )
}

/// The people crate's manifest.
fn people() -> String {
    compile("people", &[("src/lib.rs", PEOPLE)], &[]).unwrap().manifest
}

/// The messages of the columns for SQL alone that the workspace of the
/// crates whose manifests are `manifests` reads nowhere.
fn unread(manifests: &[String]) -> Vec<String> {
    unread_sql_columns(manifests).unwrap().iter().map(ToString::to_string).collect()
}

#[test]
fn a_column_for_sql_alone_that_no_statement_of_the_workspace_names_is_reported() {
    assert_eq!(
        unread(&[people()]),
        ["src/lib.rs:5:1: people::Named declares person_id for SQL alone, and no statement names it: remove the column, or give it a field"]
    );
}

#[test]
fn a_statement_names_a_column_through_a_fragment_that_passes_it_on() {
    let people = people();
    let tracker = compile("tracker", &[("src/lib.rs", &authors("person_id"))], &[&people]).unwrap();
    assert!(unread(&[people, tracker.manifest]).is_empty());
}

/// A crate whose fragment `Listed` has three columns for SQL alone, and whose
/// read `InOrder` runs `sql`. The read's choice `order` picks two of them.
fn listed_in_order(sql: &str) -> String {
    format!(
        r##"
sqlive_compose::choice!(IssueOrder {{ Title = by_title, Number = by_number }});
sqlive_compose::fragment!(Listed {{ by_title: sql, by_number: sql, by_author: sql }}, r#"
    SELECT i.id, i.title AS by_title, i.number AS by_number, i.author_id AS by_author
    FROM issues AS i
"#);
sqlive_compose::read!(InOrder(order: crate::IssueOrder), r#"{sql}"#);
"##
    )
}

/// The message of `Listed`'s column that no variant of `InOrder`'s choice
/// picks.
const BY_AUTHOR_UNREAD: &str = "src/lib.rs:3:1: tracker::Listed declares by_author for SQL alone, and no statement names it: remove the column, or give it a field";

#[test]
fn a_read_with_a_choice_reports_the_sql_of_each_variant() {
    let lib =
        listed_in_order("SELECT listed.id FROM @crate::Listed AS listed ORDER BY listed.{order}");
    let calls = compile_lib(&lib).unwrap().calls;
    assert!(calls[0].variant_sql.is_empty());
    assert_eq!(
        calls[1].variant_sql,
        [
            "SELECT listed.id FROM @crate::Listed AS listed ORDER BY listed.by_title",
            "SELECT listed.id FROM @crate::Listed AS listed ORDER BY listed.by_number",
        ]
    );
}

#[test]
fn a_choices_marker_names_the_column_of_each_variant() {
    let lib =
        listed_in_order("SELECT listed.id FROM @crate::Listed AS listed ORDER BY listed.{order}");
    assert_eq!(unread_in(&lib), [BY_AUTHOR_UNREAD]);
}

#[test]
fn a_choices_marker_names_the_column_of_each_variant_through_a_cte() {
    let lib = listed_in_order(
        "WITH picks AS (SELECT picked.* FROM @crate::Listed AS picked)
         SELECT pick.id FROM picks AS pick ORDER BY pick.{order}",
    );
    assert_eq!(unread_in(&lib), [BY_AUTHOR_UNREAD]);
}

#[test]
fn a_column_of_the_same_name_of_another_spread_names_nothing() {
    let people = people();
    let tracker = compile("tracker", &[("src/lib.rs", &authors("name"))], &[&people]).unwrap();
    assert_eq!(unread(&[people, tracker.manifest]).len(), 1);
}

#[test]
fn a_text_that_is_no_manifest_fails_the_check() {
    assert!(unread_sql_columns(&["no manifest".to_owned()]).is_err());
}

#[test]
fn a_complete_fragments_columns_for_sql_alone_are_skipped() {
    let complete = PEOPLE.replace("fragment!(Named {", "fragment!(Named complete {");
    let people = compile("people", &[("src/lib.rs", &complete)], &[]).unwrap();
    assert!(people.calls[1].sql_alone.is_empty());
    assert!(unread_sql_columns(&[people.manifest]).unwrap().is_empty());
}

/// The columns for SQL alone that no statement of the one crate whose
/// `src/lib.rs` is `lib` names.
fn unread_in(lib: &str) -> Vec<String> {
    unread(&[compile("tracker", &[("src/lib.rs", lib)], &[]).unwrap().manifest])
}

#[test]
fn a_value_spread_names_its_fragments_column() {
    let lib = r##"
sqlive_compose::fragment!(NextNumber { next: sql }, r#"
    SELECT coalesce(max(i.number) + 1, 1) AS next FROM issues AS i
"#);
sqlive_compose::write!(Renumber(id: String), r#"
    UPDATE issues SET number = @crate::NextNumber WHERE id = :id
"#);
"##;
    assert!(unread_in(lib).is_empty());
}

#[test]
fn a_relations_rows_name_their_fragments_columns() {
    let lib = r##"
sqlive_compose::fragment!(Chosen { issue_id: sql }, r#"SELECT i.id AS issue_id FROM issues AS i"#);
sqlive_compose::fragment!(Counted with chosen(issue_id TEXT) { uses: i64 }, r#"
    SELECT count(*) AS uses FROM chosen
"#);
sqlive_compose::read!(ChosenCount, r#"
    SELECT counted.* FROM @crate::Counted(chosen: @crate::Chosen) AS counted
"#);
"##;
    assert!(unread_in(lib).is_empty());
}

#[test]
fn a_cte_over_a_spread_passes_its_columns_on_under_its_own_alias() {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);
sqlive_compose::read!(PickedTitles, r#"
    WITH picks AS (SELECT picked.* FROM @crate::Picked AS picked)
    SELECT i.title FROM issues AS i JOIN picks AS pick ON pick.issue_id = i.id
"#);
"##;
    assert!(unread_in(lib).is_empty());
    let unnamed = lib.replace("pick.issue_id = i.id", "pick.title = i.title");
    assert_eq!(unread_in(&unnamed).len(), 1);
}

#[test]
fn a_cte_over_a_spread_passes_its_columns_on_into_a_relations_rows() {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id FROM issues AS i"#);
sqlive_compose::fragment!(Counted with chosen(id TEXT) { uses: i64 }, r#"
    SELECT count(*) AS uses FROM chosen
"#);
sqlive_compose::read!(PickedCount, r#"
    WITH picks AS (SELECT picked.* FROM @crate::Picked AS picked)
    SELECT counted.* FROM @crate::Counted(chosen: (SELECT * FROM picks)) AS counted
"#);
"##;
    assert!(unread_in(lib).is_empty());
}

#[test]
fn a_plain_star_in_the_first_cte_passes_its_spreads_columns_on() {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);
sqlive_compose::read!(PickedTitles, r#"
    WITH picks AS (SELECT * FROM @crate::Picked AS picked)
    SELECT i.title FROM issues AS i JOIN picks AS pick ON pick.issue_id = i.id
"#);
"##;
    assert!(unread_in(lib).is_empty());
}

#[test]
fn a_star_in_a_query_around_no_spread_names_nothing() {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);
sqlive_compose::read!(PickedTitles, r#"
    SELECT picked.title FROM @crate::Picked AS picked
    WHERE EXISTS (SELECT * FROM issue_labels AS l WHERE l.issue_id = picked.title)
"#);
"##;
    assert_eq!(unread_in(lib).len(), 1);
}

#[test]
fn a_spread_that_stands_in_a_from_clause_as_a_subquery_is_in_from() {
    let lib = r##"
sqlive_compose::fragment!(Picks with chosen(issue_id TEXT) { issue_id: sql }, r#"
    SELECT chosen.issue_id FROM chosen
"#);
sqlive_compose::read!(Commented, r#"
    SELECT i.id FROM issues AS i WHERE EXISTS (
        SELECT 1 FROM @crate::Picks(chosen: (
            SELECT c.issue_id FROM comments AS c WHERE c.issue_id = i.id
        )) AS pick
    )
"#);
"##;
    let manifest = compile("tracker", &[("src/lib.rs", lib)], &[]).unwrap().manifest;
    assert!(manifest.contains(r#""in_from": true"#), "{manifest}");
    assert_eq!(unread(&[manifest]).len(), 1);
}

/// Checks that a statement names `Picked`'s column through the CTE `picks`
/// written as `form`, and that a statement naming another column of the
/// CTE doesn't.
fn assert_cte_passes_on(form: &str) {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);
sqlive_compose::read!(PickedTitles, r#"
    WITH picks AS (SELECT picked.* FROM @crate::Picked AS picked)
    SELECT i.title FROM issues AS i JOIN picks AS pick ON pick.issue_id = i.id
"#);
"##
    .replace("WITH picks AS (", form);
    assert!(unread_in(&lib).is_empty());
    let unnamed = lib.replace("pick.issue_id = i.id", "pick.title = i.title");
    assert_eq!(unread_in(&unnamed).len(), 1);
}

#[test]
fn a_materialized_cte_passes_a_spreads_columns_on() {
    assert_cte_passes_on("WITH picks AS MATERIALIZED (");
}

#[test]
fn a_cte_that_is_not_materialized_passes_a_spreads_columns_on() {
    assert_cte_passes_on("WITH picks AS not materialized (");
}

#[test]
fn a_recursive_cte_passes_a_spreads_columns_on() {
    assert_cte_passes_on("WITH RECURSIVE picks AS (");
}

#[test]
fn a_ctes_column_list_takes_a_spreads_columns_in_order() {
    let lib = r##"
sqlive_compose::fragment!(Picked { issue_id: sql }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);
sqlive_compose::read!(PickedTitles, r#"
    WITH picks (id, title) AS MATERIALIZED (SELECT picked.* FROM @crate::Picked AS picked)
    SELECT i.title FROM issues AS i JOIN picks AS pick ON pick.title = i.title
"#);
"##;
    assert!(unread_in(lib).is_empty());
}
