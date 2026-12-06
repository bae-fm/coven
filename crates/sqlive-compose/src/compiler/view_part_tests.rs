//! The view part of a crate: the views of its fragments that read no value
//! from outside, which crates further on name, and its piece of the schema's
//! fingerprint.

use crate::compiler::crate_compile::tests::{
    code_of, compile, compile_lib, manifest_of, narrows_as_in_place, statement_of, PEOPLE,
};
use crate::compiler::SchemaFingerprint;

/// Each entry of a fingerprint, by its kind and name.
fn entries_of(piece: &SchemaFingerprint) -> Vec<(String, String)> {
    let entries: Vec<Vec<String>> = serde_json::from_str(&piece.encode()).unwrap();
    entries.into_iter().map(|entry| (entry[0].clone(), entry[1].clone())).collect()
}

#[test]
fn a_fragment_that_reads_no_input_is_a_view_that_crates_further_on_name() {
    let people = manifest_of("people", PEOPLE, &[]);
    let issues_lib = r##"
sqlive_compose::fragment!(Authored { issue_id: IssueId }, r#"
    SELECT i.id AS issue_id, p.name FROM issues AS i JOIN @people::Person AS p ON p.person_id = i.author_id
"#);
"##;
    let issues = compile("issues", &[("src/lib.rs", issues_lib)], &[&people]).unwrap();
    // The view names the view of the fragment it spreads.
    assert_eq!(
        issues.view_part.sql,
        "CREATE VIEW issues__authored AS SELECT i.id AS issue_id, p.name FROM issues AS i \
         JOIN people__person AS p ON p.person_id = i.author_id;"
    );
    assert_eq!(entries_of(&issues.view_part.piece), [("view".into(), "issues__authored".into())]);
    let manifest: serde_json::Value = serde_json::from_str(&issues.manifest).unwrap();
    let parts: Vec<&str> = manifest["view_parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| part["crate_name"].as_str().unwrap())
        .collect();
    assert_eq!(parts, ["people", "issues"]);
    // A crate that has only the issues crate's manifest runs both view parts.
    let tracker = compile(
        "tracker",
        &[(
            "src/lib.rs",
            r##"
sqlive_compose::read!(Author(issue: IssueId), r#"SELECT a.* FROM @issues::Authored AS a WHERE a.issue_id = :issue"#);
"##,
        )],
        &[&issues.manifest],
    )
    .unwrap();
    assert_eq!(
        statement_of(&tracker, "Author.rs"),
        "SELECT a.* FROM issues__authored AS a WHERE a.issue_id = :issue"
    );
    assert!(code_of(&tracker, "Author.rs").contains("pub a : issues :: Authored"));
}

#[test]
fn a_view_parts_piece_lists_its_views_and_it_names_the_setup_functions_it_calls() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Folded { folded: Option<String> }, r#"SELECT fold_case(p.name) AS folded FROM people AS p"#);
sqlive_compose::fragment!(Plain, r#"SELECT p.name FROM people AS p"#);
"##,
    )
    .unwrap();
    assert_eq!(
        entries_of(&output.view_part.piece),
        [("view".into(), "tracker__folded".into()), ("view".into(), "tracker__plain".into())]
    );
    assert_eq!(output.view_part.functions, ["fold_case"]);
    assert!(output.view_part.collations.is_empty());
}

#[test]
fn a_read_through_a_view_narrows_as_the_sql_in_place_does() {
    narrows_as_in_place(
        r##"sqlive_compose::fragment!(Issue { issue_id: IssueId }, r#"SELECT i.id AS issue_id, i.title FROM issues AS i"#);"##,
        r##"sqlive_compose::read!(Read(issue: IssueId), r#"SELECT issue.* FROM @crate::Issue AS issue WHERE issue.issue_id = :issue"#);"##,
        "SELECT issue.* FROM (SELECT i.id AS issue_id, i.title FROM issues AS i) AS issue \
         WHERE issue.issue_id = :issue",
    );
}
