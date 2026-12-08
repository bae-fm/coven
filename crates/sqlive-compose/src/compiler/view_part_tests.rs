//! The view part of a crate: the views of its fragments that read no value
//! from outside, which crates further on name, and its piece of the schema's
//! fingerprint.

use crate::compiler::crate_compile::tests::{
    code_of, compile, compile_lib, manifest_of, narrows_as_in_place, setup, statement_of, PEOPLE,
    SCHEMA,
};
use crate::compiler::{compile_crate, CompileError, Input, Output, SchemaFingerprint, Views};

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
    assert!(code_of(&tracker, "Author.rs").contains("pub (crate) a : issues :: Authored"));
}

#[test]
fn a_view_parts_piece_lists_its_views() {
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

/// As `compile`, for a crate whose view part the app's schema runs when
/// `views` says so.
fn compile_with_views(
    name: &str,
    lib: &str,
    manifests: &[&str],
    views: Views,
) -> Result<Output, Vec<CompileError>> {
    let reader = |path: &str| match path {
        "src/lib.rs" => Ok(lib.to_owned()),
        _ => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
    };
    compile_crate(Input {
        crate_name: name.to_owned(),
        macros_crate: "sqlive_compose".into(),
        source_reader: &reader,
        manifests: manifests.iter().map(|manifest| (*manifest).to_owned()).collect(),
        setup: setup(),
        views,
    })
}

/// An interface's crate, which spreads a fragment of its own over another
/// crate's, and which no schema lists.
const INTERFACE: &str = r##"
sqlive_compose::fragment!(Named, r#"SELECT person.name FROM @people::Person AS person"#);
sqlive_compose::read!(Names, r#"SELECT named.* FROM @crate::Named AS named ORDER BY named.name"#);
"##;

#[test]
fn a_crate_with_no_view_part_spreads_its_fragments_as_with_entries() {
    let people = compile("people", &[("src/lib.rs", PEOPLE)], &[]).unwrap();
    let interface =
        compile_with_views("subsonic", INTERFACE, &[&people.manifest], Views::Absent).unwrap();
    assert_eq!(interface.view_part.sql, "");
    let manifest: serde_json::Value = serde_json::from_str(&interface.manifest).unwrap();
    assert!(manifest["fragments"][0]["class"].get("entry").is_some(), "{manifest}");
    let names = statement_of(&interface, "Names.rs");
    assert!(
        names.starts_with(
            "WITH subsonic__Named__1 AS (SELECT person.name FROM people__person AS person)"
        ),
        "{names}"
    );
    // The app's schema holds the views of people and none of the interface.
    let connection = sqlive_reads::rusqlite::Connection::open_in_memory().unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    connection.execute_batch(&people.view_part.sql).unwrap();
    connection
        .execute_batch(
            "INSERT INTO people (id, name, photo) VALUES ('p1', 'Ada', x''), ('p2', 'Bo', x'');",
        )
        .unwrap();
    let mut statement = connection.prepare(&names).unwrap();
    let rows = statement.query_map([], |row| row.get::<_, String>(0)).unwrap();
    let rows: Vec<String> = rows.map(Result::unwrap).collect();
    assert_eq!(rows, ["Ada", "Bo"]);
}

#[test]
fn a_crate_whose_schema_runs_its_view_part_spreads_its_fragments_as_views() {
    let people = manifest_of("people", PEOPLE, &[]);
    let interface = compile_with_views("subsonic", INTERFACE, &[&people], Views::InSchema).unwrap();
    assert!(interface.view_part.sql.starts_with("CREATE VIEW subsonic__named AS"));
    assert!(statement_of(&interface, "Names.rs").contains("FROM subsonic__named AS named"));
}
