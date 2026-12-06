//! The WITH entries a crate's compile gives the fragments with parameters or
//! relations: one for each distinct set of values at every depth of a
//! statement, and inside a view under the view's name.

use crate::compiler::crate_compile::tests::{compile_lib, narrows_as_in_place, statement_of};

#[test]
fn a_fragment_with_inputs_is_one_entry_for_each_distinct_set_at_every_depth() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(Named(name: String) { person_id: PersonId }, r#"SELECT p.id AS person_id FROM people AS p WHERE p.name = :name"#);
sqlive_compose::fragment!(Mine(viewer: String) { person_id: PersonId }, r#"SELECT n.person_id FROM @crate::Named(name: :viewer) AS n"#);
sqlive_compose::read!(People(me: String, you: String), r#"SELECT a.*, b.*, c.* FROM @crate::Named(name: :me) AS a JOIN @crate::Mine(viewer: :me) AS b ON 1 JOIN @crate::Named(name: :you) AS c ON 1"#);
"##,
    )
    .unwrap();
    assert_eq!(
        statement_of(&output, "People.rs"),
        "WITH tracker__Named__1 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :me), \
         tracker__Mine__1 AS (SELECT n.person_id FROM tracker__Named__1 AS n), \
         tracker__Named__2 AS (SELECT p.id AS person_id FROM people AS p WHERE p.name = :you) \
         SELECT a.*, b.*, c.* FROM tracker__Named__1 AS a JOIN tracker__Mine__1 AS b ON 1 \
         JOIN tracker__Named__2 AS c ON 1"
    );
}

#[test]
fn a_parent_row_fragment_stays_where_it_stands_and_reads_an_entry_at_the_top() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(LabelsOf(hidden: i64) { issue_id: IssueId }, r#"SELECT il.issue_id FROM issue_labels AS il JOIN labels AS l ON l.id = il.label_id WHERE l.hidden = :hidden"#);
sqlive_compose::fragment!(LabelCount(hidden: i64) on issues { n: i64 }, r#"SELECT count(*) AS n FROM @crate::LabelsOf(hidden: :hidden) AS lo WHERE lo.issue_id = @parent.id"#);
sqlive_compose::read!(Counts(hidden: i64), r#"SELECT i.id, @crate::LabelCount(parent: i, hidden: :hidden) AS n FROM issues AS i"#);
"##,
    )
    .unwrap();
    assert_eq!(
        statement_of(&output, "Counts.rs"),
        "WITH tracker__LabelsOf__1 AS (SELECT il.issue_id FROM issue_labels AS il JOIN labels AS l \
         ON l.id = il.label_id WHERE l.hidden = :hidden) SELECT i.id, (SELECT count(*) AS n FROM \
         tracker__LabelsOf__1 AS lo WHERE lo.issue_id = i.id) AS n FROM issues AS i"
    );
}

#[test]
fn a_view_holds_the_entries_it_reads_in_its_own_with_under_its_name() {
    let output = compile_lib(
        r##"
sqlive_compose::fragment!(
    LabelUse with chosen(issue_id TEXT) { label_id: LabelId, uses: i64 },
    r#"SELECT il.label_id, count(*) AS uses FROM chosen JOIN issue_labels AS il ON il.issue_id = chosen.issue_id GROUP BY il.label_id"#
);
sqlive_compose::fragment!(Busy, r#"SELECT u.* FROM @crate::LabelUse(chosen: (SELECT i.id FROM issues AS i WHERE i.state = 'open')) AS u"#);
"##,
    )
    .unwrap();
    assert_eq!(
        output.view_part.sql,
        "CREATE VIEW tracker__busy AS WITH tracker__busy__tracker__LabelUse__chosen__1 (issue_id) \
         AS (SELECT i.id FROM issues AS i WHERE i.state = 'open'), \
         tracker__busy__tracker__LabelUse__1 AS (SELECT il.label_id, count(*) AS uses FROM \
         tracker__busy__tracker__LabelUse__chosen__1 AS chosen JOIN issue_labels AS il ON \
         il.issue_id = chosen.issue_id GROUP BY il.label_id) SELECT u.* FROM \
         tracker__busy__tracker__LabelUse__1 AS u;"
    );
}

#[test]
fn a_read_through_an_entry_narrows_as_the_sql_in_place_does() {
    narrows_as_in_place(
        r##"sqlive_compose::fragment!(OpenIn(project: ProjectId) { issue_id: IssueId }, r#"SELECT i.id AS issue_id FROM issues AS i WHERE i.project_id = :project AND i.state = 'open'"#);"##,
        r##"sqlive_compose::read!(Read(project: ProjectId), r#"SELECT o.* FROM @crate::OpenIn(project: :project) AS o JOIN issue_labels AS il ON il.issue_id = o.issue_id"#);"##,
        "SELECT o.* FROM (SELECT i.id AS issue_id FROM issues AS i WHERE i.project_id = \
         :project AND i.state = 'open') AS o JOIN issue_labels AS il ON il.issue_id = o.issue_id",
    );
}
