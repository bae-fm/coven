use crate::compiler::crate_compile::tests::{code_of, compile, compile_lib, manifest_of, messages};

/// A fragment that declares a record, and a read that nests it in a record
/// of its own, beside a column of its row.
const CARD: &str = r##"
sqlive_compose::fragment!(Person { person_id: PersonId } record PersonCard { id = person_id, name, photo }, r#"
    SELECT p.id AS person_id, p.name, p.photo FROM people AS p
"#);
sqlive_compose::read!(Authors record Vec<AuthorRow> { author, title }, r#"
    SELECT i.title, author.* FROM issues AS i JOIN @crate::Person AS author ON author.person_id = i.author_id
"#);
"##;

#[test]
fn a_read_nests_the_record_of_a_fragment_it_spreads() {
    let output = compile_lib(CARD).unwrap();
    let person = code_of(&output, "Person.rs");
    for text in [
        "pub struct PersonCard",
        "pub id : PersonId",
        "pub photo : Vec < u8 >",
        "derive (Clone , Debug , PartialEq)",
        "pub fn record (self) -> :: sqlive_compose :: generated :: sqlive_reads :: SqliteResult < crate :: PersonCard >",
        "id : row . person_id ,",
    ] {
        assert!(person.contains(text), "{text} in {person}");
    }
    let authors = code_of(&output, "Authors.rs");
    for text in [
        "pub struct AuthorRow",
        "pub author : crate :: PersonCard",
        "fn records (rows : Vec < Self >)",
        "SqliteResult < Vec < crate :: AuthorRow > >",
        "author : crate :: Person :: record (row . author) ?",
    ] {
        assert!(authors.contains(text), "{text} in {authors}");
    }
    let manifest: serde_json::Value = serde_json::from_str(&output.manifest).unwrap();
    assert_eq!(manifest["fragments"][0]["record"], "tracker::PersonCard");
}

#[test]
fn the_crates_records_macro_lists_each_pub_record() {
    let output = compile_lib(CARD).unwrap();
    let (_, text) = output.files.iter().find(|(name, _)| name == "crate-records.rs").unwrap();
    assert!(text.contains("macro_rules! tracker_records"), "{text}");
    assert!(
        text.contains("$crate::AuthorRow { author: $crate::PersonCard, title: String }"),
        "{text}"
    );
    assert!(
        text.contains("$crate::PersonCard { id: PersonId, name: String, photo: Vec<u8> }"),
        "{text}"
    );
}

#[test]
fn a_record_takes_every_column_of_its_row() {
    let lib = CARD.replace("{ id = person_id, name, photo }", "{ id = person_id, name }");
    assert_eq!(
        messages(compile_lib(&lib)),
        ["src/lib.rs:2:1: Person returns photo, which no field of its record PersonCard takes and no shaping function reads: take it in a field, pass it to a function, or declare it photo: sql"]
    );
    let lib =
        CARD.replace("{ id = person_id, name, photo }", "{ id = person_id, name, photo, mail }");
    assert_eq!(
        messages(compile_lib(&lib)),
        ["src/lib.rs:2:1: Person's record PersonCard takes mail for mail, and Person returns no column or spread mail"]
    );
}

#[test]
fn a_column_for_sql_alone_reaches_no_record() {
    let lib = CARD
        .replace("{ person_id: PersonId }", "{ person_id: sql }")
        .replace("id = person_id, ", "");
    let output = compile_lib(&lib).unwrap();
    assert!(code_of(&output, "Person.rs").contains("pub struct PersonCard"));
}

#[test]
fn a_record_nests_only_a_fragment_that_declares_one() {
    let lib = CARD.replace(" record PersonCard { id = person_id, name, photo }", "");
    assert_eq!(
        messages(compile_lib(&lib)),
        ["src/lib.rs:5:1: Authors's record AuthorRow nests the spread author in author, and tracker::Person declares no record"]
    );
}

#[test]
fn two_reads_of_one_record_give_it_the_same_fields() {
    let second = r##"
sqlive_compose::read!(Writers record Vec<AuthorRow> { author, title = number }, r#"
    SELECT i.number, author.* FROM issues AS i JOIN @crate::Person AS author ON author.person_id = i.author_id
"#);
"##;
    let errors = messages(compile_lib(&format!("{CARD}{second}")));
    assert_eq!(
        errors,
        ["src/lib.rs:9:1: Writers gives the record AuthorRow { author: crate::PersonCard, title: i64 }, and the call at src/lib.rs:5:1 gives it { author: crate::PersonCard, title: String }"]
    );
    let same = second.replace("title = number", "title").replace("i.number", "i.title");
    let output = compile_lib(&format!("{CARD}{same}")).unwrap();
    assert!(!code_of(&output, "Writers.rs").contains("struct AuthorRow"));
    assert!(code_of(&output, "Writers.rs").contains("Vec < crate :: AuthorRow >"));
}

#[test]
fn a_field_checks_converts_and_shapes_its_columns() {
    let lib = r##"
sqlive_compose::read!(
    Numbers(issue: IssueId)
    record Option<Numbered> {
        number: u32 = checked number,
        assignee: String = assignee_id,
        line: String = crate::shown::line(title, number),
        label: Label = crate::shown::label(title)?,
    },
    r#"SELECT i.number, i.assignee_id, i.title FROM issues AS i WHERE i.id = :issue"#
);
"##;
    let code = code_of(&compile_lib(lib).unwrap(), "Numbers.rs");
    for text in [
        "pub struct Numbered",
        "at_most_one (rows) ?",
        "checked :: < _ , u32 > (row . number . clone () , 0usize , \"number\") ?",
        "not_null (row . assignee_id , 1usize , \"assignee_id\") ?",
        "crate :: shown :: line (row . title . clone () , row . number)",
        "crate :: shown :: label (row . title) . map_err (| error | :: sqlive_compose :: generated :: shaping_failed (\"Numbered.label\" , error)) ?",
    ] {
        assert!(code.contains(text), "{text} in {code}");
    }
    let wrong = lib.replace("assignee: String = assignee_id", "assignee: i64 = assignee_id");
    assert_eq!(
        messages(compile_lib(&wrong)),
        ["src/lib.rs:2:1: Numbers's record Numbered types assignee i64, and assignee_id is Option<String>: a field takes its value's type, or that type without the Option, failing the read on NULL"]
    );
}

/// A read of an issue's comments with the issue once, as its head.
const HEAD: &str = r##"
sqlive_compose::fragment!(Opened(issue: IssueId) { issue_id: sql } record OpenedIssue { title }, r#"
    SELECT i.id AS issue_id, i.title FROM issues AS i WHERE i.id = :issue
"#);
sqlive_compose::read!(
    Thread(issue: IssueId)
    record Option<ThreadPage> { issue, comments: Vec<ThreadComment> { id, body } },
    r#"
    SELECT issue.*, c.id, c.body
    FROM @crate::Opened(issue: :issue) AS issue JOIN comments AS c ON 1
    WHERE c.issue_id = :issue
"#);
"##;

#[test]
fn a_head_comes_from_the_first_row_and_the_list_from_every_row() {
    let output = compile_lib(HEAD).unwrap();
    let code = code_of(&output, "Thread.rs");
    for text in [
        "pub struct ThreadPage",
        "pub comments : Vec < crate :: ThreadComment >",
        "pub struct ThreadComment",
        "SqliteResult < Option < crate :: ThreadPage > >",
        "issue : crate :: Opened :: record (row . issue . clone ()) ?",
        "comments : std :: iter :: once (row) . chain (rows) . map (item)",
    ] {
        assert!(code.contains(text), "{text} in {code}");
    }
    let from_column = HEAD
        .replace("{ issue, comments", "{ issue, body, comments")
        .replace("{ id, body }", "{ id }");
    assert_eq!(
        messages(compile_lib(&from_column)),
        ["src/lib.rs:5:1: Thread's record ThreadPage takes its head field body from body, which is no spread: the head takes the spreads that each row repeats"]
    );
}

#[test]
fn a_records_fields_keep_the_order_its_header_names_them_in() {
    let lib = HEAD.replace(
        "{ issue, comments: Vec<ThreadComment> { id, body } }",
        "{ comments: Vec<ThreadComment> { id, body }, issue }",
    );
    let output = compile_lib(&lib).unwrap();
    let code = code_of(&output, "Thread.rs");
    let page = &code[code.find("pub struct ThreadPage").unwrap()..];
    let comments = page.find("pub comments :").unwrap();
    let issue = page.find("pub issue :").unwrap();
    assert!(comments < issue, "{page}");
    let (_, records) = output.files.iter().find(|(name, _)| name == "crate-records.rs").unwrap();
    assert!(
        records.contains(
            "$crate::ThreadPage { comments: Vec<$crate::ThreadComment>, issue: $crate::OpenedIssue }"
        ),
        "{records}"
    );
}

#[test]
fn a_record_nests_another_crates_record_and_names_none_of_its_columns() {
    let people = manifest_of("people", &CARD[..CARD.find("sqlive_compose::read!").unwrap()], &[]);
    let lib = r##"
sqlive_compose::read!(Authors record Vec<AuthorRow> { author, title }, r#"
    SELECT i.title, author.* FROM issues AS i JOIN @people::Person AS author ON author.person_id = i.author_id
"#);
"##;
    let output = compile("tracker", &[("src/lib.rs", lib)], &[&people]).unwrap();
    let code = code_of(&output, "Authors.rs");
    assert!(code.contains("pub author : people :: PersonCard"), "{code}");
    assert!(code.contains("people :: Person :: record (row . author) ?"), "{code}");
    let column = lib.replace("{ author, title }", "{ name = author.name, title }");
    assert_eq!(
        messages(compile("tracker", &[("src/lib.rs", &column)], &[&people])),
        ["src/lib.rs:2:1: Authors's record AuthorRow takes author.name for name, and people::Person is another crate's fragment, whose columns that crate reads: nest its record"]
    );
}

#[test]
fn a_complete_fragment_raises_no_unread_warning_and_its_record_leaves_columns_out() {
    let complete = CARD
        .replace("Person { person_id: PersonId }", "Person complete { person_id: PersonId }")
        .replace("{ id = person_id, name, photo }", "{ id = person_id, name }");
    let output = compile_lib(&complete).unwrap();
    let person = code_of(&output, "Person.rs");
    assert!(
        person.contains("# [allow (dead_code)] # [derive (Clone , Debug)] pub struct Person"),
        "{person}"
    );
    assert!(person.contains("pub name : String ,"), "{person}");
    assert!(!person.contains("pub photo"), "{person}");
    let unmarked = code_of(&compile_lib(CARD).unwrap(), "Person.rs");
    assert!(!unmarked.contains("allow (dead_code)"), "{unmarked}");
}
