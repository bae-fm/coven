use super::{parse, parse_choice, CallKind, Declared, FieldType, RustType, Variant};
use quote::quote;

#[test]
fn a_fragment_with_only_a_name_and_sql() {
    let header = parse(CallKind::Fragment, quote!(Person, r#"SELECT 1"#)).unwrap();
    assert_eq!(header.name, "Person");
    assert_eq!(header.sql, "SELECT 1");
    assert!(header.parameters.is_empty() && header.declarations.is_empty());
}

#[test]
fn parameters_declarations_and_a_trailing_comma() {
    let header = parse(
        CallKind::Fragment,
        quote!(ProjectsWith(state: IssueState) { project_id: ProjectId, opened: Option<Timestamp>, }, r#"SELECT 1"#,),
    )
    .unwrap();
    assert_eq!(header.parameters[0].name, "state");
    assert_eq!(header.parameters[0].ty, RustType("IssueState".into()));
    assert_eq!(header.declarations.len(), 2);
    assert_eq!(
        header.declarations[1].declared,
        Declared::Type(RustType("Option<Timestamp>".into()))
    );
    assert!(header.declarations[1].declared != Declared::Json(RustType("x".into())));
}

#[test]
fn a_parent_row_with_a_json_shape() {
    let header = parse(
        CallKind::Fragment,
        quote!(
            IssueLabels on issues {
                struct Label { name: String, photo: hex }
                labels: json<Vec<Label>>
            },
            r#"SELECT 1"#
        ),
    )
    .unwrap();
    assert_eq!(header.parent(), Some("issues"));
    assert_eq!(header.declarations[0].declared, Declared::Json(RustType("Vec<Label>".into())));
    assert_eq!(header.shapes[0].name, "Label");
    assert_eq!(header.shapes[0].fields[1], ("photo".into(), FieldType::Hex));
}

#[test]
fn relations_list_each_column_with_its_strict_type() {
    let header = parse(
        CallKind::Fragment,
        quote!(LabelUse with chosen(issue_id TEXT), other(a INTEGER, b BLOB) { uses: i64 }, r#"SELECT 1"#),
    )
    .unwrap();
    assert_eq!(header.relations().len(), 2);
    assert_eq!(
        header.relations()[1].columns,
        [("a".into(), "INTEGER".into()), ("b".into(), "BLOB".into())]
    );
    let without_braces =
        parse(CallKind::Fragment, quote!(Rows with chosen(issue_id TEXT), r#"SELECT 1"#)).unwrap();
    assert_eq!(without_braces.relations().len(), 1);
}

#[test]
fn a_read_takes_neither_a_parent_row_nor_relations() {
    let error = parse(CallKind::Read, quote!(Page on issues, r#"SELECT 1"#)).unwrap_err();
    assert_eq!(error.to_string(), "a read has no parent row");
    let error = parse(CallKind::Read, quote!(Page with a(b TEXT), r#"SELECT 1"#)).unwrap_err();
    assert_eq!(error.to_string(), "a read has no relations");
}

#[test]
fn a_header_without_sql_or_with_extra_tokens_is_refused() {
    assert!(parse(CallKind::Read, quote!(Page(issue: IssueId))).is_err());
    assert!(parse(CallKind::Read, quote!(Page, r#"SELECT 1"#, extra)).is_err());
}

#[test]
fn option_types_are_recognized() {
    assert_eq!(
        RustType("Option<PersonId>".into()).option_inner(),
        Some(RustType("PersonId".into()))
    );
    assert_eq!(RustType("PersonId".into()).option_inner(), None);
    assert!(RustType("Option<Vec<u8>>".into()).is_option());
}

#[test]
fn a_choice_names_a_column_for_each_variant() {
    let choice =
        parse_choice(quote!(Sort { Title = title_sort_key, Kind = r#type, Year = type, })).unwrap();
    assert_eq!(choice.name, "Sort");
    let variant = |name: &str, column: &str| Variant { name: name.into(), column: column.into() };
    assert_eq!(
        choice.variants,
        [variant("Title", "title_sort_key"), variant("Kind", "type"), variant("Year", "type")]
    );
}

#[test]
fn a_choice_with_no_column_or_a_repeated_variant_is_refused() {
    let error = |tokens| parse_choice(tokens).unwrap_err().to_string();
    assert_eq!(error(quote!(Sort {})), "a choice lists at least one column");
    assert_eq!(error(quote!(Sort { Title = a, Title = b })), "Sort lists Title twice");
    assert_eq!(error(quote!(Sort { Title = a } more)), "nothing follows the choice's columns");
    assert_eq!(error(quote!(Sort { Title = "a" })), "expected ident");
}

#[test]
fn a_column_for_sql_alone_is_declared_sql() {
    let header =
        parse(CallKind::Read, quote!(Page { sort_key: sql, other: Sql }, r#"SELECT 1"#)).unwrap();
    assert_eq!(header.declarations[0].declared, Declared::Sql);
    assert_eq!(header.declarations[1].declared, Declared::Type(RustType("Sql".into())));
}

#[test]
fn a_write_declares_no_column_for_sql_alone() {
    let error =
        parse(CallKind::Write, quote!(Touch { n: sql }, r#"UPDATE t SET n = 1 RETURNING n"#))
            .unwrap_err();
    assert_eq!(error.to_string(), "a write's columns go to Rust alone, so none is for SQL");
}

#[test]
fn a_record_lists_its_fields_after_the_declarations() {
    use super::{FieldValue, Returns, Source};
    let header = parse(
        CallKind::Read,
        quote!(
            Page(album: AlbumId) { key: sql }
            record Option<AlbumPage> {
                id = album.album_id,
                year: Option<i32> = checked year,
                cover: Option<ImageRef> = crate::shown::cover(release, version)?,
                tracks: Vec<PageTrack> { title, r#type },
            },
            r#"SELECT 1"#
        ),
    )
    .unwrap();
    let record = header.record.unwrap();
    assert_eq!((record.name.as_str(), record.returns), ("AlbumPage", Returns::AtMostOne));
    let source = |root: &str, column: Option<&str>| Source {
        root: root.into(),
        column: column.map(Into::into),
    };
    assert_eq!(record.fields[0].value, FieldValue::Source(source("album", Some("album_id"))));
    assert_eq!(record.fields[1].value, FieldValue::Checked(source("year", None)));
    assert_eq!(
        record.fields[2].value,
        FieldValue::Shaped {
            function: "crate::shown::cover".into(),
            inputs: vec![source("release", None), source("version", None)],
            fallible: true,
        }
    );
    let FieldValue::List { record: item, fields } = &record.fields[3].value else {
        panic!("a list");
    };
    assert_eq!((item.as_str(), fields[1].name.as_str()), ("PageTrack", "type"));
}

#[test]
fn a_record_has_the_shape_of_its_call() {
    let error = |kind, tokens| parse(kind, tokens).unwrap_err().to_string();
    assert_eq!(
        error(CallKind::Write, quote!(Add record Vec<Added> { id }, r#"SELECT 1"#)),
        "a write's rows go to the code that runs it, so it declares no record"
    );
    assert_eq!(
        error(CallKind::Read, quote!(Many record Albums { id }, r#"SELECT 1"#)),
        "a read's record is Vec<Name>, one for each row, or Option<Name>, for at most one"
    );
    assert_eq!(
        error(
            CallKind::Read,
            quote!(Many record Vec<Album> { tracks: Vec<Track> { id } }, r#"SELECT 1"#)
        ),
        "only a read's Option<Name> record takes a list, written name: Vec<Item> { … }"
    );
    assert_eq!(
        error(CallKind::Fragment, quote!(Album record Card { year = checked year }, r#"SELECT 1"#)),
        "year converts or shapes its value, so it declares its type"
    );
    assert_eq!(
        error(CallKind::Fragment, quote!(Album record Card { id, id }, r#"SELECT 1"#)),
        "the record names its field id twice"
    );
}

#[test]
fn only_a_fragment_is_complete() {
    let header = parse(CallKind::Fragment, quote!(Album complete(id: AlbumId), r#"SELECT 1"#));
    let header = header.unwrap();
    assert!(header.is_complete());
    assert_eq!(header.parameters[0].name, "id");
    assert!(!parse(CallKind::Fragment, quote!(Album, r#"SELECT 1"#)).unwrap().is_complete());
    assert_eq!(
        parse(CallKind::Read, quote!(Albums complete, r#"SELECT 1"#)).unwrap_err().to_string(),
        "only a fragment is complete, and this is a read"
    );
}
