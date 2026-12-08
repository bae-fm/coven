use super::{choice, fragment, read, ReadStatements, VariantStatement};
use crate::compiler::choice::ChoiceParameter;
use crate::compiler::crate_compile::tests::{code_of, compile_lib};
use crate::compiler::header::{parse, parse_choice, CallKind, Parameter, RustType};
use crate::compiler::model::{Field, FieldName, MacrosCrate, Reading};
use quote::quote;

fn field(name: &str, ty: &str, reading: Reading, column: usize) -> Field {
    Field { name: FieldName::new(name).unwrap(), ty: RustType(ty.into()), reading, column }
}

fn macros() -> MacrosCrate {
    MacrosCrate::new("sqlive_compose").unwrap()
}

/// The one statement of a read that takes no choice, `SELECT 1` with
/// `footprint`.
fn one(footprint: &[u8]) -> ReadStatements {
    ReadStatements::One { sql: "SELECT 1".into(), footprint: footprint.to_vec() }
}

#[test]
fn a_fragment_reads_each_column_at_its_offset() {
    let header = parse(CallKind::Fragment, quote!(Thing, r#"SELECT 1"#)).unwrap();
    let code = fragment(
        &header,
        &[field("a", "i64", Reading::Value, 0), field("type", "Vec<Label>", Reading::Json, 1)],
        true,
        &macros(),
    );
    assert!(code.contains("a : row . get :: < _ , i64 > (offset) ?"), "{code}");
    assert!(
        code.contains(
            "r#type : :: sqlive_compose :: generated :: json_column (row , offset + 1usize) ?"
        ),
        "{code}"
    );
    syn::parse_file(&code).unwrap();
}

#[test]
fn a_read_binds_its_request_by_name() {
    let header =
        parse(CallKind::Read, quote!(Page(a: i64, b: Option<String>), r#"SELECT 1"#)).unwrap();
    let code = read(&header, &one(b"{}"), &[field("n", "i64", Reading::Value, 0)], true, &macros());
    assert!(code.contains("(\":a\" , & self . a as"), "{code}");
    assert!(code.contains("(\":b\" , & self . b as"), "{code}");
    syn::parse_file(&code).unwrap();
}

#[test]
fn a_read_implements_the_statement_traits_a_store_takes() {
    let header = parse(CallKind::Read, quote!(Page(a: i64), r#"SELECT 1"#)).unwrap();
    let code = read(
        &header,
        &one(b"the footprint"),
        &[field("n", "i64", Reading::Value, 0)],
        true,
        &macros(),
    );
    assert!(
        code.contains("impl :: sqlive_compose :: generated :: Statement for PageParams"),
        "{code}"
    );
    assert!(code.contains("impl :: sqlive_compose :: generated :: Read for PageParams"), "{code}");
    assert!(
        code.contains("fn footprint (& self) -> & 'static [u8] { b\"the footprint\" }"),
        "{code}"
    );
    assert!(code.contains("fn sql (& self) -> & 'static str { Page :: SQL }"), "{code}");
    assert!(code.contains("type Row = PageRow"), "{code}");
    syn::parse_file(&code).unwrap();
}

#[test]
fn a_reads_request_and_row_have_no_functions_beside_the_traits() {
    let header = parse(CallKind::Read, quote!(Page(a: i64), r#"SELECT 1"#)).unwrap();
    let code = read(&header, &one(b"{}"), &[field("n", "i64", Reading::Value, 0)], true, &macros());
    let file = syn::parse_file(&code).unwrap();
    let inherent: Vec<String> = file
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Impl(item) if item.trait_.is_none() => {
                let ty = &item.self_ty;
                Some(quote!(#ty).to_string())
            }
            _ => None,
        })
        .collect();
    // The one inherent impl holds the statement's `SQL`.
    assert_eq!(inherent, ["Page"], "{code}");
}

#[test]
fn a_name_that_cannot_be_an_identifier_is_refused() {
    for name in ["my col", "self", "", "1st", "a-b", "\u{0301}a", "\u{00b7}"] {
        assert_eq!(FieldName::new(name), None, "{name}");
    }
    assert!(FieldName::new("type").is_some() && FieldName::new("r#type").is_some());
    assert!(FieldName::new("a\u{0301}\u{00b7}").is_some());
}

#[test]
fn a_read_in_a_private_module_has_no_pub_item() {
    let header = parse(CallKind::Read, quote!(Page(a: i64), r#"SELECT 1"#)).unwrap();
    let fields = [field("n", "i64", Reading::Value, 0)];
    let private = read(&header, &one(b"{}"), &fields, false, &macros());
    assert_eq!(private.matches("pub").count(), private.matches("pub (crate)").count(), "{private}");
    let exported = read(&header, &one(b"{}"), &fields, true, &macros());
    // Only the row's fields stay `pub(crate)` in an exported read.
    assert_eq!(exported.matches("pub (crate)").count(), 1, "{exported}");
    assert!(exported.contains("pub (crate) n : i64"), "{exported}");
    syn::parse_file(&private).unwrap();
}

#[test]
fn a_row_derives_clone_and_debug_and_no_partial_eq() {
    let header = parse(CallKind::Read, quote!(Page, r#"SELECT 1"#)).unwrap();
    let code = read(&header, &one(b"{}"), &[field("n", "i64", Reading::Value, 0)], true, &macros());
    assert!(code.contains("# [derive (Clone , Debug)] pub struct PageRow"), "{code}");
}

#[test]
fn a_fragment_derives_no_partial_eq() {
    let header = parse(CallKind::Fragment, quote!(Thing, r#"SELECT 1"#)).unwrap();
    let code = fragment(&header, &[field("n", "i64", Reading::Value, 0)], true, &macros());
    assert!(code.contains("# [derive (Clone , Debug)] pub struct Thing"), "{code}");
}

#[test]
fn a_read_whose_columns_are_all_for_sql_is_still_a_read() {
    let header = parse(CallKind::Read, quote!(Page, r#"SELECT 1"#)).unwrap();
    let code = read(&header, &one(b"{}"), &[], true, &macros());
    assert!(code.contains("fn read (_row :"), "{code}");
    assert!(code.contains("impl :: sqlive_compose :: generated :: Read for PageParams"), "{code}");
    assert!(!code.contains("generated :: Write"), "{code}");
    syn::parse_file(&code).unwrap();
}

#[test]
fn a_fragment_in_a_private_module_has_no_pub_item() {
    let header = parse(
        CallKind::Fragment,
        quote!(
            Thing on things {
                struct Label { name: String }
                labels: json<Vec<Label>>
            },
            r#"SELECT 1"#
        ),
    )
    .unwrap();
    let fields = [field("n", "i64", Reading::Value, 0)];
    let private = fragment(&header, &fields, false, &macros());
    assert_eq!(private.matches("pub").count(), private.matches("pub (crate)").count(), "{private}");
    let exported = fragment(&header, &fields, true, &macros());
    assert!(
        exported.contains("pub struct Thing") && exported.contains("pub fn read"),
        "{exported}"
    );
    syn::parse_file(&private).unwrap();
}

#[test]
fn a_read_with_a_choice_gives_the_sql_and_footprint_of_the_choices_value() {
    let header =
        parse(CallKind::Read, quote!(Page(sort: crate::Sort, a: i64), r#"SELECT 1"#)).unwrap();
    let parameter = Parameter { name: "sort".into(), ty: RustType("crate::Sort".into()) };
    let statement = |variant: &str, sql: &str, footprint: &[u8]| VariantStatement {
        variant: variant.into(),
        sql: sql.into(),
        footprint: footprint.to_vec(),
    };
    let statements = ReadStatements::Chosen {
        parameter: ChoiceParameter(parameter),
        statements: vec![
            statement("Title", "SELECT t", b"title"),
            statement("Number", "SELECT n", b"number"),
        ],
    };
    let fields = [field("n", "i64", Reading::Value, 0)];
    let code = read(&header, &statements, &fields, true, &macros());
    for part in [
        "match self . sort { crate :: Sort :: Title => \"SELECT t\" , crate :: Sort :: Number => \"SELECT n\" , }",
        "match self . sort { crate :: Sort :: Title => b\"title\" , crate :: Sort :: Number => b\"number\" , }",
        "pub sort : crate :: Sort",
        "vec ! [(\":a\" , & self . a as",
    ] {
        assert!(code.contains(part), "{part} in {code}");
    }
    // The choice binds no value, and the read has no one SQL text to keep.
    assert!(!code.contains("\":sort\""), "{code}");
    assert!(!code.contains("struct Page ;"), "{code}");
    syn::parse_file(&code).unwrap();
}

#[test]
fn a_choice_is_an_enum_of_its_columns() {
    let sort = parse_choice(quote!(Sort { Title = title, Number = number })).unwrap();
    let exported = choice(&sort, true);
    assert!(
        exported.contains(
            "# [derive (Clone , Copy , Debug , PartialEq , Eq)] pub enum Sort { # [doc = \"The column `title`.\"] Title ,"
        ),
        "{exported}"
    );
    assert!(choice(&sort, false).contains("pub (crate) enum Sort"));
    syn::parse_file(&exported).unwrap();
}

#[test]
fn each_item_of_a_calls_file_carries_the_calls_cfg() {
    let output = compile_lib(
        r##"
#[cfg(any(test, feature = "test-utils"))]
#[doc = "Not a cfg."]
sqlive_compose::read!(IssueTitle(issue: IssueId), r#"
    SELECT i.title FROM issues AS i WHERE i.id = :issue
"#);
sqlive_compose::read!(ProjectName(project: String), r#"
    SELECT p.name FROM projects AS p WHERE p.id = :project
"#);
"##,
    )
    .unwrap();
    let cfgs_of = |name: &str| -> Vec<Vec<String>> {
        let file = syn::parse_file(&code_of(&output, name)).unwrap();
        file.items
            .iter()
            .map(|item| {
                let attributes = match item {
                    syn::Item::Struct(item) => &item.attrs,
                    syn::Item::Impl(item) => &item.attrs,
                    _ => panic!("a read generates structs and impls"),
                };
                attributes
                    .iter()
                    .filter(|attribute| attribute.path().is_ident("cfg"))
                    .map(|attribute| quote!(#attribute).to_string())
                    .collect()
            })
            .collect()
    };
    let cfgd = cfgs_of("IssueTitle.rs");
    assert!(!cfgd.is_empty());
    for cfgs in cfgd {
        assert_eq!(cfgs, ["# [cfg (any (test , feature = \"test-utils\"))]"]);
    }
    assert!(cfgs_of("ProjectName.rs").iter().all(Vec::is_empty));
}
