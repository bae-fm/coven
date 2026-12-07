use crate::compiler::crate_compile::tests::{code_of, compile_lib, messages};
use crate::compiler::Output;

/// The arms of the `match` that the generated `fn name` of the file `file`
/// returns: each value's path and the literal it gives, as text.
fn arms(output: &Output, file: &str, name: &str) -> Vec<(String, String)> {
    let file = syn::parse_file(&code_of(output, file)).unwrap();
    let function = file
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Impl(block) => Some(block),
            _ => None,
        })
        .flat_map(|block| &block.items)
        .find_map(|item| match item {
            syn::ImplItem::Fn(function) if function.sig.ident == name => Some(function),
            _ => None,
        })
        .unwrap();
    let Some(syn::Stmt::Expr(syn::Expr::Match(choice), None)) = function.block.stmts.first() else {
        panic!("{name} is no match");
    };
    choice
        .arms
        .iter()
        .map(|arm| {
            let pattern = &arm.pat;
            let syn::Expr::Lit(syn::ExprLit { lit, .. }) = &*arm.body else {
                panic!("an arm gives no literal");
            };
            let text = match lit {
                syn::Lit::Str(text) => text.value(),
                syn::Lit::ByteStr(bytes) => hex::encode(bytes.value()),
                _ => panic!("an arm gives another literal"),
            };
            (quote::quote!(#pattern).to_string(), text)
        })
        .collect()
}

const SORT: &str = "sqlive_compose::choice!(Sort { Title = title, Number = number });\n";

#[test]
fn a_read_with_a_choice_has_a_statement_and_a_footprint_for_each_value() {
    let lib = format!(
        "{SORT}{}",
        r##"
sqlive_compose::read!(
    Window(sort: crate::Sort, project: ProjectId) { key_0: SortValue },
    r#"SELECT i.id, i.{sort} AS key_0 FROM issues AS i
       WHERE i.project_id = :project ORDER BY i.{sort}, i.id"#
);
"##
    );
    let output = compile_lib(&lib).unwrap();
    let statements = arms(&output, "Window.rs", "sql");
    assert_eq!(statements.len(), 2);
    assert_eq!(statements[0].0, "crate :: Sort :: Title");
    assert!(statements[0].1.contains("i.title AS key_0"), "{}", statements[0].1);
    assert!(statements[0].1.contains("ORDER BY i.title, i.id"), "{}", statements[0].1);
    assert_eq!(statements[1].0, "crate :: Sort :: Number");
    assert!(statements[1].1.contains("ORDER BY i.number, i.id"), "{}", statements[1].1);
    let footprints = arms(&output, "Window.rs", "footprint");
    assert_eq!(footprints.len(), 2);
    assert_ne!(footprints[0].1, footprints[1].1);
    let code = code_of(&output, "Window.rs");
    assert!(code.contains("pub (crate) key_0 : SortValue"), "{code}");
    assert!(code_of(&output, "Sort.rs").contains("pub enum Sort"));
    // The report keeps the SQL as its author wrote it.
    assert!(output.calls[0].sql.contains("ORDER BY i.{sort}"), "{}", output.calls[0].sql);
    assert_eq!(output.calls.len(), 1);
}

#[test]
fn a_column_the_schema_lacks_under_one_value_fails_and_names_the_value() {
    let errors = messages(compile_lib(
        r##"
sqlive_compose::choice!(Sort { Title = title, Missing = missing });
sqlive_compose::read!(Window(sort: crate::Sort), r#"SELECT i.{sort} AS key_0 FROM issues AS i WHERE i.id = 'a'"#);
"##,
    ));
    assert_eq!(
        errors,
        ["src/lib.rs:3:1: Window with sort = Sort::Missing: no such column: i.missing"]
    );
}

#[test]
fn a_column_whose_type_differs_between_values_needs_a_declaration() {
    let errors = messages(compile_lib(&format!(
        "{SORT}{}",
        r##"sqlive_compose::read!(Window(sort: crate::Sort), r#"SELECT i.{sort} AS key_0 FROM issues AS i WHERE i.id = 'a'"#);"##
    )));
    assert_eq!(
        errors,
        ["src/lib.rs:2:1: Window types key_0 as String with sort = Sort::Title and as i64 with sort = Sort::Number, so its header gives key_0 one type"]
    );
}

/// The errors of a crate whose `src/lib.rs` declares `Sort` and holds `calls`.
fn errors_with_sort(calls: &str) -> Vec<String> {
    messages(compile_lib(&format!("{SORT}{calls}")))
}

const NO_CHOICE: &str = "is no choice parameter of its header: a choice parameter's type is a choice! of the crate, written from crate::";

#[test]
fn a_marker_of_a_parameter_that_is_no_choice_fails() {
    let errors = errors_with_sort(
        r##"sqlive_compose::read!(Plain(sort: i64), r#"SELECT i.{sort} FROM issues AS i WHERE i.number = 1"#);"##,
    );
    assert_eq!(errors, [format!("src/lib.rs:2:1: Plain writes {{sort}}, and sort {NO_CHOICE}")]);
}

#[test]
fn a_choice_named_by_another_path_than_the_crates_is_no_choice() {
    let errors = errors_with_sort(
        r##"sqlive_compose::read!(Imported(sort: Sort), r#"SELECT i.{sort} FROM issues AS i WHERE i.number = 1"#);"##,
    );
    assert_eq!(errors, [format!("src/lib.rs:2:1: Imported writes {{sort}}, and sort {NO_CHOICE}")]);
}

#[test]
fn a_choice_parameter_that_the_sql_never_marks_fails() {
    let errors = errors_with_sort(
        r##"sqlive_compose::read!(Unused(sort: crate::Sort) { key_0: String }, r#"SELECT i.title AS key_0 FROM issues AS i WHERE i.id = 'a'"#);"##,
    );
    assert_eq!(
        errors,
        ["src/lib.rs:2:1: Unused declares the choice sort, which its SQL never writes as {sort}"]
    );
}

#[test]
fn a_choice_binds_no_value() {
    let errors = errors_with_sort(
        r##"sqlive_compose::read!(Bound(sort: crate::Sort), r#"SELECT i.{sort} FROM issues AS i WHERE i.number = :sort"#);"##,
    );
    assert_eq!(
        errors,
        ["src/lib.rs:2:1: Bound reads :sort, and the choice sort binds no value: write {sort}"]
    );
}

#[test]
fn a_read_takes_one_choice() {
    let errors = errors_with_sort(
        r##"sqlive_compose::read!(Two(sort: crate::Sort, other: crate::Sort), r#"SELECT i.{sort}, i.{other} FROM issues AS i"#);"##,
    );
    assert_eq!(errors, ["src/lib.rs:2:1: Two takes a second choice, other, and a read takes one"]);
}

#[test]
fn a_fragment_takes_no_choice() {
    let errors = errors_with_sort(
        r##"sqlive_compose::fragment!(InFragment(sort: crate::Sort), r#"SELECT i.title FROM issues AS i"#);"##,
    );
    assert_eq!(errors, ["src/lib.rs:2:1: InFragment takes a choice, and only a read! takes one"]);
}

#[test]
fn a_write_takes_no_choice() {
    let errors = errors_with_sort(
        r##"sqlive_compose::write!(InWrite, r#"UPDATE issues SET {sort} = 1"#);"##,
    );
    assert_eq!(errors, ["src/lib.rs:2:1: InWrite takes a choice, and only a read! takes one"]);
}

#[test]
fn a_place_read_whole_under_several_values_gives_one_warning_that_names_them() {
    let output = compile_lib(&format!(
        "{SORT}{}",
        r##"sqlive_compose::read!(Every(sort: crate::Sort) { key_0: String }, r#"SELECT i.{sort} AS key_0 FROM issues AS i"#);"##
    ))
    .unwrap();
    let warnings: Vec<String> = output.warnings.iter().map(ToString::to_string).collect();
    // `issues` stands at column 31 of the SQL as written, whichever column
    // the marker stands for.
    assert_eq!(
        warnings,
        ["src/lib.rs:2:1: Every reads every row of issues at line 1, column 31 of its SQL: nothing narrows `i`, with sort = Sort::Title or sort = Sort::Number"]
    );
}
