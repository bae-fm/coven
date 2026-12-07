use super::{include_generated, records_file};
use quote::quote;

#[test]
fn a_call_includes_the_file_named_for_it() {
    let expansion = include_generated(quote!(IssuePage(issue: IssueId), r#"SELECT 1"#), "read!");
    assert_eq!(
        expansion.to_string(),
        quote!(include!(concat!(env!("OUT_DIR"), "/sqlive_compose/IssuePage.rs"));).to_string()
    );
}

#[test]
fn a_call_without_a_name_is_a_compile_error() {
    let expansion = include_generated(quote!("SELECT 1"), "fragment!");
    assert!(expansion.to_string().contains("compile_error"), "{expansion}");
    let expansion = include_generated(quote!(), "read!");
    assert!(expansion.to_string().contains("read! starts with the name of its call"));
}

#[test]
fn records_includes_the_crates_records_macro() {
    let expansion = records_file(quote!());
    assert_eq!(
        expansion.to_string(),
        quote!(include!(concat!(env!("OUT_DIR"), "/sqlive_compose/crate-records.rs"));).to_string()
    );
    assert!(records_file(quote!(Album)).to_string().contains("records!() takes nothing"));
}
