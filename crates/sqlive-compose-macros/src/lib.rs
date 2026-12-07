//! The `fragment!`, `read!`, `write!`, `choice!` and `records!` macros of
//! sqlive-compose. Each expands to one line that includes the Rust the
//! compiler wrote while the app's build script ran (`sqlive-compose`, section
//! 10 of its spec). A call's macro reads nothing of the call but its name,
//! which is the generated file's name, and `records!` includes the crate's
//! records macro.

use proc_macro::TokenStream;
use proc_macro2::TokenTree;
use quote::quote;

/// Offers a SQL `SELECT` to the reads that spread it: `fragment!(Name …,
/// r#"SQL"#)`.
#[proc_macro]
pub fn fragment(input: TokenStream) -> TokenStream {
    include_generated(input.into(), "fragment!").into()
}

/// Declares a read that an app runs as a live query: `read!(Name …,
/// r#"SQL"#)`.
#[proc_macro]
pub fn read(input: TokenStream) -> TokenStream {
    include_generated(input.into(), "read!").into()
}

/// Declares a write that an app runs on its store: `write!(Name …,
/// r#"SQL"#)`.
#[proc_macro]
pub fn write(input: TokenStream) -> TokenStream {
    include_generated(input.into(), "write!").into()
}

/// Declares a choice of columns, which a read's parameter of its type picks
/// among: `choice!(Name { Variant = column, … })`.
#[proc_macro]
pub fn choice(input: TokenStream) -> TokenStream {
    include_generated(input.into(), "choice!").into()
}

/// Declares the crate's records macro, `<crate>_records!`, which passes a
/// macro its caller names each `pub` record of the crate: `records!();` at
/// the crate's root.
#[proc_macro]
pub fn records(input: TokenStream) -> TokenStream {
    records_file(input.into()).into()
}

/// The line that includes the crate's records macro, which the compiler
/// writes to a file whose name no call's name gives.
fn records_file(input: proc_macro2::TokenStream) -> proc_macro2::TokenStream {
    if let Some(token) = input.into_iter().next() {
        return syn::Error::new(token.span(), "records!() takes nothing").to_compile_error();
    }
    quote!(include!(concat!(env!("OUT_DIR"), "/sqlive_compose/crate-records.rs"));)
}

/// The line that includes the file for the call whose tokens are `input`.
fn include_generated(
    input: proc_macro2::TokenStream,
    macro_name: &str,
) -> proc_macro2::TokenStream {
    let Some(name) = name_of(input) else {
        let message = format!("{macro_name} starts with the name of its call");
        return syn::Error::new(proc_macro2::Span::call_site(), message).to_compile_error();
    };
    let file = format!("/sqlive_compose/{name}.rs");
    quote!(include!(concat!(env!("OUT_DIR"), #file));)
}

/// The name of the call whose tokens are `input`: its first token.
fn name_of(input: proc_macro2::TokenStream) -> Option<proc_macro2::Ident> {
    match input.into_iter().next() {
        Some(TokenTree::Ident(name)) => Some(name),
        _ => None,
    }
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
