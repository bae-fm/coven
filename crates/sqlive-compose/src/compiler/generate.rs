//! The Rust that the compiler writes for a call: a fragment's type, a read's
//! statement, parameters and row, or a choice's enum (`SPEC.md`, section 9).

use proc_macro2::{Literal, TokenStream};
use quote::{format_ident, quote};
use syn::Ident;

use super::choice::ChoiceParameter;
use super::header::{Choice, FieldType, Header, Parameter, RustType, Shape};
use super::model::{Field, FieldName, MacrosCrate, Reading};
use super::record::{Access, List, RecordShape, Resolved, Rows, Typed, Value};

/// The identifier of a name the header's parser read as one.
fn ident(name: &str) -> Ident {
    FieldName::new(name).expect("the header's parser read an identifier").ident()
}

fn rust_type(ty: &RustType) -> TokenStream {
    ty.0.parse().expect("a type the header's parser read, or one the compiler wrote")
}

fn path(macros: &MacrosCrate, tail: &str) -> TokenStream {
    macros.generated(tail).parse().expect("a path of a crate's name and constants")
}

/// The index of the column `column` places after the row's offset: `offset`
/// itself for the first column, which `offset + 0usize` would write as an
/// operation that clippy refuses (`clippy::identity_op`).
fn column_at(column: usize) -> TokenStream {
    if column == 0 {
        quote!(offset)
    } else {
        quote!(offset + #column)
    }
}

/// The expression that reads `field` from `row`, the column at `offset` plus
/// the field's own position.
fn read_field(field: &Field, macros: &MacrosCrate) -> TokenStream {
    let column = column_at(field.column);
    match &field.reading {
        Reading::Value => {
            let ty = rust_type(&field.ty);
            quote!(row.get::<_, #ty>(#column)?)
        }
        Reading::Json => {
            // SQL's NULL holds no JSON text, so an `Option` reads it apart.
            let reader = if field.ty.is_option() { "optional_json_column" } else { "json_column" };
            let json = path(macros, reader);
            quote!(#json(row, #column)?)
        }
        Reading::Spread { path: fragment, .. } => {
            let fragment = fragment_path(fragment);
            quote!(#fragment::read(row, #column)?)
        }
        Reading::MissingSpread { path: fragment, presence } => {
            let fragment = fragment_path(fragment);
            let at = column_at(field.column + presence);
            let is_null = path(macros, "is_null");
            quote!(if #is_null(row, #at)? { None } else { Some(#fragment::read(row, #column)?) })
        }
    }
}

/// The path of a fragment's type, which the columns' compile checked is one.
fn fragment_path(path: &str) -> syn::Path {
    syn::parse_str(path).expect("a fragment path that the compile of the columns checked")
}

fn row_type(macros: &MacrosCrate) -> TokenStream {
    let row = path(macros, "sqlive_reads::Row");
    quote!(&#row<'_>)
}

/// The structs of the JSON documents the header declares the shapes of, as
/// visible as `visibility` makes them.
fn shapes(shapes: &[Shape], visibility: &TokenStream, macros: &MacrosCrate) -> TokenStream {
    let serde = path(macros, "serde");
    let serde_text = macros.generated("serde");
    let hex = macros.generated("hex_bytes");
    let structs = shapes.iter().map(|shape| {
        let name = ident(&shape.name);
        let doc = format!("A JSON document of the shape `{}`.", shape.name);
        let fields = shape.fields.iter().map(|(field, ty)| {
            let field = ident(field);
            match ty {
                FieldType::Type(ty) => {
                    let ty = rust_type(ty);
                    quote!(pub(crate) #field: #ty,)
                }
                FieldType::Hex => quote!(
                    #[serde(deserialize_with = #hex)]
                    pub(crate) #field: Vec<u8>,
                ),
            }
        });
        quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, PartialEq, #serde::Deserialize)]
            #[serde(crate = #serde_text)]
            #visibility struct #name {
                #(#fields)*
            }
        }
    });
    quote!(#(#structs)*)
}

/// `pub` when `exported`, which says that every module around a call is `pub`,
/// and `pub(crate)` otherwise.
fn visibility(exported: bool) -> TokenStream {
    if exported {
        quote!(pub)
    } else {
        quote!(pub(crate))
    }
}

/// `code` with `cfgs`, its call's `#[cfg(…)]` attributes, on each of its
/// items. The call's own `cfg` already decides whether the items compile:
/// rustc keeps no trace of a macro call's `cfg` on what the call expands to,
/// so the items carry it for a tool that reads them, such as coven's
/// unused-pub check.
pub(crate) fn under_cfgs(code: String, cfgs: &[syn::Attribute]) -> String {
    if cfgs.is_empty() || code.is_empty() {
        return code;
    }
    let mut file = syn::parse_file(&code).expect("generated code is Rust");
    for item in &mut file.items {
        let attributes = match item {
            syn::Item::Const(item) => &mut item.attrs,
            syn::Item::Enum(item) => &mut item.attrs,
            syn::Item::Fn(item) => &mut item.attrs,
            syn::Item::Impl(item) => &mut item.attrs,
            syn::Item::Macro(item) => &mut item.attrs,
            syn::Item::Mod(item) => &mut item.attrs,
            syn::Item::Static(item) => &mut item.attrs,
            syn::Item::Struct(item) => &mut item.attrs,
            syn::Item::Trait(item) => &mut item.attrs,
            syn::Item::Type(item) => &mut item.attrs,
            syn::Item::Use(item) => &mut item.attrs,
            other => unreachable!("the compiler generates no such item: {}", quote!(#other)),
        };
        attributes.splice(0..0, cfgs.iter().cloned());
    }
    quote!(#file).to_string()
}

/// A fragment's type, which reads its columns. Its items are `pub` when
/// `exported` and `pub(crate)` otherwise, as a read's are (`read`). The fields
/// are `pub(crate)` either way, and the type derives no `PartialEq`, so rustc
/// warns on a field that no code of the crate reads, unless the fragment is
/// complete.
pub(crate) fn fragment(
    header: &Header,
    fields: &[Field],
    exported: bool,
    macros: &MacrosCrate,
) -> String {
    let visibility = visibility(exported);
    let name = ident(&header.name);
    let doc = format!("The columns of `{}`.", header.name);
    let names: Vec<Ident> = fields.iter().map(|field| field.name.ident()).collect();
    let types: Vec<TokenStream> = fields.iter().map(|field| rust_type(&field.ty)).collect();
    let reads: Vec<TokenStream> = fields.iter().map(|field| read_field(field, macros)).collect();
    let row = row_type(macros);
    let result = path(macros, "sqlive_reads::SqliteResult");
    let shapes = shapes(&header.shapes, &visibility, macros);
    // A fragment whose every column is for SQL alone reads none of them.
    let (row_name, offset) = if fields.is_empty() {
        (quote!(_row), quote!(_offset))
    } else {
        (quote!(row), quote!(offset))
    };
    // A complete fragment states every fact of what it reads, so a field that
    // no code of its crate reads is no mistake.
    let unread = if header.is_complete() { quote!(#[allow(dead_code)]) } else { quote!() };
    quote! {
        #shapes

        #[doc = #doc]
        #unread
        #[derive(Clone, Debug)]
        #visibility struct #name {
            #(pub(crate) #names: #types,)*
        }

        impl #name {
            /// Reads the fragment's columns from `row`, the first at `offset`.
            #visibility fn read(#row_name: #row, #offset: usize) -> #result<Self> {
                Ok(Self { #(#names: #reads,)* })
            }
        }
    }
    .to_string()
}

/// A choice's enum, with a variant for each column it names. Its items are
/// `pub` when `exported`, as a read's are (`read`).
pub(crate) fn choice(choice: &Choice, exported: bool) -> String {
    let visibility = visibility(exported);
    let name = ident(&choice.name);
    let doc = format!("The columns that the choice `{}` names.", choice.name);
    let variants = choice.variants.iter().map(|variant| {
        let doc = format!("The column `{}`.", variant.column);
        let variant = ident(&variant.name);
        quote! {
            #[doc = #doc]
            #variant,
        }
    });
    quote! {
        #[doc = #doc]
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #visibility enum #name {
            #(#variants)*
        }
    }
    .to_string()
}

/// The statements of a read, each SQL text with its footprint, the
/// statement's scope footprint as sqlive encodes it.
pub(crate) enum ReadStatements {
    /// The one statement of a read that takes no choice.
    One { sql: String, footprint: Vec<u8> },
    /// A statement for each variant of the read's choice parameter.
    Chosen { parameter: ChoiceParameter, statements: Vec<VariantStatement> },
}

/// The statement of a read under one variant of its choice.
pub(crate) struct VariantStatement {
    pub(crate) variant: String,
    pub(crate) sql: String,
    pub(crate) footprint: Vec<u8>,
}

/// A read's statements, request and row. Its items are `pub` when
/// `exported`, which says that every module around the call is `pub`, and
/// `pub(crate)` otherwise, so that a read in a private module has no `pub`
/// item that nothing can reach (`unreachable_pub`). The row's fields are
/// `pub(crate)` and it derives no `PartialEq`, so rustc warns on a field that
/// no code of the crate reads.
pub(crate) fn read(
    header: &Header,
    statements: &ReadStatements,
    fields: &[Field],
    exported: bool,
    macros: &MacrosCrate,
) -> String {
    statement(header, fields, Form::Read { exported, statements }, macros)
}

/// A write's statement and parameters, and its row when it returns columns.
/// Its items are `pub(crate)` whatever the modules around the call: only the
/// crate that writes a table's SQL changes it, so no other crate reaches the
/// write's items.
pub(crate) fn write(header: &Header, sql: &str, fields: &[Field], macros: &MacrosCrate) -> String {
    statement(header, fields, Form::Write { sql }, macros)
}

/// What a generated statement is.
#[derive(Clone, Copy)]
enum Form<'a> {
    /// A read, whose items are `pub` when `exported`, with its statements.
    Read { exported: bool, statements: &'a ReadStatements },
    /// A write, with its statement.
    Write { sql: &'a str },
}

/// The texts of a statement: one SQL text and its footprint, or one of each
/// for each value of the read's choice.
enum Texts<'a> {
    /// The one statement of a read or a write: its SQL and, for a read, its
    /// footprint.
    One { sql: &'a str, footprint: Option<&'a [u8]> },
    /// A read's statement for each value of its choice parameter, which
    /// binds no value.
    Chosen { parameter: &'a ChoiceParameter, statements: &'a [VariantStatement] },
}

impl<'a> Form<'a> {
    fn texts(self) -> Texts<'a> {
        match self {
            Form::Write { sql } => Texts::One { sql, footprint: None },
            Form::Read { statements, .. } => match statements {
                ReadStatements::One { sql, footprint } => {
                    Texts::One { sql, footprint: Some(footprint) }
                }
                ReadStatements::Chosen { parameter, statements } => {
                    Texts::Chosen { parameter, statements }
                }
            },
        }
    }
}

/// The unit struct with the statement, when the call has one statement, the
/// parameters struct, the row struct when the statement returns columns, and
/// the trait impls of the call.
fn statement(header: &Header, fields: &[Field], form: Form<'_>, macros: &MacrosCrate) -> String {
    let (visibility, noun) = match form {
        Form::Read { exported, .. } => (visibility(exported), "read"),
        Form::Write { .. } => (visibility(false), "write"),
    };
    let name = ident(&header.name);
    let params_name = format_ident!("{}Params", header.name);
    let row_name = format_ident!("{}Row", header.name);
    let doc = format!("The `{}` {noun}.", header.name);
    let texts = form.texts();
    let choice = match &texts {
        Texts::Chosen { parameter, .. } => Some(parameter.0.name.as_str()),
        Texts::One { .. } => None,
    };
    let parameter_names: Vec<Ident> =
        header.parameters.iter().map(|parameter| ident(&parameter.name)).collect();
    let parameter_types: Vec<TokenStream> =
        header.parameters.iter().map(|Parameter { ty, .. }| rust_type(ty)).collect();
    let bound: Vec<&Parameter> = header
        .parameters
        .iter()
        .filter(|parameter| Some(parameter.name.as_str()) != choice)
        .collect();
    let bound_names: Vec<Ident> = bound.iter().map(|parameter| ident(&parameter.name)).collect();
    let bound_markers: Vec<String> =
        bound.iter().map(|parameter| format!(":{}", parameter.name)).collect();
    let lifetime = if header.borrows() { quote!(<'p>) } else { quote!() };
    let to_sql = path(macros, "sqlive_reads::ToSql");
    let statement = path(macros, "Statement");
    let params_doc = match form {
        Form::Read { .. } => format!("What the `{}` read's request binds.", header.name),
        Form::Write { .. } => format!("What the `{}` write binds.", header.name),
    };
    let shapes = shapes(&header.shapes, &visibility, macros);
    // The SQL and footprint for the parameters' value, which a statement with
    // one SQL text keeps as a constant of its unit struct.
    let (unit, sql, footprint) = match &texts {
        Texts::One { sql, footprint } => {
            let text = Literal::string(sql);
            let unit = quote! {
                #[doc = #doc]
                #visibility struct #name;

                impl #name {
                    /// The composed statement.
                    #visibility const SQL: &'static str = #text;
                }
            };
            (
                unit,
                quote!(#name::SQL),
                footprint.map(|footprint| {
                    let footprint = Literal::byte_string(footprint);
                    quote!(#footprint)
                }),
            )
        }
        Texts::Chosen { parameter, statements } => {
            let field = ident(&parameter.0.name);
            let values: Vec<TokenStream> = statements
                .iter()
                .map(|statement| {
                    let path = parameter.path(&statement.variant);
                    path.parse().expect("a choice's path and a variant")
                })
                .collect();
            let sqls = statements.iter().map(|statement| Literal::string(&statement.sql));
            let footprints =
                statements.iter().map(|statement| Literal::byte_string(&statement.footprint));
            let sql = quote!(match self.#field { #(#values => #sqls,)* });
            let footprint = quote!(match self.#field { #(#values => #footprints,)* });
            (quote!(), sql, Some(footprint))
        }
    };
    let rows = if matches!(form, Form::Write { .. }) && fields.is_empty() {
        let write_trait = path(macros, "Write");
        quote!(impl #lifetime #write_trait for #params_name #lifetime {})
    } else {
        let names: Vec<Ident> = fields.iter().map(|field| field.name.ident()).collect();
        let types: Vec<TokenStream> = fields.iter().map(|field| rust_type(&field.ty)).collect();
        let reads: Vec<TokenStream> =
            fields.iter().map(|field| read_field(field, macros)).collect();
        let row = row_type(macros);
        let result = path(macros, "sqlive_reads::SqliteResult");
        let row_doc = format!("A row of the `{}` {noun}.", header.name);
        // A read whose every column is for SQL alone reads none of them.
        let (row_name_of_read, offset) = if fields.is_empty() {
            (quote!(_row), None)
        } else {
            (quote!(row), Some(quote!(let offset = 0;)))
        };
        let returning = path(macros, "Returning");
        let marker = match footprint {
            Some(footprint) => {
                let read_trait = path(macros, "Read");
                quote! {
                    impl #lifetime #read_trait for #params_name #lifetime {
                        fn footprint(&self) -> &'static [u8] {
                            #footprint
                        }
                    }
                }
            }
            None => {
                let write_trait = path(macros, "WriteReturning");
                quote!(impl #lifetime #write_trait for #params_name #lifetime {})
            }
        };
        quote! {
            #[doc = #row_doc]
            #[derive(Clone, Debug)]
            #visibility struct #row_name {
                #(
                    #[allow(missing_docs)]
                    pub(crate) #names: #types,
                )*
            }

            impl #lifetime #returning for #params_name #lifetime {
                type Row = #row_name;

                fn read(#row_name_of_read: #row) -> #result<#row_name> {
                    #offset
                    Ok(#row_name { #(#names: #reads,)* })
                }
            }

            #marker
        }
    };
    quote! {
        #shapes

        #unit

        #[doc = #params_doc]
        #visibility struct #params_name #lifetime {
            #(
                #[allow(missing_docs)]
                #visibility #parameter_names: #parameter_types,
            )*
        }

        impl #lifetime #statement for #params_name #lifetime {
            fn sql(&self) -> &'static str {
                #sql
            }

            fn params(&self) -> Vec<(&'static str, &dyn #to_sql)> {
                vec![#((#bound_markers, &self.#bound_names as &dyn #to_sql),)*]
            }
        }

        #rows
    }
    .to_string()
}

/// A record's struct, `name` with the fields of `shape`, each a name and a
/// type. It and its fields are `pub` when `exported`.
pub(crate) fn record_struct(name: &str, shape: &RecordShape, exported: bool) -> String {
    let visibility = visibility(exported);
    let doc = format!("The record `{name}`.");
    let name = ident(name);
    let names = shape.iter().map(|(field, _)| ident(field));
    let types = shape.iter().map(|(_, ty)| rust_type(&RustType(ty.clone())));
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, PartialEq)]
        #visibility struct #name {
            #(
                #[allow(missing_docs)]
                #visibility #names: #types,
            )*
        }
    }
    .to_string()
}

/// How the code of a record names each record and the fragments whose
/// records it nests.
pub(crate) struct RecordPaths<'a> {
    /// The path of the record of a name.
    pub(crate) record: &'a dyn Fn(&str) -> String,
    pub(crate) macros: &'a MacrosCrate,
}

/// The fragment's `record`, which builds its record from its columns.
pub(crate) fn fragment_record(
    header: &Header,
    resolved: &Resolved,
    exported: bool,
    paths: &RecordPaths<'_>,
) -> String {
    let visibility = visibility(exported);
    let name = ident(&header.name);
    let record = record_path(paths, &resolved.name);
    let result = path(paths.macros, "sqlive_reads::SqliteResult");
    let doc = format!("Builds the record `{}` of the fragment's columns.", resolved.name);
    let build = build(resolved, paths, Moves::Last);
    quote! {
        impl #name {
            #[doc = #doc]
            // The compiler doesn't know which columns' types are `Copy`.
            #[allow(clippy::clone_on_copy)]
            #visibility fn record(self) -> #result<#record> {
                let row = self;
                Ok(#build)
            }
        }
    }
    .to_string()
}

/// The read row's `records`, which builds the read's record of its rows.
pub(crate) fn read_records(
    header: &Header,
    resolved: &Resolved,
    exported: bool,
    paths: &RecordPaths<'_>,
) -> String {
    let visibility = visibility(exported);
    let row_name = format_ident!("{}Row", header.name);
    let record = record_path(paths, &resolved.name);
    let result = path(paths.macros, "sqlive_reads::SqliteResult");
    let (returns, body) = match &resolved.rows {
        Rows::AtMostOne { list: Some(List { name: list, item, .. }) } => {
            let item_path = record_path(paths, &item.name);
            let item_build = build(item, paths, Moves::Last);
            // The head clones each value of the first row, and the list then
            // takes every row whole.
            let head = fields(resolved, paths, Moves::None);
            let list = ident(list);
            let body = quote! {
                let item = |row: Self| -> #result<#item_path> { Ok(#item_build) };
                let mut rows = rows.into_iter();
                let Some(row) = rows.next() else { return Ok(None) };
                Ok(Some(#record {
                    #head
                    #list: std::iter::once(row).chain(rows).map(item).collect::<#result<_>>()?,
                }))
            };
            (quote!(Option<#record>), body)
        }
        Rows::AtMostOne { list: None } => {
            let at_most_one = path(paths.macros, "at_most_one");
            let build = build(resolved, paths, Moves::Last);
            let body = quote! {
                let Some(row) = #at_most_one(rows)? else { return Ok(None) };
                Ok(Some(#build))
            };
            (quote!(Option<#record>), body)
        }
        Rows::Many => {
            let build = build(resolved, paths, Moves::Last);
            let body = quote! {
                rows.into_iter().map(|row| -> #result<#record> { Ok(#build) }).collect()
            };
            (quote!(Vec<#record>), body)
        }
        Rows::Each => unreachable!("a read's record is Vec or Option"),
    };
    let doc = format!("Builds the record `{}` of the read's rows.", resolved.name);
    quote! {
        impl #row_name {
            #[doc = #doc]
            // The compiler doesn't know which columns' types are `Copy`.
            #[allow(clippy::clone_on_copy)]
            #visibility fn records(rows: Vec<Self>) -> #result<#returns> {
                #body
            }
        }
    }
    .to_string()
}

/// The crate's macro `<crate>_records`, which passes the macro its caller
/// names each of the crate's `pub` records: its path and its fields' names
/// and types, `crate::` written `$crate::`.
pub(crate) fn records_macro(crate_name: &str, records: &[(String, RecordShape)]) -> String {
    let name = format!("{}_records", crate_name.replace('-', "_"));
    let mut text = format!(
        "/// Passes the macro `$callback` each `pub` record of the crate, with \
         its fields' names and types.\n#[macro_export]\nmacro_rules! {name} {{\n    \
         ($callback:ident) => {{\n        $callback! {{\n"
    );
    for (path, shape) in records {
        let fields: Vec<String> =
            shape.iter().map(|(field, ty)| format!("{}: {}", field, in_crate(ty))).collect();
        text.push_str(&format!("            {} {{ {} }}\n", in_crate(path), fields.join(", ")));
    }
    text.push_str("        }\n    };\n}\n");
    text
}

/// `text` with each path from `crate::` written from `$crate::`, for a
/// macro that another crate expands.
fn in_crate(text: &str) -> String {
    let mut written = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("crate::") {
        let before = &rest[..at];
        let starts_path = before
            .chars()
            .last()
            .is_none_or(|last| !last.is_alphanumeric() && last != '_' && last != '$');
        written.push_str(before);
        written.push_str(if starts_path { "$crate::" } else { "crate::" });
        rest = &rest[at + "crate::".len()..];
    }
    written.push_str(rest);
    written
}

fn record_path(paths: &RecordPaths<'_>, name: &str) -> syn::Path {
    syn::parse_str(&(paths.record)(name)).expect("a record's path in its crate")
}

/// Which values of the row a record's code moves.
#[derive(Clone, Copy)]
enum Moves {
    /// Each value at its last use, cloning it before.
    Last,
    /// None: the code clones each.
    None,
}

/// The record `resolved` built of `row`, with no list.
fn build(resolved: &Resolved, paths: &RecordPaths<'_>, moves: Moves) -> TokenStream {
    let record = record_path(paths, &resolved.name);
    let fields = fields(resolved, paths, moves);
    quote!(#record { #fields })
}

/// The record's fields but its list, each `name: value,`.
fn fields(resolved: &Resolved, paths: &RecordPaths<'_>, moves: Moves) -> TokenStream {
    let accesses: Vec<&Access> =
        resolved.fields.iter().flat_map(|field| field.value.accesses()).collect();
    let moved: Vec<bool> = (0..accesses.len())
        .map(|at| match moves {
            Moves::None => false,
            Moves::Last => !accesses[at + 1..].iter().any(|later| later.overlaps(accesses[at])),
        })
        .collect();
    let mut next = moved.into_iter();
    let fields = resolved.fields.iter().map(|field| {
        let name = ident(&field.name);
        let value = value(field, &resolved.name, &mut next, paths);
        quote!(#name: #value,)
    });
    quote!(#(#fields)*)
}

/// The value of `field` of the record `record`, each access moved or cloned
/// as `moved` gives in turn.
fn value(
    field: &Typed,
    record: &str,
    moved: &mut dyn Iterator<Item = bool>,
    paths: &RecordPaths<'_>,
) -> TokenStream {
    let mut access = |access: &Access| {
        let moved = moved.next().expect("a move for each access that the record's fields read");
        read_access(access, moved)
    };
    let not_null = path(paths.macros, "not_null");
    match &field.value {
        Value::Same(taken) => access(taken),
        Value::NotNull(taken) => {
            let (index, column) = (taken.index, taken.text.as_str());
            let read = access(taken);
            quote!(#not_null(#read, #index, #column)?)
        }
        Value::Checked { access: taken, target } => {
            let checked = path(paths.macros, "checked");
            let target = rust_type(target);
            let (index, column) = (taken.index, taken.text.as_str());
            let read = access(taken);
            match (taken.ty.is_option(), field.ty.is_option()) {
                (true, true) => quote!(
                    #read.map(|value| #checked::<_, #target>(value, #index, #column)).transpose()?
                ),
                (true, false) => quote!(
                    #checked::<_, #target>(#not_null(#read, #index, #column)?, #index, #column)?
                ),
                _ => quote!(#checked::<_, #target>(#read, #index, #column)?),
            }
        }
        Value::Nested { access: taken, fragment, required } => {
            let fragment = fragment_path(fragment);
            let (index, column) = (taken.index, taken.text.as_str());
            let read = access(taken);
            match (taken.root_missing(), required) {
                (true, true) => quote!(#fragment::record(#not_null(#read, #index, #column)?)?),
                (true, false) => quote!(#read.map(#fragment::record).transpose()?),
                (false, _) => quote!(#fragment::record(#read)?),
            }
        }
        Value::Shaped { function, inputs, fallible } => {
            let function: syn::Path =
                syn::parse_str(function).expect("a function path the header's parser read");
            let inputs: Vec<TokenStream> = inputs.iter().map(&mut access).collect();
            let call = quote!(#function(#(#inputs),*));
            if *fallible {
                let failed = path(paths.macros, "shaping_failed");
                let field = format!("{record}.{}", field.name);
                quote!(#call.map_err(|error| #failed(#field, error))?)
            } else {
                call
            }
        }
    }
}

/// The expression that reads `access` of `row`: moving it when `moved`,
/// and cloning it otherwise. A column of a spread whose row can be missing
/// is always cloned, out of the `Option`.
fn read_access(access: &Access, moved: bool) -> TokenStream {
    let root = access.root.name.ident();
    let clone = |value: TokenStream| if moved { value } else { quote!(#value.clone()) };
    match &access.column {
        None => clone(quote!(row.#root)),
        Some(column) if access.root_missing() => {
            let column = column.name.ident();
            let value = quote!(spread.#column.clone());
            if access.column.as_ref().is_some_and(|column| column.ty.is_option()) {
                quote!(row.#root.as_ref().and_then(|spread| #value))
            } else {
                quote!(row.#root.as_ref().map(|spread| #value))
            }
        }
        Some(column) => {
            let column = column.name.ident();
            clone(quote!(row.#root.#column))
        }
    }
}

#[cfg(test)]
#[path = "generate_tests.rs"]
mod tests;
