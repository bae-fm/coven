//! The header of a `fragment!`, `read!` or `write!` call (`SPEC.md`, section 12): its
//! name, parameters, parent row, relations and declarations, and its SQL; and
//! the columns of a `choice!` call.

use proc_macro2::TokenStream;
use syn::ext::IdentExt;
use syn::parse::{ParseStream, Parser};
use syn::punctuated::Punctuated;
use syn::{braced, parenthesized, token, Ident, LitStr, Token, Type};

mod keyword {
    syn::custom_keyword!(on);
    syn::custom_keyword!(with);
    syn::custom_keyword!(json);
    syn::custom_keyword!(sql);
}

/// Which macro a call is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallKind {
    /// `fragment!`.
    Fragment,
    /// `read!`.
    Read,
    /// `write!`.
    Write,
}

impl CallKind {
    /// The noun an error calls the macro's call by.
    fn noun(self) -> &'static str {
        match self {
            Self::Fragment => "fragment",
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

/// A Rust type, as the call wrote it with its spacing normalized.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RustType(pub(crate) String);

impl RustType {
    fn of(ty: &Type) -> Self {
        let text = quote::ToTokens::to_token_stream(ty).to_string();
        let mut normal = text;
        for (from, to) in [
            (" < ", "<"),
            (" <", "<"),
            ("< ", "<"),
            (" >", ">"),
            (" :: ", "::"),
            (" ,", ","),
            ("& ", "&"),
        ] {
            normal = normal.replace(from, to);
        }
        Self(normal)
    }

    /// The type inside, when this is `wrapper<…>`.
    fn inside(&self, wrapper: &str) -> Option<RustType> {
        let Ok(Type::Path(path)) = syn::parse_str::<Type>(&self.0) else { return None };
        let segment = path.path.segments.last()?;
        if segment.ident != wrapper {
            return None;
        }
        let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments else { return None };
        match arguments.args.first()? {
            syn::GenericArgument::Type(inner) => Some(Self::of(inner)),
            _ => None,
        }
    }

    /// The type inside, when this is `Option<…>`.
    pub(crate) fn option_inner(&self) -> Option<RustType> {
        self.inside("Option")
    }

    /// The type inside, when this is `Vec<…>`.
    pub(crate) fn vec_inner(&self) -> Option<RustType> {
        self.inside("Vec")
    }

    /// Whether the type can hold NULL: it is `Option<…>`.
    pub(crate) fn is_option(&self) -> bool {
        self.option_inner().is_some()
    }
}

/// A parameter the request or a spread binds.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Parameter {
    pub(crate) name: String,
    pub(crate) ty: RustType,
}

/// The rows a fragment's caller gives it, as a table of its own.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Relation {
    pub(crate) name: String,
    /// Each column's name and STRICT type name.
    pub(crate) columns: Vec<(String, String)>,
}

/// What a declaration says of a column's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Declared {
    /// A Rust type that reads the column.
    Type(RustType),
    /// A JSON document of the type.
    Json(RustType),
    /// A column that only SQL reads, such as a key that a join or an ORDER BY
    /// names, which no Rust field holds: `column: sql`.
    Sql,
}

/// A column's declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Declaration {
    pub(crate) column: String,
    pub(crate) declared: Declared,
}

/// The type of a field of a JSON document's shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FieldType {
    /// A Rust type.
    Type(RustType),
    /// Bytes that the document holds as hexadecimal text.
    Hex,
}

/// The shape of a JSON document, which becomes a struct.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Shape {
    pub(crate) name: String,
    pub(crate) fields: Vec<(String, FieldType)>,
}

/// What a call is, with what only that kind of call has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HeaderKind {
    /// A fragment, which may read a parent row of a table and relations.
    Fragment { parent: Option<String>, relations: Vec<Relation> },
    /// A read.
    Read,
    /// A write.
    Write,
}

/// A parsed call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) kind: HeaderKind,
    pub(crate) name: String,
    pub(crate) parameters: Vec<Parameter>,
    pub(crate) declarations: Vec<Declaration>,
    pub(crate) shapes: Vec<Shape>,
    pub(crate) sql: String,
}

impl Header {
    /// The table of the parent row a fragment reads.
    pub(crate) fn parent(&self) -> Option<&str> {
        match &self.kind {
            HeaderKind::Fragment { parent, .. } => parent.as_deref(),
            HeaderKind::Read | HeaderKind::Write => None,
        }
    }

    /// The relations a fragment reads.
    pub(crate) fn relations(&self) -> &[Relation] {
        match &self.kind {
            HeaderKind::Fragment { relations, .. } => relations,
            HeaderKind::Read | HeaderKind::Write => &[],
        }
    }

    /// Which macro the call is.
    pub(crate) fn kind(&self) -> CallKind {
        match self.kind {
            HeaderKind::Fragment { .. } => CallKind::Fragment,
            HeaderKind::Read => CallKind::Read,
            HeaderKind::Write => CallKind::Write,
        }
    }

    /// Whether the call is a read.
    pub(crate) fn is_read(&self) -> bool {
        self.kind == HeaderKind::Read
    }

    /// Whether the call is a write.
    pub(crate) fn is_write(&self) -> bool {
        self.kind == HeaderKind::Write
    }

    /// Whether the call is a fragment.
    pub(crate) fn is_fragment(&self) -> bool {
        matches!(self.kind, HeaderKind::Fragment { .. })
    }

    /// Whether a parameter of the call borrows with the lifetime `'p`, which
    /// gives the write's parameters struct that lifetime.
    pub(crate) fn borrows(&self) -> bool {
        self.parameters.iter().any(|parameter| parameter.ty.0.contains(BORROW))
    }
}

/// The lifetime a write's parameter may borrow for.
const BORROW: &str = "'p";

/// One column a choice can name: the variant that names it and the column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Variant {
    pub(crate) name: String,
    pub(crate) column: String,
}

/// A `choice!` call: the enum a read's parameter takes, whose value names the
/// column that the read's `{parameter}` markers stand for (`SPEC.md`, section
/// 5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Choice {
    pub(crate) name: String,
    pub(crate) variants: Vec<Variant>,
}

/// Why a call's tokens aren't a header.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct HeaderError(String);

/// The call of kind `kind` that `tokens` hold.
pub(crate) fn parse(kind: CallKind, tokens: TokenStream) -> Result<Header, HeaderError> {
    let parser = |input: ParseStream<'_>| header(kind, input);
    parser.parse2(tokens).map_err(|error| HeaderError(error.to_string()))
}

/// The choice that the tokens of a `choice!` call hold:
/// `Name { Variant = column, … }`.
pub(crate) fn parse_choice(tokens: TokenStream) -> Result<Choice, HeaderError> {
    choice.parse2(tokens).map_err(|error| HeaderError(error.to_string()))
}

fn choice(input: ParseStream<'_>) -> syn::Result<Choice> {
    let name: Ident = input.parse()?;
    let content;
    let braces = braced!(content in input);
    let variants: Punctuated<(Ident, Ident), Token![,]> = content.parse_terminated(
        |variant| {
            let name: Ident = variant.parse()?;
            variant.parse::<Token![=]>()?;
            Ok((name, Ident::parse_any(variant)?))
        },
        Token![,],
    )?;
    if input.peek(Token![,]) {
        input.parse::<Token![,]>()?;
    }
    if !input.is_empty() {
        return Err(input.error("nothing follows the choice's columns"));
    }
    if variants.is_empty() {
        return Err(syn::Error::new(braces.span.join(), "a choice lists at least one column"));
    }
    let mut seen: Vec<&Ident> = Vec::new();
    for (variant, _) in &variants {
        if seen.contains(&variant) {
            return Err(syn::Error::new(variant.span(), format!("{name} lists {variant} twice")));
        }
        seen.push(variant);
    }
    let variants = variants
        .iter()
        .map(|(variant, column)| Variant {
            name: variant.to_string(),
            column: column.unraw().to_string(),
        })
        .collect();
    Ok(Choice { name: name.to_string(), variants })
}

fn header(kind: CallKind, input: ParseStream<'_>) -> syn::Result<Header> {
    let name: Ident = input.parse()?;
    let mut parameters = Vec::new();
    if input.peek(token::Paren) {
        let content;
        parenthesized!(content in input);
        let fields: Punctuated<(Ident, Type), Token![,]> = content.parse_terminated(
            |field| {
                Ok((
                    field.parse::<Ident>().and_then(|name| {
                        field.parse::<Token![:]>()?;
                        Ok(name)
                    })?,
                    field.parse::<Type>()?,
                ))
            },
            Token![,],
        )?;
        for (_, ty) in &fields {
            if kind == CallKind::Write {
                check_borrows(ty)?;
            }
        }
        parameters = fields
            .into_iter()
            .map(|(name, ty)| Parameter { name: name.to_string(), ty: RustType::of(&ty) })
            .collect();
    }
    let mut parent = None;
    if input.peek(keyword::on) {
        let on: keyword::on = input.parse()?;
        if kind != CallKind::Fragment {
            let message = format!("a {} has no parent row", kind.noun());
            return Err(syn::Error::new(on.span, message));
        }
        parent = Some(input.parse::<Ident>()?.to_string());
    }
    let mut relations = Vec::new();
    if input.peek(keyword::with) {
        let with: keyword::with = input.parse()?;
        if kind != CallKind::Fragment {
            let message = format!("a {} has no relations", kind.noun());
            return Err(syn::Error::new(with.span, message));
        }
        loop {
            relations.push(relation(input)?);
            if input.peek(Token![,]) && !input.peek2(LitStr) {
                input.parse::<Token![,]>()?;
            } else {
                break;
            }
        }
    }
    let mut declarations = Vec::new();
    let mut shapes = Vec::new();
    if input.peek(token::Brace) {
        let content;
        braced!(content in input);
        while !content.is_empty() {
            if content.peek(Token![struct]) {
                shapes.push(shape(&content)?);
            } else {
                declarations.push(declaration(&content, kind)?);
            }
            if content.peek(Token![,]) {
                content.parse::<Token![,]>()?;
            }
        }
    }
    input.parse::<Token![,]>()?;
    let sql: LitStr = input.parse()?;
    if input.peek(Token![,]) {
        input.parse::<Token![,]>()?;
    }
    if !input.is_empty() {
        return Err(input.error("nothing follows the SQL"));
    }
    let kind = match kind {
        CallKind::Fragment => HeaderKind::Fragment { parent, relations },
        CallKind::Read => HeaderKind::Read,
        CallKind::Write => HeaderKind::Write,
    };
    Ok(Header { kind, name: name.to_string(), parameters, declarations, shapes, sql: sql.value() })
}

/// Whether a write's parameter type borrows only with the lifetime `'p` (or
/// `'static`): a reference with no lifetime, and any other lifetime, can't be
/// a field of the struct the compiler writes.
fn check_borrows(ty: &Type) -> syn::Result<()> {
    struct Borrows(Option<syn::Error>);
    impl<'ast> syn::visit::Visit<'ast> for Borrows {
        fn visit_type_reference(&mut self, reference: &'ast syn::TypeReference) {
            if reference.lifetime.is_none() {
                let message =
                    format!("a write's parameter that borrows names its lifetime {BORROW}");
                self.0.get_or_insert_with(|| syn::Error::new_spanned(reference, message));
            }
            syn::visit::visit_type_reference(self, reference);
        }

        fn visit_lifetime(&mut self, lifetime: &'ast syn::Lifetime) {
            let name = format!("'{}", lifetime.ident);
            if name != BORROW && name != "'static" {
                let message = format!("a write's parameters borrow for {BORROW}, not {name}");
                self.0.get_or_insert_with(|| syn::Error::new_spanned(lifetime, message));
            }
        }
    }
    let mut borrows = Borrows(None);
    syn::visit::Visit::visit_type(&mut borrows, ty);
    borrows.0.map_or(Ok(()), Err)
}

fn relation(input: ParseStream<'_>) -> syn::Result<Relation> {
    let name: Ident = input.parse()?;
    let content;
    parenthesized!(content in input);
    let columns: Punctuated<(Ident, Ident), Token![,]> =
        content.parse_terminated(|column| Ok((column.parse()?, column.parse()?)), Token![,])?;
    Ok(Relation {
        name: name.to_string(),
        columns: columns.into_iter().map(|(name, ty)| (name.to_string(), ty.to_string())).collect(),
    })
}

fn declaration(input: ParseStream<'_>, kind: CallKind) -> syn::Result<Declaration> {
    let column: Ident = input.parse()?;
    input.parse::<Token![:]>()?;
    let declared = if input.peek(keyword::json) && input.peek2(Token![<]) {
        input.parse::<keyword::json>()?;
        input.parse::<Token![<]>()?;
        let ty: Type = input.parse()?;
        input.parse::<Token![>]>()?;
        Declared::Json(RustType::of(&ty))
    } else if input.peek(keyword::sql) && !input.peek2(Token![::]) {
        let sql: keyword::sql = input.parse()?;
        // A write's RETURNING columns go to Rust, since no SQL reads a
        // write's rows, and a write with no row runs through `execute`.
        if kind == CallKind::Write {
            let message = "a write's columns go to Rust alone, so none is for SQL";
            return Err(syn::Error::new(sql.span, message));
        }
        Declared::Sql
    } else {
        Declared::Type(RustType::of(&input.parse::<Type>()?))
    };
    Ok(Declaration { column: column.to_string(), declared })
}

fn shape(input: ParseStream<'_>) -> syn::Result<Shape> {
    input.parse::<Token![struct]>()?;
    let name: Ident = input.parse()?;
    let content;
    braced!(content in input);
    let fields: Punctuated<(Ident, Type), Token![,]> = content.parse_terminated(
        |field| {
            let name: Ident = field.parse()?;
            field.parse::<Token![:]>()?;
            Ok((name, field.parse::<Type>()?))
        },
        Token![,],
    )?;
    let fields = fields
        .into_iter()
        .map(|(field, ty)| {
            let ty = RustType::of(&ty);
            let ty = if ty.0 == "hex" { FieldType::Hex } else { FieldType::Type(ty) };
            (field.to_string(), ty)
        })
        .collect();
    Ok(Shape { name: name.to_string(), fields })
}

#[cfg(test)]
#[path = "header_tests.rs"]
mod tests;
