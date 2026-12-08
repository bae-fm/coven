//! What the compiler knows of each compiled call: the manifest records that
//! crates hand to the crates that spread their fragments, and the typed
//! fields the generated code reads.

use super::crate_report::CompiledCall;
use super::header::{Parameter, Relation, RustType};

/// How a field reads its column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Reading {
    /// The column's value, as the field's type reads it.
    Value,
    /// The column's text, which the field's type decodes from JSON.
    Json,
    /// The columns of a fragment, the first of which is the field's column.
    Spread {
        /// The Rust path of the fragment's type, as the call's own code
        /// writes it.
        path: String,
        /// The positions, from the field's column, of the fragment's columns
        /// that each of its rows holds a value in (`Record::required`),
        /// which a fragment that holds this one reports as its own.
        required: Vec<usize>,
    },
    /// The columns of a fragment that can be missing: they are all NULL then.
    MissingSpread {
        /// The Rust path of the fragment's type, as the call's own code
        /// writes it.
        path: String,
        /// The position, from the field's column, of the fragment's first
        /// column that can't be NULL, which tells a row from the NULLs of a
        /// missing row.
        presence: usize,
    },
}

impl Reading {
    /// The path of the fragment whose type the field names.
    pub(crate) fn fragment(&self) -> Option<&str> {
        match self {
            Reading::Spread { path, .. } | Reading::MissingSpread { path, .. } => Some(path),
            Reading::Value | Reading::Json => None,
        }
    }
}

/// The name of a field: an identifier, raw when the name is a keyword.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FieldName(syn::Ident);

impl FieldName {
    /// The name `name`, when Rust reads it, or reads it after `r#`, as an
    /// identifier.
    pub(crate) fn new(name: &str) -> Option<Self> {
        let bare = syn::parse_str::<syn::Ident>(name);
        let raw = || syn::parse_str::<syn::Ident>(&format!("r#{name}"));
        bare.or_else(|_| raw()).ok().map(Self)
    }

    /// The name as an identifier.
    pub(crate) fn ident(&self) -> syn::Ident {
        self.0.clone()
    }

    /// The name as written in Rust: with `r#` when it is raw.
    pub(crate) fn as_text(&self) -> String {
        self.0.to_string()
    }
}

/// One field of a generated row or fragment type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Field {
    /// The field's name.
    pub(crate) name: FieldName,
    /// The field's Rust type.
    pub(crate) ty: RustType,
    /// How it reads its column.
    pub(crate) reading: Reading,
    /// The column's position among the call's result columns.
    pub(crate) column: usize,
}

/// A fragment as the crates that spread it need it (`SPEC.md`, section 10).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Record {
    /// The fragment type's Rust path.
    pub(crate) path: String,
    /// The parameters its SQL reads.
    pub(crate) parameters: Vec<Parameter>,
    /// The table of the parent row it reads.
    pub(crate) parent: Option<String>,
    /// The relations it reads.
    pub(crate) relations: Vec<Relation>,
    /// How a statement that spreads it holds its SQL.
    pub(crate) class: Class,
    /// How many columns it returns.
    pub(crate) width: usize,
    /// The positions, in order, of the columns that each of its rows holds a
    /// value in: those its type reads into a field that holds no NULL, and
    /// those for SQL alone that can't be NULL, which have no field.
    pub(crate) required: Vec<usize>,
    /// Whether it returns exactly one row for any parent row.
    pub(crate) one_row: bool,
    /// The path of the record it declares, which its `record` builds and a
    /// record that nests its spread holds.
    pub(crate) record: Option<String>,
}

impl Record {
    /// The position of its first column that can't be NULL, which tells a
    /// row from the NULLs of a missing row.
    pub(crate) fn presence(&self) -> Option<usize> {
        self.required.first().copied()
    }
}

/// How a statement that spreads a fragment holds the fragment's SQL
/// (`SPEC.md`, section 4).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Class {
    /// A fragment that reads no parameter, no parent row and no relation is a
    /// view of the app's schema, with this name, and each spread names it.
    View {
        /// The view's name.
        name: String,
    },
    /// A fragment that reads parameters or relations and no parent row is a
    /// WITH entry of the statement, one for each distinct set of inputs.
    Entry(Body),
    /// A fragment that reads a parent row is a subquery where each spread
    /// stands.
    Inline(Body),
}

/// The SQL of a fragment that isn't a view, which each spread fills in.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Body {
    /// Its SQL with every spread expanded. It reads each parameter as
    /// `:name`, each column of its parent row as `@parent.column`, each
    /// relation by the name `rename::renamed` gives it, and each of `needs`
    /// and `inline` by its name.
    pub(crate) sql: String,
    /// The WITH entries its SQL reads, each after the entries it reads.
    pub(crate) needs: Vec<Entry>,
    /// The CTEs its SQL declares inside it, for relations whose rows read a
    /// row around them, which a spread names afresh.
    pub(crate) inline: Vec<Fresh>,
}

/// One WITH entry: a fragment's SQL for one set of inputs, or the rows a
/// spread gives a relation.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Entry {
    /// What its name starts with: the fragment's crate and name, and the
    /// relation's name for a relation's rows.
    pub(crate) prefix: String,
    /// Its name.
    pub(crate) name: String,
    /// The names of its columns, which a relation's header lists, or `None`
    /// for the columns its SQL names.
    pub(crate) columns: Option<Vec<String>>,
    /// Its SELECT.
    pub(crate) sql: String,
}

impl Entry {
    /// The entry as a WITH clause lists it.
    pub(crate) fn text(&self) -> String {
        match &self.columns {
            Some(columns) => format!("{} ({}) AS ({})", self.name, columns.join(", "), self.sql),
            None => format!("{} AS ({})", self.name, self.sql),
        }
    }
}

/// A name that a spread gives afresh: the name and what it starts with.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Fresh {
    /// What the name starts with.
    pub(crate) prefix: String,
    /// The name.
    pub(crate) name: String,
}

/// The text of a crate's manifest: the records of its fragments, and the view
/// parts that the app runs before a statement of the crate can name its
/// views.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Manifest {
    pub(crate) fragments: Vec<Record>,
    /// The view part of each crate it depends on, at any depth, and its own
    /// last, each after the view parts of the crates it depends on.
    pub(crate) view_parts: Vec<CrateViews>,
    /// Each of the crate's own calls as the compiler reports it, which the
    /// check of a workspace's columns for SQL alone reads.
    pub(crate) calls: Vec<CompiledCall>,
}

/// One crate's view part, as a manifest carries it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct CrateViews {
    /// The crate's name.
    pub(crate) crate_name: String,
    /// The `CREATE VIEW` statements of its view part.
    pub(crate) sql: String,
}

/// The Rust type that a table column of the STRICT type `declared` reads
/// as, when it has one.
pub(crate) fn strict_type(declared: &str, macros: &MacrosCrate) -> Option<String> {
    let name = match declared.to_ascii_uppercase().as_str() {
        "INTEGER" | "INT" => "i64",
        "TEXT" => "String",
        "BLOB" => "Vec<u8>",
        "REAL" => "f64",
        "ANY" => return Some(macros.generated("sqlive_reads::SqlValue")),
        _ => return None,
    };
    Some(name.to_owned())
}

/// The crate through which the compiled crate's code names the macros
/// (`Input::macros_crate`). The generated code names everything it uses in
/// that crate's `generated` module.
pub(crate) struct MacrosCrate(syn::Ident);

impl MacrosCrate {
    /// The crate named `name`, when `name` is one Rust identifier.
    pub(crate) fn new(name: &str) -> Option<Self> {
        syn::parse_str(name).ok().map(Self)
    }

    /// Whether `name` is the crate's name.
    pub(crate) fn is(&self, name: &str) -> bool {
        self.0 == name
    }

    /// The path of `tail` in the crate's `generated` module.
    pub(crate) fn generated(&self, tail: &str) -> String {
        format!("::{}::generated::{tail}", self.0)
    }
}
