//! The compiler an app's build script runs: it finds a crate's `fragment!`,
//! `read!`, `write!` and `choice!` calls, checks each statement against the
//! app's schema through sqlive, and writes the Rust their macros include
//! (`SPEC.md`, section 10).
//!
//! The compiler reads no file and no environment variable. It takes a
//! crate's sources, its dependencies' manifests and the schema's setup as
//! values, and returns the files, the manifest and the warnings as values.

mod cfg;
mod choice;
mod columns;
mod core;
mod crate_compile;
mod crate_report;
mod entries;
mod error;
mod generate;
mod header;
mod json;
mod lex;
mod model;
mod record;
mod rename;
mod setup;
mod source;
mod spread;
mod unit;
mod view_part;
mod write;

use std::collections::BTreeMap;
use std::io;

use crate::growth::{DeclaredRead, DeclaredWrite};
pub use crate_compile::{compile_crate, pieces_after};
pub use crate_report::{unread_sql_columns, CompiledCall, ReportedSpread, UnreadSqlColumn};
pub use error::{Cause, CompileError, Location, Warning, WholePlace};
pub use header::{CallKind, HeaderError};
pub use setup::{Function, Setup};
pub use sqlive_reads::{SchemaFingerprint, SetupPieces};

/// What `compile_crate` compiles.
pub struct Input<'a> {
    /// The crate's name.
    pub crate_name: String,
    /// The crate through which the crate's code names the macros, such as
    /// `coven` or `sqlive_compose`. The compiler finds the calls written
    /// `<macros_crate>::read!`, `fragment!`, `write!` and `choice!`, and the code it
    /// writes names what it uses in `::<macros_crate>::generated`, so a crate
    /// that depends on that crate needs no other to build it.
    pub macros_crate: String,
    /// The text of the file at a path below the crate's folder.
    pub source_reader: &'a dyn Fn(&str) -> io::Result<String>,
    /// The manifest of each crate it depends on directly that writes
    /// fragments, as text.
    pub manifests: Vec<String>,
    /// The schema's setup.
    pub setup: Setup,
    /// Whether the app's schema runs the crate's view part.
    pub views: Views,
    /// Each `cfg` name that `setup`'s builds decide, with whether they set
    /// it. A call that these names alone leave out of the build is not
    /// compiled (`SPEC.md`, section 10).
    pub cfgs: BTreeMap<String, bool>,
    /// The crate features that only the app's tests turn on. A read that they
    /// or `test` alone compile is not in `Output::reads`, and such a write is
    /// not in `Output::writes`.
    pub test_features: Vec<String>,
}

/// Whether an app's schema runs a crate's view part (`SPEC.md`, section 10).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Views {
    /// The app's schema runs the crate's view part, so each of its fragments
    /// that reads no value from outside is a view.
    InSchema,
    /// No schema lists the crate, as for an interface's crate: each of its
    /// fragments that reads no value from outside is a WITH entry of the
    /// statements that spread it, and its view part is empty.
    Absent,
}

/// What a crate compiles to.
#[derive(Debug)]
pub struct Output {
    /// Each generated file's name and text: each call's Rust, `<Name>.rs`,
    /// with `<Name>.call.json` beside it, which names the file and line of
    /// the call, and the crate's records macro.
    pub files: Vec<(String, String)>,
    /// The crate's own manifest, as text.
    pub manifest: String,
    /// Each file the source reader gave, by its path.
    pub read: Vec<String>,
    /// The warnings of the crate's reads.
    pub warnings: Vec<Warning>,
    /// Each `fragment!`, `read!` and `write!` call the compiler found and compiled, in
    /// the order the walk finds them: the crate's modules from `src/lib.rs`,
    /// leaving out the modules that `#[cfg(test)]` marks and the calls that
    /// `Input::cfgs` leaves out of the build.
    pub calls: Vec<CompiledCall>,
    /// Each `read!` call of `calls` that a build of the app without its tests
    /// may compile, with the statements it runs: what the check of the reads'
    /// growth runs (`SPEC.md`, section 13).
    pub reads: Vec<DeclaredRead>,
    /// Each `write!` call of `calls` that a build of the app without its tests
    /// may compile, with the SQL it runs: what the check of the writes'
    /// growth measures (`SPEC.md`, section 13).
    pub writes: Vec<DeclaredWrite>,
    /// The fingerprint of the schema the setup made, in one piece for each
    /// part of the setup: a store made of some of those parts checks against
    /// the merge of their pieces as it opens.
    pub pieces: SetupPieces,
    /// The fingerprint of the whole schema the setup made: the merge of its
    /// pieces, which a store made of the whole setup checks against as it
    /// opens.
    pub fingerprint: SchemaFingerprint,
    /// The views of the crate's fragments that read no input, which the app
    /// runs in its schema after the setup and the view parts of the crates
    /// it depends on.
    pub view_part: ViewPart,
}

/// A crate's view part: a view for each of its fragments that reads no
/// parameter, no parent row and no relation (`SPEC.md`, section 10).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ViewPart {
    /// A `CREATE VIEW` statement for each view, each after the views it
    /// names, or no text when the crate has no such fragment.
    pub sql: String,
    /// The views' entries of the schema's fingerprint, which a store that
    /// runs the view part merges with the pieces of the parts it runs before.
    pub piece: SchemaFingerprint,
}
