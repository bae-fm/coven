//! The schema an app's reads are checked against, as data.

/// A SQL function that the program registers: its name, its number of
/// arguments and whether it is deterministic.
pub use sqlive_reads::StandInFunction as Function;

/// What the compiler runs to build the schema: the SQL texts in the order to
/// run them, and the functions and collations the program registers. SQLite
/// fails to prepare a statement that names an unknown function or collation,
/// so the compiler registers a stand-in for each, and the schema's
/// fingerprint lists each. It also names the views and tables that only the
/// host's writer reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Setup {
    /// The schema's SQL texts, in the order to run.
    pub sql: Vec<String>,
    /// The functions the program registers, which the schema fingerprint
    /// lists whether or not the schema's SQL names them.
    pub functions: Vec<Function>,
    /// The collations the program registers, by name.
    pub collations: Vec<String>,
    /// The views and tables that only the handle that writes the database
    /// reads: a read not marked `writer` that reads one fails, naming the
    /// first of them it reads.
    pub writer_only: Vec<String>,
}

impl Setup {
    pub(crate) fn probe(&self) -> Result<sqlive_reads::SchemaProbe, sqlive_reads::ProbeOpenError> {
        sqlive_reads::SchemaProbe::open(&self.sql, &self.functions, &self.collations)
    }
}
