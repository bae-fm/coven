//! The app's own SQL that a builder opens the store's database with: the
//! collations and functions it registers, its host tables, and the
//! fingerprint of the schema its build compiled its statements against.

use super::*;

impl CovenBuilder {
    /// A collation the app's SQL names with `COLLATE name` (§4), ordering
    /// text by `compare` at `version`, on every connection a handle opens to
    /// the store's database. The order is part of the store's schema:
    /// `compare` must be deterministic, the same on every device and in every
    /// app version that registers this `version`, and a total order. Every
    /// change to the order takes a new version, and a writable open then
    /// rebuilds the indexes in it. A new version may not change whether a term
    /// or the condition of a synced table's plain index fails on a row. A name that is SQLite's own (`BINARY`,
    /// `NOCASE`, `RTRIM`) or given twice fails the open, and a panic in
    /// `compare` ends the process.
    pub fn collation<F>(mut self, name: impl Into<String>, version: u32, compare: F) -> Self
    where
        F: Fn(&str, &str) -> std::cmp::Ordering + Send + Sync + 'static,
    {
        self.sql_functions =
            std::mem::take(&mut self.sql_functions).collation(name, version, compare);
        self
    }

    /// A scalar function the app's SQL calls as `name(...)` with exactly
    /// `arguments` arguments (§4), on every connection a handle opens to the
    /// store's database. `compute` reads the arguments and returns the
    /// result, or an error that fails the statement calling it.
    /// Where a synced table's CHECK, generated column or index calls it on a
    /// merged row and it returns an error, coven takes the row out (§9.3).
    ///
    /// A deterministic function can appear in indexes, CHECKs and generated
    /// columns, and is then part of the store's schema: at its version it
    /// must give the same result for the same arguments, or refuse them, on
    /// every device and in every app version, and takes at least one argument.
    /// Every change to its results takes a new version, and a writable open
    /// then rebuilds the indexes that call it. A new version may not change
    /// whether a term or the condition of a synced table's plain index fails
    /// on a row. A name SQLite or coven already has, one with coven's prefix `coven_` or `_coven_`, or one
    /// given twice fails the open, and a panic in `compute` ends the process.
    pub fn function<F, T>(
        mut self,
        name: impl Into<String>,
        arguments: u8,
        determinism: Determinism,
        compute: F,
    ) -> Self
    where
        F: Fn(&FunctionArguments<'_>) -> SqliteResult<T> + Send + Sync + 'static,
        T: Into<types::Value>,
    {
        self.sql_functions =
            std::mem::take(&mut self.sql_functions).scalar(name, arguments, determinism, compute);
        self
    }

    /// The app's host tables, each declared by one `CREATE TABLE` with a
    /// primary key, as `coven_schema::MEMORY_TABLES` declares coven's (§4):
    /// tables whose rows the app's process keeps in memory, for facts that
    /// last only as long as it does. App SQL reads and joins them on every
    /// connection of the handle, writable and read-only alike, and a live
    /// query that reads a row runs again as a change puts or deletes it.
    /// Each handle starts with them empty, and only its
    /// `change_host_tables` changes their rows: SQL writes none, SQLite runs
    /// no trigger on them, and app SQL that makes a table or view of one's
    /// name fails with `DbError::StatementForbidden`. A declaration that
    /// makes anything but one such table, or names it with coven's prefix
    /// `coven_` or `_coven_`, fails the open with
    /// `SchemaError::HostTableDeclaration`. The build compiles against the
    /// same declarations (`coven_schema::compiler_setup`), and the open's
    /// check of the compiled schema counts each as a table (§4.2).
    pub fn host_tables(mut self, declarations: &[&'static str]) -> Self {
        self.host_tables = declarations.to_vec();
        self
    }

    /// The schema the app's build compiled its statements against (`read!`,
    /// `write!`), which `CompiledSchema::new` makes from the texts its build
    /// script wrote (§4.2). Every open of the store checks the store's whole
    /// schema against it once its migrations are done, a read-only open's too:
    /// a table, index, view, trigger, function or collation only in the store,
    /// only in the build, or different fails the open with
    /// `DbError::CompiledSchemaDiffers`, naming each, and a migrating open
    /// rolls its migrations back. Give one value to every open the process
    /// makes: it remembers that its triggers on coven's tables passed (§9.4),
    /// so later opens don't check them again. Without it, each open checks the
    /// triggers and compares nothing, and each compiled read fails with
    /// `DbError::CompiledSchemaUnchecked`.
    pub fn compiled_schema(mut self, schema: &coven_database::CompiledSchema) -> Self {
        self.compiled_schema = Some(schema.clone());
        self
    }
}
