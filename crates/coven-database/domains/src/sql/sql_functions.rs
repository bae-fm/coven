//! The functions an app gives SQLite, registered on every connection to the
//! store's database (§4, api.md E1): collations, which order text its SQL
//! names with `COLLATE`, and scalar functions, which compute a value its SQL
//! calls by name.

use std::cmp::Ordering;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use sqlive::rusqlite::functions::{Context, FunctionFlags};
use sqlive::rusqlite::types::{FromSql, Value, ValueRef};

use coven_database_base::DbError;
use sqlive::Setup;

/// SQLite's own collations. Coven's tables use only these, so an app name is
/// refused only when it is one of them.
pub const SQLITE_COLLATIONS: [&str; 3] = ["BINARY", "NOCASE", "RTRIM"];

type Compare = dyn Fn(&str, &str) -> Ordering + Send + Sync;
type Compute = dyn Fn(&FunctionArguments<'_>) -> sqlive::rusqlite::Result<Value> + Send + Sync;

/// The arguments SQLite passes one call of an app function. Only the
/// arguments: the connection running the statement stays coven's.
pub struct FunctionArguments<'a> {
    context: &'a Context<'a>,
}

impl FunctionArguments<'_> {
    /// Argument `index`, counted from zero, converted as a row's column is.
    /// An index past the function's arguments panics.
    pub fn get<T: FromSql>(&self, index: usize) -> sqlive::rusqlite::Result<T> {
        self.context.get(index)
    }

    /// Argument `index`, counted from zero, as SQLite holds it. An index past
    /// the function's arguments panics.
    pub fn get_raw(&self, index: usize) -> ValueRef<'_> {
        self.context.get_raw(index)
    }
}

/// Whether a scalar function's result depends on its arguments alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Determinism {
    /// The same arguments always give the same result, on every device and
    /// in every app version that registers this `version`. SQLite allows the
    /// function where a stored value depends on it: an index on an
    /// expression, a partial index's condition, a CHECK and a generated
    /// column. A writable open rebuilds the indexes that call it when
    /// `version` differs from the one they were built with (§4).
    Deterministic {
        /// The version of the function's results; a new one for every
        /// change to them.
        version: u32,
    },
    /// The result can change between calls with the same arguments, as one
    /// that reads the clock does. SQLite refuses it wherever a stored value
    /// would depend on it.
    Nondeterministic,
}

#[derive(Clone)]
struct Scalar {
    pub name: String,
    pub arguments: u8,
    pub determinism: Determinism,
    pub compute: Arc<Compute>,
}

#[derive(Clone)]
struct Collation {
    pub name: String,
    pub version: u32,
    pub compare: Arc<Compare>,
}

/// The app's collations and scalar functions. Coven registers every one on
/// each connection it opens to the store's database, before any app SQL
/// runs there: the writer, which also migrates, applies other devices'
/// writes and merges, the readers, and every connection of a read-only
/// handle.
///
/// A collation, or a deterministic function, is part of the store's schema
/// once the schema uses it. At one version it must give the same answer for
/// the same arguments, or refuse them, on every device and in every app
/// version that registers that version, and a collation must be a total
/// order: consistent, antisymmetric and transitive, though distinct strings
/// may compare equal. An index keeps its entries as the function gave them
/// when they were written, so a changed answer takes a new version, and a
/// writable open rebuilds the indexes that use it. A CHECK or a synced
/// table's unique index decides by it which rows every device keeps (§9.2,
/// §9.3), and a generated column keeps what it computed, so a version can't
/// change while one of those uses it (§4). A synced table's plain index takes
/// a row out too where its term or condition fails on it (§9.3), so a new
/// version may not change whether one does.
#[derive(Clone, Default)]
pub struct SqlFunctions {
    collations: Vec<Collation>,
    scalars: Vec<Scalar>,
}

impl SqlFunctions {
    /// Adds the collation `name` at `version`, ordering text by `compare`.
    /// Every change to the order takes a new version. SQLite compares
    /// collation names without regard to ASCII case. A name that is SQLite's
    /// own, `BINARY`, `NOCASE` or `RTRIM`, fails the open with
    /// `DbError::ReservedCollation`, and one added twice with
    /// `DbError::DuplicateCollation`. A panic in `compare` ends the process:
    /// SQLite has no way for a comparison to fail, and any answer coven made
    /// up could put an index out of order.
    pub fn collation<F>(mut self, name: impl Into<String>, version: u32, compare: F) -> Self
    where
        F: Fn(&str, &str) -> Ordering + Send + Sync + 'static,
    {
        self.collations.push(Collation { name: name.into(), version, compare: Arc::new(compare) });
        self
    }

    /// Adds the scalar function `name`, taking exactly `arguments`
    /// arguments, which SQL calls as `name(...)`. `compute` reads them and
    /// returns the result, or an error that fails the statement calling it.
    /// Where a synced table's CHECK, generated column or index calls it on a
    /// merged row and it returns an error, coven takes the row out (§9.3).
    /// SQLite compares function names without regard to ASCII case. A name
    /// SQLite or coven already has, or one with coven's reserved prefix
    /// `coven_` or `_coven_`, fails the open with `DbError::ReservedFunction`,
    /// and one added twice with `DbError::DuplicateFunction`. A
    /// deterministic function must take an argument: one that takes none is
    /// a constant, which SQL can write as a literal, and fails the open with
    /// `DbError::ConstantFunction`. A deterministic function's version
    /// changes with every change to its results. Every app function is
    /// marked safe for triggers and views, which only the app's own
    /// migrations declare. A panic in `compute` ends the process.
    pub fn scalar<F, T>(
        mut self,
        name: impl Into<String>,
        arguments: u8,
        determinism: Determinism,
        compute: F,
    ) -> Self
    where
        F: Fn(&FunctionArguments<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync + 'static,
        T: Into<Value>,
    {
        self.scalars.push(Scalar {
            name: name.into(),
            arguments,
            determinism,
            compute: Arc::new(move |arguments| compute(arguments).map(Into::into)),
        });
        self
    }

    /// The version of each collation and deterministic function, which the
    /// store's indexes are built with (§4).
    pub fn versions(&self) -> Vec<crate::sql::sql_versions::SqlVersion> {
        use crate::sql::sql_versions::{SqlVersion, Versioned};
        let collations = self.collations.iter().map(|collation| SqlVersion {
            kind: Versioned::Collation,
            name: collation.name.to_ascii_lowercase(),
            version: collation.version,
        });
        let functions = self.scalars.iter().filter_map(|scalar| match scalar.determinism {
            Determinism::Deterministic { version } => Some(SqlVersion {
                kind: Versioned::Function,
                name: scalar.name.to_ascii_lowercase(),
                version,
            }),
            Determinism::Nondeterministic => None,
        });
        collations.chain(functions).collect()
    }

    /// Register every collation and scalar function on a connection that
    /// has run no app statement, after coven's own functions. When coven
    /// refuses a name, opening the database fails, and this returns the
    /// refusal as a `DbError` inside the rusqlite error.
    pub fn register(
        &self,
        setup: &Setup<'_, coven_database_base::app_policy::CovenPolicy>,
    ) -> sqlive::rusqlite::Result<()> {
        let refused = |error: DbError| sqlive::rusqlite::Error::UserFunctionError(Box::new(error));
        for (position, collation) in self.collations.iter().enumerate() {
            let name = &collation.name;
            if SQLITE_COLLATIONS.iter().any(|own| own.eq_ignore_ascii_case(name)) {
                return Err(refused(DbError::ReservedCollation { name: name.clone() }));
            }
            if self.collations[..position]
                .iter()
                .any(|earlier| earlier.name.eq_ignore_ascii_case(name))
            {
                return Err(refused(DbError::DuplicateCollation { name: name.clone() }));
            }
            let compare = collation.compare.clone();
            let collation = name.clone();
            setup.collation(name.as_str(), move |left, right| {
                unless_panicked(
                    &collation,
                    "the app's collation panicked; no order is safe to return",
                    || compare(left, right),
                )
            })?;
        }
        if self.scalars.is_empty() {
            return Ok(());
        }
        // SQLite's built-in functions and coven's, read before any of the
        // app's is registered.
        let existing = setup.function_names()?;
        for (position, scalar) in self.scalars.iter().enumerate() {
            let name = &scalar.name;
            if existing.contains(&name.to_ascii_lowercase())
                || coven_database_base::internal_schema::reserved_name(name)
            {
                return Err(refused(DbError::ReservedFunction { name: name.clone() }));
            }
            if self.scalars[..position]
                .iter()
                .any(|earlier| earlier.name.eq_ignore_ascii_case(name))
            {
                return Err(refused(DbError::DuplicateFunction { name: name.clone() }));
            }
            let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS;
            let flags = match scalar.determinism {
                // SQLite calls a deterministic function of no arguments while
                // it plans a statement (valueFromFunction, for an analyzed
                // index), with a null argument array. rusqlite's
                // call_boxed_closure, in 0.40.2 and still in 0.41.0, builds
                // `slice::from_raw_parts(argv, argc)` from it, which is
                // undefined behavior and aborts the process in a debug
                // build. Refuse such a function until rusqlite takes an
                // empty slice for no arguments.
                Determinism::Deterministic { .. } if scalar.arguments == 0 => {
                    return Err(refused(DbError::ConstantFunction { name: name.clone() }));
                }
                Determinism::Deterministic { .. } => flags | FunctionFlags::SQLITE_DETERMINISTIC,
                Determinism::Nondeterministic => flags,
            };
            let compute = scalar.compute.clone();
            let function = name.clone();
            setup.named_function(
                name.as_str(),
                i32::from(scalar.arguments),
                flags,
                move |context| {
                    unless_panicked(&function, "the app's SQL function panicked", || {
                        compute(&FunctionArguments { context })
                    })
                },
            )?;
        }
        Ok(())
    }
}

/// Run one of the app's functions for SQLite, ending the process if it
/// panics. A panic is a bug in the app's function, not an answer: no order a
/// collation could return is safe, and after a scalar function panics its
/// answers can't be trusted to match the ones its indexes and CHECKs hold.
pub fn unless_panicked<T>(name: &str, message: &'static str, call: impl FnOnce() -> T) -> T {
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(result) => result,
        Err(_panic) => {
            tracing::error!(function = %name, "{message}");
            std::process::abort()
        }
    }
}

#[cfg(test)]
#[path = "sql_functions_tests.rs"]
mod tests;
