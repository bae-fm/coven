//! Composes an app's reads from SQL fragments while the app compiles
//! (`SPEC.md`). `fragment!`, `read!`, `write!` and `choice!` are the macros an
//! app writes; the `compiler` feature adds the compiler its build script runs,
//! and the `growth` feature the check of what its reads and writes cost.

#[cfg(feature = "compiler")]
pub mod compiler;
#[cfg(feature = "growth")]
pub mod growth;

pub use sqlive_compose_macros::{choice, fragment, read, records, write};

use sqlive_reads::{CompiledStatement, Row, SqliteResult, ToSql};

/// A statement the compiler generated: its SQL and the values it binds. The
/// compiler implements it for the parameters struct of each `read!` and
/// `write!`, so that a store takes a generated statement by its type, and no
/// other string (`SPEC.md`, section 9).
pub trait Statement {
    /// The composed statement for these parameters: the one statement of a
    /// call with no choice, or the statement of the columns its choices name.
    fn sql(&self) -> &'static str;

    /// The parameters by their names in the statement, each with its first
    /// character (`:name`).
    fn params(&self) -> Vec<(&'static str, &dyn ToSql)>;
}

/// A generated statement that returns rows, and the row it reads them as.
pub trait Returning: Statement {
    /// The row of the statement.
    type Row;

    /// Reads a row of the statement.
    ///
    /// # Errors
    ///
    /// Returns the error of a column that doesn't read as its field's type.
    fn read(row: &Row<'_>) -> SqliteResult<Self::Row>;
}

/// A generated read, with the footprint the compiler built of it.
pub trait Read: Returning {
    /// The footprint of the statement `sql` gives, built against the app's
    /// schema and encoded (`sqlive_reads::CompiledFootprint`).
    fn footprint(&self) -> &'static [u8];

    /// The read's statement for these parameters with its footprint, which
    /// sqlive runs with no footprint of its own to build.
    #[must_use]
    fn compiled(&self) -> CompiledStatement {
        CompiledStatement::new(self.sql(), self.footprint())
    }
}

/// A generated write that returns no rows.
pub trait Write: Statement {}

/// A generated write that returns rows through RETURNING.
pub trait WriteReturning: Returning {}

/// What the code the compiler writes names: the statement traits, and the
/// crates it reads rows with and decodes JSON with, so an app lists none of
/// them. A crate that re-exports the macros re-exports this module beside
/// them.
#[doc(hidden)]
pub mod generated {
    pub use crate::{Read, Returning, Statement, Write, WriteReturning};
    pub use serde;
    pub use sqlive_reads;

    /// Reads bytes that a JSON document holds as hexadecimal text.
    pub fn hex_bytes<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        hex::decode(text).map_err(serde::de::Error::custom)
    }

    /// Whether the column at `index` is NULL.
    pub fn is_null(row: &sqlive_reads::Row<'_>, index: usize) -> sqlive_reads::SqliteResult<bool> {
        Ok(row.get::<_, sqlive_reads::SqlValue>(index)? == sqlive_reads::SqlValue::Null)
    }

    /// The value of the column `column`, at `index`, which a record's field
    /// takes where it holds no NULL: NULL fails the read.
    pub fn not_null<T>(
        value: Option<T>,
        index: usize,
        column: &str,
    ) -> sqlive_reads::SqliteResult<T> {
        value.ok_or_else(|| {
            sqlive_reads::SqliteError::InvalidColumnType(
                index,
                column.to_owned(),
                sqlive_reads::rusqlite::types::Type::Null,
            )
        })
    }

    /// The integer `value` of the column `column`, at `index`, converted to a
    /// record field's type `T`: a value `T` can't hold fails the read with
    /// the column's name and the value.
    pub fn checked<S, T>(value: S, index: usize, column: &str) -> sqlive_reads::SqliteResult<T>
    where
        S: Copy + std::fmt::Display,
        T: TryFrom<S>,
        T::Error: std::error::Error + Send + Sync + 'static,
    {
        T::try_from(value).map_err(|error| {
            let error = OutOfRange {
                column: column.to_owned(),
                value: value.to_string(),
                ty: std::any::type_name::<T>(),
                error: Box::new(error),
            };
            sqlive_reads::SqliteError::FromSqlConversionFailure(
                index,
                sqlive_reads::rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })
    }

    /// The read's failure when the shaping function of a record's field
    /// `field`, written `Record.field`, fails with `error`.
    pub fn shaping_failed(
        field: &'static str,
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> sqlive_reads::SqliteError {
        let error = ShapingFailed { field, error: error.into() };
        sqlive_reads::SqliteError::UserFunctionError(Box::new(error))
    }

    /// The one row of `rows`, or none: a second row fails the read.
    pub fn at_most_one<R>(rows: Vec<R>) -> sqlive_reads::SqliteResult<Option<R>> {
        if rows.len() > 1 {
            return Err(sqlive_reads::SqliteError::QueryReturnedMoreThanOneRow);
        }
        Ok(rows.into_iter().next())
    }

    /// Reads a JSON document that a column holds as text.
    pub fn json_column<T: serde::de::DeserializeOwned>(
        row: &sqlive_reads::Row<'_>,
        index: usize,
    ) -> sqlive_reads::SqliteResult<T> {
        decode_json(index, &row.get::<_, String>(index)?)
    }

    /// Reads a JSON document that a column holds as text, or `None` when the
    /// column is NULL or the document is JSON's `null`.
    pub fn optional_json_column<T: serde::de::DeserializeOwned>(
        row: &sqlive_reads::Row<'_>,
        index: usize,
    ) -> sqlive_reads::SqliteResult<Option<T>> {
        match row.get::<_, Option<String>>(index)? {
            Some(text) => decode_json(index, &text),
            None => Ok(None),
        }
    }

    /// The value of the JSON document `text`, which the column at `index`
    /// holds.
    fn decode_json<T: serde::de::DeserializeOwned>(
        index: usize,
        text: &str,
    ) -> sqlive_reads::SqliteResult<T> {
        serde_json::from_str(text).map_err(|error| {
            sqlive_reads::SqliteError::FromSqlConversionFailure(
                index,
                sqlive_reads::rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    }

    /// A column's integer that a record's field type can't hold.
    #[derive(Debug)]
    pub struct OutOfRange {
        /// The column, as the record's declaration names it.
        pub column: String,
        /// The value.
        pub value: String,
        /// The field's type.
        pub ty: &'static str,
        /// The conversion's error.
        pub error: Box<dyn std::error::Error + Send + Sync>,
    }

    impl std::fmt::Display for OutOfRange {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "{} holds {}, which {} can't hold", self.column, self.value, self.ty)
        }
    }

    impl std::error::Error for OutOfRange {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(self.error.as_ref())
        }
    }

    /// The failure of the function that shapes a record's field.
    #[derive(Debug)]
    pub struct ShapingFailed {
        /// The field, written `Record.field`.
        pub field: &'static str,
        /// The function's error.
        pub error: Box<dyn std::error::Error + Send + Sync>,
    }

    impl std::fmt::Display for ShapingFailed {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "the function of {} fails: {}", self.field, self.error)
        }
    }

    impl std::error::Error for ShapingFailed {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(self.error.as_ref())
        }
    }
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
