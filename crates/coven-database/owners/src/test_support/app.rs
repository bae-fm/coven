//! Calls tests make on a store: SQL in one write, and a count of a table's rows.

use crate::StoreDatabase;
use coven_database_base::DbError;

pub use coven_database_transactions::test_support::{notes, NOTES};

pub async fn sql(database: &StoreDatabase, sql: &'static str) -> Result<(), DbError> {
    database
        .write(move |context| {
            context.execute_batch(sql)?;
            Ok(())
        })
        .await
}

pub fn count(database: &StoreDatabase, table: &str) -> i64 {
    database.inspect_writer(|db, _| {
        db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)).unwrap()
    })
}

/// An app's own error type, as an app declares one for its reads and
/// writes: coven's failures convert into it, its own refusals sit beside
/// them, and a write's failed rollback or byte removal stays beside the
/// refusal it followed.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error(transparent)]
    Database(DbError),
    #[error("refused: {0}")]
    Refused(&'static str),
    #[error("{operation}; rollback failed: {rollback}")]
    Rollback {
        operation: Box<AppError>,
        #[source]
        rollback: sqlive::rusqlite::Error,
    },
    #[error("file cleanup failed: {failures:?}; write failed: {write}")]
    FileCleanup { write: Box<AppError>, failures: Vec<DbError> },
}

impl From<DbError> for AppError {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}

impl From<sqlive::rusqlite::Error> for AppError {
    fn from(error: sqlive::rusqlite::Error) -> Self {
        Self::Database(error.into())
    }
}

impl coven_foundation::task::CarriesBug for AppError {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Database(error) => error.bug(),
            Self::Refused(_) => None,
            Self::Rollback { operation, .. } => operation.bug(),
            Self::FileCleanup { write, failures } => {
                write.bug().or_else(|| failures.iter().find_map(DbError::bug))
            }
        }
    }
}

impl coven_database_base::WriteFailure for AppError {
    fn with_rollback(self, rollback: sqlive::rusqlite::Error) -> Self {
        match self {
            Self::Database(error) => Self::Database(error.with_rollback(rollback)),
            error => Self::Rollback { operation: Box::new(error), rollback },
        }
    }
    fn with_cleanup(write: Self, failures: Vec<DbError>) -> Self {
        match write {
            Self::Database(error) => Self::Database(DbError::with_cleanup(error, failures)),
            error => Self::FileCleanup { write: Box::new(error), failures },
        }
    }
}
