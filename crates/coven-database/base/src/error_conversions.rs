//! The failures of other crates as database failures, each a bug when it
//! carries one.

use crate::DbError;
use coven_foundation::files::StoreLockError;
use coven_foundation::task::CarriesBug;

impl From<coven_foundation::task::TaskFailed> for DbError {
    fn from(failed: coven_foundation::task::TaskFailed) -> Self {
        failed.into_error()
    }
}

impl From<coven_foundation::files::FileError> for DbError {
    fn from(error: coven_foundation::files::FileError) -> Self {
        match error {
            coven_foundation::files::FileError::Bug(bug) => Self::Bug(bug),
            error => Self::Disk(error),
        }
    }
}

impl From<coven_foundation::files::KeptStorageError> for DbError {
    fn from(error: coven_foundation::files::KeptStorageError) -> Self {
        match error.bug().cloned() {
            Some(bug) => Self::Bug(bug),
            None => Self::StorageFolder(Box::new(error)),
        }
    }
}

impl From<coven_kept_objects::KeptObjectError> for DbError {
    fn from(error: coven_kept_objects::KeptObjectError) -> Self {
        use coven_kept_objects::KeptObjectError;
        match error {
            KeptObjectError::Folder(error) => error.into(),
            KeptObjectError::Clock(_) => Self::ClockOutOfRange,
            error => match error.bug().cloned() {
                Some(bug) => Self::Bug(bug),
                None => Self::StorageFolder(Box::new(error)),
            },
        }
    }
}

impl From<StoreLockError> for DbError {
    fn from(error: StoreLockError) -> Self {
        match error {
            StoreLockError::Bug(bug) => Self::Bug(bug),
            error => Self::Lock(error),
        }
    }
}

impl From<coven_foundation::files::WriterError> for DbError {
    fn from(error: coven_foundation::files::WriterError) -> Self {
        match error {
            coven_foundation::files::WriterError::Lock(error) => error.into(),
            coven_foundation::files::WriterError::File(error) => error.into(),
        }
    }
}

impl From<coven_foundation::files::StagingFolderError> for DbError {
    fn from(error: coven_foundation::files::StagingFolderError) -> Self {
        match error {
            coven_foundation::files::StagingFolderError::Taken(folder) => {
                Self::FileNameReused { name: folder.as_str().to_owned() }
            }
            coven_foundation::files::StagingFolderError::Writer(error) => error.into(),
        }
    }
}

impl From<coven_format::Error> for DbError {
    fn from(error: coven_format::Error) -> Self {
        match error {
            coven_format::Error::Limit { field, actual, maximum } => {
                Self::TooLarge { field, actual: actual as u64, maximum: maximum as u64 }
            }
            error => Self::WriteFormat(error),
        }
    }
}

impl From<sqlive::rusqlite::Error> for DbError {
    fn from(error: sqlive::rusqlite::Error) -> Self {
        match error {
            sqlive::rusqlite::Error::UserFunctionError(source) => {
                match crate::reported_engine_errors::raised(source) {
                    Ok(error) => error,
                    Err(source) => Self::Sqlite(sqlive::rusqlite::Error::UserFunctionError(source)),
                }
            }
            // A column coven reads into one of its types, such as a `RowKey`,
            // fails with what that type found.
            sqlive::rusqlite::Error::FromSqlConversionFailure(index, kind, source) => {
                match crate::reported_engine_errors::raised(source) {
                    Ok(error) => error,
                    Err(source) => Self::Sqlite(sqlive::rusqlite::Error::FromSqlConversionFailure(
                        index, kind, source,
                    )),
                }
            }
            // SQLite found a page it can't read as what it should hold, or a
            // file that isn't a database: the damage, wherever a statement
            // met it, is the store's, not the statement's (§19.3).
            sqlive::rusqlite::Error::SqliteFailure(failure, _)
                if matches!(
                    failure.code,
                    sqlive::rusqlite::ErrorCode::DatabaseCorrupt
                        | sqlive::rusqlite::ErrorCode::NotADatabase
                ) =>
            {
                Self::DamagedDatabase
            }
            error => Self::Sqlite(error),
        }
    }
}
