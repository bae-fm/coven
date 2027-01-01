//! Why an object of the storage folder gave no answer.

use coven_foundation::files::{FileError, KeptStorageError, ObservationError, OriginalProblem};
use coven_foundation::task::{Bug, CarriesBug, TaskFailed};

/// A failure of an object in the storage folder, or of the person's original
/// that one is made from.
#[derive(Debug, thiserror::Error)]
pub enum KeptObjectError {
    /// The folder, or a file of it, failed.
    #[error(transparent)]
    Folder(#[from] KeptStorageError),
    /// A file of the folder isn't an object's. The object is damaged, and not
    /// absent.
    #[error("a stored object's file is malformed: {0}")]
    Malformed(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The person's original can't be read now, or isn't what its staging
    /// recorded (§20.3).
    #[error("the original of a stored object is unavailable, since {problem}: {source}")]
    Original {
        /// What is wrong with it.
        problem: OriginalProblem,
        /// The failure that showed it.
        #[source]
        source: ObservationError,
    },
    /// This computer's clock reads a time that no object can be dated with.
    #[error("the computer's clock can't date an object: {0}")]
    Clock(#[source] coven_format::Error),
    /// A stored file's header is damaged, or of a newer format.
    #[error("the header of a stored file can't be read: {0}")]
    Header(#[source] coven_format::Error),
    /// A chunk of a stored object failed its authentication.
    #[error("a chunk of a stored object is damaged: {0}")]
    Damaged(#[source] coven_format::file::FileError),
}

impl KeptObjectError {
    pub(crate) fn malformed(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Malformed(source.into())
    }

    /// What is wrong with the original, when that is the failure.
    pub fn original_problem(&self) -> Option<OriginalProblem> {
        match self {
            Self::Original { problem, .. } => Some(*problem),
            _ => None,
        }
    }

    /// Whether the failure is of one object, its file or its original, and says
    /// nothing of the folder's other ones.
    pub(crate) fn is_of_one_object(&self) -> bool {
        self.bug().is_none()
            && match self {
                Self::Folder(KeptStorageError::Read(_))
                | Self::Malformed(_)
                | Self::Original { .. }
                | Self::Header(_)
                | Self::Damaged(_) => true,
                Self::Folder(
                    KeptStorageError::Missing(_)
                    | KeptStorageError::NotWriting
                    | KeptStorageError::Unflushed(_)
                    | KeptStorageError::File(_),
                )
                | Self::Clock(_) => false,
            }
    }

    pub(crate) fn of_original(source: ObservationError) -> Self {
        Self::Original { problem: OriginalProblem::from(&source), source }
    }
}

impl From<TaskFailed> for KeptObjectError {
    fn from(failed: TaskFailed) -> Self {
        KeptStorageError::File(FileError::from(failed)).into()
    }
}

/// A read of a file of the folder itself failed.
impl From<ObservationError> for KeptObjectError {
    fn from(error: ObservationError) -> Self {
        KeptStorageError::Read(error).into()
    }
}

impl CarriesBug for KeptObjectError {
    fn bug(&self) -> Option<&Bug> {
        match self {
            Self::Folder(error) => error.bug(),
            Self::Original { source: ObservationError::File(error), .. } => error.bug(),
            Self::Original { .. }
            | Self::Malformed(_)
            | Self::Clock(_)
            | Self::Header(_)
            | Self::Damaged(_) => None,
        }
    }
}
