//! Coven's own files at the root of the store's storage folder, each of which is
//! one JSON text that a write replaces whole (Appendix E.13).

use crate::providers::own_computer_error;
use crate::transfer::with_cleanup;
use crate::{StorageError, StorageFailure};
use coven_foundation::files::{KeptStorage, KeptStorageError};
use serde::{de::DeserializeOwned, Serialize};

/// What a file of the folder's root says.
pub(crate) enum KeptJson<T> {
    /// There is no such file.
    Missing,
    /// Its text is no `T`, or longer than any is.
    Damaged(Box<dyn std::error::Error + Send + Sync>),
    Read(T),
}

/// Read the file called `name`, which has at most `longest` bytes. One that the
/// disk can't read is a failure.
pub(crate) fn read<T: DeserializeOwned>(
    storage: &KeptStorage,
    name: &str,
    longest: u64,
) -> Result<KeptJson<T>, StorageError> {
    let Some(file) = storage.with_files(|files| files.open(name))? else {
        return Ok(KeptJson::Missing);
    };
    if file.size() > longest {
        return Ok(KeptJson::Damaged(format!("{name} is longer than any such file is").into()));
    }
    let bytes = file.read_at(0, file.size() as usize).map_err(KeptStorageError::Read)?;
    Ok(match serde_json::from_slice(&bytes) {
        Ok(read) => KeptJson::Read(read),
        Err(error) => KeptJson::Damaged(error.into()),
    })
}

/// Put `value` in the place of the file called `name`, by way of a file called
/// `staged` that no other call has.
pub(crate) fn write(
    storage: &KeptStorage,
    staged: &str,
    name: &str,
    value: &impl Serialize,
) -> Result<(), StorageError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| own_computer_error(StorageFailure::Encoding, error))?;
    let file = storage.with_files(|files| files.stage(staged))?;
    let written = storage.write_at(&file, 0, &bytes).and_then(|()| storage.flush_file(&file));
    if let Err(error) = written {
        return with_cleanup(Err(error.into()), file.discard().map_err(StorageError::from));
    }
    Ok(storage.with_files(|files| files.publish_over(file, name))?)
}
