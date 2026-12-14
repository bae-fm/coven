//! Deleting a store from this device (§19.3, api.md E1).

use crate::{task, FileError, KeyError, StoreDir, StoreLockError};
use coven_crypto::custody::StoreKeychain;
use coven_foundation::files::StoreDirAccess;

/// Delete the store at `directory` from this device, or finish a deletion a
/// cut call left recorded, once no instance of it in this process is
/// closing.
pub async fn finish_deletion<E>(directory: &StoreDir, keys: StoreKeychain) -> Result<(), E>
where
    E: From<StoreLockError>
        + From<FileError>
        + From<KeyError>
        + From<task::TaskFailed>
        + task::CarriesBug
        + Send
        + 'static,
{
    directory.closed().await?;
    let directory = directory.clone();
    let bugs = directory.bugs().clone();
    task::blocking_completing("delete the store", bugs, move || delete(&directory, &keys)).await?
}

/// Delete the store at `directory` from this device: rename its directory to
/// its deletion name, which hides the store and records the deletion, then
/// delete this device's entries for it, then the directory and its lock
/// files (§19.3, E1). Each step finds the last one's work done, so a
/// deletion stopped anywhere is finished by deleting again.
pub fn delete<E>(directory: &StoreDir, keys: &StoreKeychain) -> Result<(), E>
where
    E: From<StoreLockError> + From<FileError> + From<KeyError>,
{
    let mut lock = directory.lock_for_deletion()?;
    if let Some(lock) = &mut lock {
        lock.unpublish()?;
    }
    keys.delete_device_entries()?;
    if let Some(lock) = lock {
        lock.remove_directory()?;
    }
    Ok(())
}
