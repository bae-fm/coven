//! A copy of what an in-memory installation holds, which a test process takes
//! of a state it built once and writes into each test's installation.

use super::Coven;
use crate::{DirectoryCreationError, FileError, StoreId, StoreLockError};
use coven_crypto::custody::KeychainEntries;
use coven_foundation::files::{StoreDirAccess, StoreFiles};

/// What an in-memory installation holds: the files of each of its stores and
/// every entry of its keychain (`Coven::copy`).
pub struct InstallationCopy {
    stores: Vec<(StoreId, StoreFiles)>,
    keychain: KeychainEntries,
}

/// Why a copy of an installation could not be written into another.
#[derive(Debug, thiserror::Error)]
pub enum InstallationCopyError {
    /// A store is open, here or in another process, so its files can't be
    /// read whole.
    #[error(transparent)]
    Lock(#[from] StoreLockError),
    /// Reading a store's files failed.
    #[error(transparent)]
    File(#[from] FileError),
    /// Publishing a store's directory failed, or the installation holds the
    /// store already.
    #[error(transparent)]
    Directory(#[from] DirectoryCreationError),
}

impl Coven {
    /// A copy of what this installation holds: the files of each store it
    /// lists and every entry of its keychain, device-only and the person's,
    /// which `add_copy` writes into another installation. It holds each
    /// store's writer lock while it reads the store's files, so an open
    /// store, here or in another process, refuses with
    /// `StoreLockError::AlreadyOpen`, and a store closing in this process is
    /// waited for. Panics if this installation's keychain is the OS's.
    pub async fn copy(&self) -> Result<InstallationCopy, InstallationCopyError> {
        let mut stores = Vec::new();
        for listed in self.directories.store_listing().await? {
            let directory = self.store_dir(&listed.id);
            let _closed = directory.lock_closed().await?;
            stores.push((listed.id, directory.read_files()?));
        }
        Ok(InstallationCopy { stores, keychain: self.keychain.entries() })
    }

    /// Write `copy`, which `copy` took of another installation, into this
    /// one, which then opens each of its stores as that one does: each
    /// store's files publish as creating a store publishes its directory,
    /// and the keychain's entries replace this keychain's entries of the same
    /// accounts. Refuses a store this installation holds already with
    /// `DirectoryCreationError::AlreadyExists`, having published the stores
    /// before it and written no keychain entry. Panics if this
    /// installation's keychain is the OS's, or keeps the person's entries in
    /// another place than that one's (iCloud Keychain or Block Store).
    pub fn add_copy(&self, copy: &InstallationCopy) -> Result<(), InstallationCopyError> {
        for (store, files) in &copy.stores {
            self.directories.publish_store_files(*store, files)?;
        }
        self.keychain.add_entries(&copy.keychain);
        Ok(())
    }
}

#[cfg(test)]
#[path = "coven_installation_copy_tests.rs"]
mod tests;
