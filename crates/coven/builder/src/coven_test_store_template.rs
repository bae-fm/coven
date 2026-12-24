//! A store a test process makes once and copies for each test: the first
//! copy creates it as `create_store` does, in an installation of its own,
//! and every copy writes its files and its keys into the test's
//! installation and opens it there as any store opens (E1).

use super::Coven;
use crate::{
    CircleId, CovenBuilder, CovenError, CovenHandle, CovenResult, FileError, MemberId, MemberWrite,
    StoreCreationError, StoreId, SyncError,
};
use coven_crypto::custody::StoreDeviceEntries;
use coven_foundation::clock::FixedClock;
use coven_foundation::files::{DirectoryCreationError, StoreDir, StoreFiles};
use coven_foundation::id_source::{IdSource, UuidIds};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// When a template store is made: a millisecond after the Unix epoch, so
/// every clock a test runs its copy on reads a later time, and each write
/// the test makes is newer than the store's first.
const MADE_AT: Duration = Duration::from_millis(1);

/// What a template store is made from: the arguments of `create_store`
/// that every copy shares, which each copy must give again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestStoreCreation {
    /// The store's name.
    pub name: String,
    /// This device's name.
    pub device_name: String,
    /// The creator's name.
    pub person: String,
    /// The circles the creator makes with the store, in order.
    pub circles: Vec<String>,
}

/// One store a test process makes once and copies for each test that asks
/// for it, a static of the app's tests. Every copy is the same store: the
/// same store, member and device ids and the same keys, made on a clock a
/// millisecond after the Unix epoch.
pub struct TestStoreTemplate {
    made: tokio::sync::OnceCell<Made>,
}

/// A template store as it closed: its files, its keys in the keychain of
/// the installation that made it, and what it was made from.
struct Made {
    store: StoreId,
    creation: TestStoreCreation,
    files: StoreFiles,
    entries: StoreDeviceEntries,
}

/// Why a copy of a template store could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum TestStoreError {
    /// Making the template store failed.
    #[error(transparent)]
    Creation(#[from] StoreCreationError),
    /// Closing the template store once made failed.
    #[error(transparent)]
    Close(#[from] SyncError),
    /// The template store was made from other arguments than this copy
    /// gives.
    #[error("the template store was made from {made:?}, not {asked:?}")]
    OtherCreation {
        /// What the template was made from.
        made: TestStoreCreation,
        /// What this copy gave.
        asked: TestStoreCreation,
    },
    /// The installation already holds a copy of the template store: every
    /// copy is the same store, so a test that needs two stores in one
    /// installation creates each with `create_store`.
    #[error(
        "this installation already holds the template store {0}: a test that needs two stores in one installation creates each with create_store"
    )]
    SecondCopy(StoreId),
    /// Reading the template store's files, or removing its installation,
    /// failed.
    #[error(transparent)]
    File(#[from] FileError),
    /// Publishing the copy's directory in the installation failed.
    #[error(transparent)]
    Directory(DirectoryCreationError),
    /// Opening the copy failed.
    #[error(transparent)]
    Open(#[from] CovenError),
}

impl From<DirectoryCreationError> for TestStoreError {
    fn from(error: DirectoryCreationError) -> Self {
        match error {
            DirectoryCreationError::AlreadyExists(store) => Self::SecondCopy(store),
            error => Self::Directory(error),
        }
    }
}

impl Default for TestStoreTemplate {
    fn default() -> Self {
        Self::new()
    }
}

impl TestStoreTemplate {
    /// A template no copy has made yet.
    pub const fn new() -> Self {
        Self { made: tokio::sync::OnceCell::const_new() }
    }

    /// Open, in `installation`, a copy of the store this template stands
    /// for, through `builder`, which configures a builder over an
    /// installation as the app does. The first call makes the store as
    /// `create_store` does, with `creation`, `circle_name` and `creating`,
    /// in an installation of its own on a clock a millisecond after the
    /// Unix epoch, with random ids, and closes it; a call made meanwhile
    /// waits for it. Each call then writes the store's files and its
    /// device-only keychain entries into `installation` and opens the copy
    /// as `open` does, every check included. A later call's `circle_name`
    /// and `creating` don't run. Refuses a `creation` other than the first
    /// call's, and an installation that holds a copy already.
    pub async fn copy<C, F>(
        &self,
        installation: &Coven,
        builder: impl Fn(&Coven) -> CovenBuilder,
        creation: &TestStoreCreation,
        circle_name: C,
        creating: F,
    ) -> Result<CovenHandle, TestStoreError>
    where
        C: FnOnce(MemberId) -> String + Send + 'static,
        F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static,
    {
        let directory =
            self.copy_closed(installation, &builder, creation, circle_name, creating).await?;
        Ok(builder(installation).open(directory.id(), |_| ()).await?)
    }

    /// What `copy` does before it opens the copy: make the store on the
    /// first call, then write its files and its device-only keychain entries
    /// into `installation` and return the closed store's directory there, for
    /// a test that opens it later. `builder` configures the builder that
    /// makes the store.
    pub(crate) async fn copy_closed<C, F>(
        &self,
        installation: &Coven,
        builder: &impl Fn(&Coven) -> CovenBuilder,
        creation: &TestStoreCreation,
        circle_name: C,
        creating: F,
    ) -> Result<StoreDir, TestStoreError>
    where
        C: FnOnce(MemberId) -> String + Send + 'static,
        F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static,
    {
        let made =
            self.made.get_or_try_init(|| make(builder, creation, circle_name, creating)).await?;
        if made.creation != *creation {
            return Err(TestStoreError::OtherCreation {
                made: made.creation.clone(),
                asked: creation.clone(),
            });
        }
        let directory = installation.directories.publish_store_files(made.store, &made.files)?;
        installation.keychain.add_store_device_entries(&made.entries);
        Ok(directory)
    }
}

/// Make a template store in an installation of its own and read what it
/// left once closed.
async fn make<C, F>(
    builder: &impl Fn(&Coven) -> CovenBuilder,
    creation: &TestStoreCreation,
    circle_name: C,
    creating: F,
) -> Result<Made, TestStoreError>
where
    C: FnOnce(MemberId) -> String + Send + 'static,
    F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static,
{
    let folder = std::env::temp_dir().join(format!("coven-test-store-{}", UuidIds.new_id()));
    let installation = Coven::in_memory(folder.clone());
    let circles: Vec<&str> = creation.circles.iter().map(String::as_str).collect();
    let made = async {
        std::fs::create_dir(&folder).map_err(|source| FileError::Io {
            operation: "make a template store's installation",
            path: folder.clone(),
            source: Box::new(source),
        })?;
        let handle = builder(&installation)
            .clock(Arc::new(FixedClock::new(SystemTime::UNIX_EPOCH + MADE_AT)))
            .id_source(Arc::new(UuidIds))
            .create_store(
                &creation.name,
                &creation.device_name,
                &creation.person,
                circle_name,
                &circles,
                creating,
            )
            .await?;
        let store = handle.store_id();
        handle.close().await?;
        Ok::<_, TestStoreError>(Made {
            store,
            creation: creation.clone(),
            files: installation.store_dir(&store).read_files()?,
            entries: installation.keychain.store_device_entries(store),
        })
    }
    .await;
    // The template's own installation goes once its store is read; a copy
    // never opens it.
    let removed = std::fs::remove_dir_all(&folder).map_err(|source| FileError::Io {
        operation: "remove a template store's installation",
        path: folder,
        source: Box::new(source),
    });
    let made = made?;
    removed?;
    Ok(made)
}

#[cfg(test)]
#[path = "coven_test_store_template_tests.rs"]
mod tests;
