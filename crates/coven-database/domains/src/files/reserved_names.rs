//! The file names one open store reserves while their bytes wait for a
//! write (Appendix C.3).

use crate::files::file_removals::OwnedFile;
use coven_database_base::store_failure::StoreHandle;
use coven_database_base::DbError;
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::Bug;
use std::borrow::Borrow;
use std::collections::BTreeSet;
use std::sync::Mutex;

/// The names of copies reserved in one open store: staged app bytes, cache
/// files and prepared pins. Removals skip them until the write that takes
/// them decides or their holder drops.
pub struct ReservedNames {
    names: Mutex<BTreeSet<OwnedFile>>,
    /// The handle a release that finds the set wrong fails.
    handle: StoreHandle,
}

impl ReservedNames {
    /// The names an open store reserves.
    pub fn new(handle: StoreHandle) -> Self {
        Self { names: Mutex::new(BTreeSet::new()), handle }
    }

    /// Reserve `names`.
    pub fn reserve(&self, names: impl IntoIterator<Item = OwnedFile>) {
        lock_unpoisoned(&self.names).extend(names);
    }

    /// Let `names` go. Every name goes before any is checked, so the set is
    /// whole whatever the check finds, and the lock is taken as it is. A name
    /// that isn't reserved was released by another holder, so the set no
    /// longer says which bytes removals must skip: the store's handle fails
    /// with the bug, which goes to the call releasing them or the bug sink
    /// (E15). Holders release as they drop, perhaps during an unwind, so
    /// this never panics.
    pub fn release<N: Borrow<OwnedFile>>(&self, names: impl IntoIterator<Item = N>) {
        let unreserved = {
            let mut reserved = lock_unpoisoned(&self.names);
            names.into_iter().filter(|name| !reserved.remove(name.borrow())).count()
        };
        if unreserved > 0 {
            self.handle.fail_with_bug(Bug::new(
                "release reserved file names",
                format!("{unreserved} released names were not reserved"),
            ));
        }
    }

    /// Refuse prepared work unless this store still reserves each name it
    /// brings: work prepared by another open store, or by this one before
    /// it closed, isn't held here (`PreparedElsewhere`).
    pub fn held_here<N: Borrow<OwnedFile>>(
        &self,
        names: impl IntoIterator<Item = N>,
    ) -> Result<(), DbError> {
        let reserved = lock_unpoisoned(&self.names);
        if names.into_iter().any(|name| !reserved.contains(name.borrow())) {
            return Err(DbError::PreparedElsewhere);
        }
        Ok(())
    }

    /// Run `read` over the reserved names, held for its run.
    pub fn with_names<T>(&self, read: impl FnOnce(&BTreeSet<OwnedFile>) -> T) -> T {
        read(&lock_unpoisoned(&self.names))
    }
}

#[cfg(test)]
#[path = "reserved_names_tests.rs"]
mod tests;
