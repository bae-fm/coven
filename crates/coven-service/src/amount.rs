//! How much a library may store, and what of it is used.

use crate::protocol::{StorageFull, StorageLimit};
use coven_format::path::ObjectPath;
use serde::{Deserialize, Serialize};

const GIB: u64 = 1024 * 1024 * 1024;

/// The most bytes of the objects by which devices sync, of a library of any
/// amount. The service itself stores those of at most
/// [`crate::SMALL_OBJECT_LIMIT`], and has room for no more.
const MOST_SYNC_OBJECTS: u64 = 8 * GIB;

/// What a permit gives a library.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Permitted {
    /// The permit's number.
    pub(crate) number: u64,
    pub(crate) amount: u64,
    pub(crate) ends_at: u64,
}

/// The bytes that a library uses, with those that the uploads under way will.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Used {
    /// Of files.
    files: u64,
    /// Of files of bound references, which `files` has too.
    bound: u64,
    /// Of the objects by which devices sync.
    sync: u64,
}

/// One object, as it counts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Load {
    bytes: u64,
    kind: Kind,
}

/// What an object is to the library's amount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    File,
    /// The file of a bound reference.
    BoundFile,
    /// An object by which devices sync.
    Sync,
}

impl Load {
    pub(crate) fn new(path: &ObjectPath, bytes: u64, bound: bool) -> Self {
        let kind = match (path.object_id(), bound) {
            (None, _) => Kind::Sync,
            (Some(_), true) => Kind::BoundFile,
            (Some(_), false) => Kind::File,
        };
        Self { bytes, kind }
    }
}

impl Used {
    pub(crate) const NONE: Self = Self { files: 0, bound: 0, sync: 0 };

    pub(crate) fn total(&self) -> u64 {
        self.files + self.sync
    }

    pub(crate) fn add(&mut self, load: Load) {
        self.counts(load).into_iter().for_each(|count| *count += load.bytes);
    }

    pub(crate) fn remove(&mut self, load: Load) {
        self.counts(load).into_iter().for_each(|count| *count -= load.bytes);
    }

    /// Use up the bound references' files that `permitted` allows.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn use_up_bound(&mut self, permitted: &Permitted) {
        self.files += permitted.bound_files() - self.bound;
        self.bound = permitted.bound_files();
    }

    fn counts(&mut self, load: Load) -> Vec<&mut u64> {
        match load.kind {
            Kind::File => vec![&mut self.files],
            Kind::BoundFile => vec![&mut self.files, &mut self.bound],
            Kind::Sync => vec![&mut self.sync],
        }
    }
}

impl Permitted {
    /// The bytes of bound references' files that the library may store once it
    /// is full or closed.
    fn bound_files(&self) -> u64 {
        GIB + self.amount / 20
    }

    /// Whether the library has room for `load` at the Unix second `now`.
    ///
    /// The amount refuses files alone. The objects by which devices sync, and
    /// the files of bound references, which a device's writes wait for, have
    /// bounds of their own, far above what a library of its size needs.
    pub(crate) fn room(&self, used: &Used, load: Load, now: u64) -> Result<(), StorageFull> {
        let within = |limit, amount, used: u64| {
            if used.saturating_add(load.bytes) <= amount {
                Ok(())
            } else {
                Err(StorageFull { limit, amount, used })
            }
        };
        let (amount, all) = (self.amount, used.total());
        let fits = || {
            if now < self.ends_at {
                within(StorageLimit::Amount, amount, all)
            } else {
                Err(StorageFull { limit: StorageLimit::Ended, amount, used: all })
            }
        };
        match load.kind {
            Kind::File => fits(),
            Kind::BoundFile => {
                fits().or_else(|_| within(StorageLimit::BoundFiles, self.bound_files(), used.bound))
            }
            Kind::Sync => {
                let sync = MOST_SYNC_OBJECTS.min(4 * GIB + self.amount / 50);
                within(StorageLimit::SyncObjects, sync, used.sync)
            }
        }
    }
}
