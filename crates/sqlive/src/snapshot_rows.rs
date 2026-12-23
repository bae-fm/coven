//! The host tables' rows as each transaction's snapshot saw them (SPEC.md
//! section 3).
//!
//! A statement reads the database's tables from its transaction's snapshot,
//! which fixes the commits it sees. A statement that read the host tables'
//! rows as they were when it ran could join those commits to rows that a
//! later commit's consequences had already changed, a moment that never
//! existed. So each transaction takes the rows once, as its snapshot is
//! fixed, and every statement in the transaction reads what it took. A read
//! fixes its snapshot and takes the rows while no commit of the database is
//! underway ([`CommitOrder`]), so they are the rows of a moment between its
//! snapshot's last commit and the next. A write takes them as it begins: it
//! holds the database's write lock, so no other commit can come between its
//! snapshot and its rows.

use crate::host_tables::Rows;
use panic_as_error::locks::{lock_unpoisoned, read_unpoisoned, write_unpoisoned};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The host tables' rows as one connection's transactions read them. Its
/// clones, one in each of the connection's virtual tables, share what the
/// open transaction took.
#[derive(Clone)]
pub(crate) struct SnapshotRows {
    /// The rows as they are now.
    now: Arc<Mutex<Rows>>,
    /// The rows as the open transaction's snapshot saw them, if a
    /// transaction took them.
    taken: Arc<Mutex<Option<Rows>>>,
}

impl SnapshotRows {
    /// The rows `now` holds, which no transaction took yet.
    pub(crate) fn new(now: Arc<Mutex<Rows>>) -> Self {
        Self { now, taken: Arc::default() }
    }

    /// The rows as the open transaction's snapshot saw them. A statement
    /// outside a transaction reads them as they are now.
    pub(crate) fn get(&self) -> Rows {
        let taken = lock_unpoisoned(&self.taken).clone();
        taken.unwrap_or_else(|| lock_unpoisoned(&self.now).clone())
    }

    /// The transaction's snapshot is fixed: it reads the rows as they are
    /// now, until it ends.
    pub(crate) fn take(&self) {
        let now = lock_unpoisoned(&self.now).clone();
        self.leave(now);
    }

    /// The open transaction reads the rows as `rows`, which it leaves as it
    /// commits, until it ends.
    pub(crate) fn leave(&self, rows: Rows) {
        *lock_unpoisoned(&self.taken) = Some(rows);
    }

    /// The transaction ended: the next statement reads the rows afresh.
    pub(crate) fn forget(&self) {
        *lock_unpoisoned(&self.taken) = None;
    }
}

/// Orders one database's commits against its reads' snapshots: a commit
/// runs while no read fixes its snapshot, and a read fixes its snapshot and
/// takes the host tables' rows while no commit runs. The database's
/// connections share it; a connection opened alone has its own.
pub(crate) struct CommitOrder(RwLock<()>);

impl CommitOrder {
    /// No commit running and no snapshot being fixed.
    pub(crate) fn new() -> Self {
        Self(RwLock::new(()))
    }

    /// Fix a read's snapshot and take its host rows while this is held.
    pub(crate) fn reading(&self) -> RwLockReadGuard<'_, ()> {
        read_unpoisoned(&self.0)
    }

    /// Commit while this is held.
    pub(crate) fn committing(&self) -> RwLockWriteGuard<'_, ()> {
        write_unpoisoned(&self.0)
    }
}
