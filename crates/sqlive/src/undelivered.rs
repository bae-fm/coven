//! In debug builds, the counts of the live queries a write has marked to run
//! again whose run has not yet returned its result (SPEC.md section 3): a
//! handle's count of all of them, and the program's count of those whose
//! reader waits. A release build counts nothing, and its types hold nothing.

use crate::handle::Entry;
#[cfg(debug_assertions)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// The program's count of the marked live queries whose reader waits, which
/// sqlive changes while a [`Waiting`] guard exists. sqlive makes each call
/// under its own lock of the query, so neither may call back into sqlive or
/// block.
pub trait WaitedCount: Send + 'static {
    /// Count one more query.
    fn add_one(&self);
    /// Count one query less.
    fn remove_one(&self);
}

/// Where a program says that one live query's reader waits for it. A live
/// query's `waits` gives it, and it needs no borrow of the query. A release
/// build keeps nothing in it.
pub struct ReaderWaits {
    #[cfg(debug_assertions)]
    entry: Arc<Entry>,
}

impl ReaderWaits {
    /// The waits of the query whose subscription shares `entry`.
    pub(crate) fn new(entry: &Arc<Entry>) -> Self {
        #[cfg(debug_assertions)]
        {
            Self { entry: Arc::clone(entry) }
        }
        #[cfg(not(debug_assertions))]
        {
            let _ = entry;
            Self {}
        }
    }

    /// The query's reader waits until the returned guard drops. Meanwhile,
    /// while a write has marked the query and no run that began after the
    /// mark has returned, `counted_in` counts it. Guards of one query that
    /// exist at once count it once, in the count of the one started first.
    pub fn start(&self, counted_in: impl WaitedCount) -> Waiting {
        #[cfg(debug_assertions)]
        {
            let guard = self.entry.owing(|owing| owing.start(Box::new(counted_in)));
            Waiting { entry: Arc::clone(&self.entry), guard }
        }
        #[cfg(not(debug_assertions))]
        {
            drop(counted_in);
            Waiting {}
        }
    }
}

/// A live query's reader waits for it until this guard drops
/// ([`ReaderWaits::start`]).
#[must_use = "the reader waits only while the guard exists"]
pub struct Waiting {
    #[cfg(debug_assertions)]
    entry: Arc<Entry>,
    /// The guard's number among its query's.
    #[cfg(debug_assertions)]
    guard: u64,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        self.entry.owing(|owing| owing.stop(self.guard));
    }
}

/// A handle's count of live queries whose new result a write made and no run
/// has returned yet.
#[cfg(debug_assertions)]
pub(crate) type Undelivered = Arc<AtomicUsize>;
/// A release build counts nothing.
#[cfg(not(debug_assertions))]
#[derive(Clone, Default)]
pub(crate) struct Undelivered;

/// The live queries `undelivered` counts now.
#[cfg(debug_assertions)]
pub(crate) fn count(undelivered: &Undelivered) -> usize {
    // Each change to the count happens before the call that made it returns,
    // so a caller ordered after that call reads it.
    undelivered.load(Ordering::Relaxed)
}

/// Whether one live query is counted, in its handle's `Undelivered` and, while
/// its reader waits, in the program's count. Its subscription changes it
/// under the lock of its tracking, where a write marks it, so a mark, a
/// delivery and a guard's start or drop never cross.
pub(crate) struct Owing {
    #[cfg(debug_assertions)]
    count: Option<Undelivered>,
    #[cfg(debug_assertions)]
    owed: bool,
    /// The program's counts of the guards that exist, each with its guard's
    /// number, in the order they started. While the query is owed, the first
    /// counts it.
    #[cfg(debug_assertions)]
    waiting: Vec<(u64, Box<dyn WaitedCount>)>,
    /// The number the next guard takes.
    #[cfg(debug_assertions)]
    next_guard: u64,
}

impl Owing {
    /// A subscription's part of its handle's count: a live query's counts in
    /// `undelivered`, and any other waiter's, with none, counts nowhere.
    pub(crate) fn new(undelivered: Option<Undelivered>) -> Self {
        #[cfg(debug_assertions)]
        {
            Self { count: undelivered, owed: false, waiting: Vec::new(), next_guard: 0 }
        }
        #[cfg(not(debug_assertions))]
        {
            let _ = undelivered;
            Self {}
        }
    }

    /// A write marked the query to run again: count it, once.
    pub(crate) fn mark(&mut self) {
        #[cfg(debug_assertions)]
        if let (Some(count), false) = (&self.count, self.owed) {
            self.owed = true;
            count.fetch_add(1, Ordering::Relaxed);
            if let Some((_, waited)) = self.waiting.first() {
                waited.add_one();
            }
        }
    }

    /// The query's run returned: count it no more, until a write marks it
    /// again.
    pub(crate) fn settle(&mut self) {
        #[cfg(debug_assertions)]
        if let (Some(count), true) = (&self.count, self.owed) {
            self.owed = false;
            count.fetch_sub(1, Ordering::Relaxed);
            if let Some((_, waited)) = self.waiting.first() {
                waited.remove_one();
            }
        }
    }

    /// The query ended or was dropped, and delivers nothing more: count it
    /// no more, whatever a write marks later. A write that took the
    /// subscription from the handle's filing before it dropped still tells
    /// it of its commit.
    pub(crate) fn end(&mut self) {
        self.settle();
        #[cfg(debug_assertions)]
        {
            self.count = None;
        }
    }

    /// A guard started, whose program counts in `waited`: count an owed query
    /// there unless an earlier guard's count already does. Returns the
    /// guard's number.
    #[cfg(debug_assertions)]
    fn start(&mut self, waited: Box<dyn WaitedCount>) -> u64 {
        let guard = self.next_guard;
        self.next_guard += 1;
        if self.owed && self.waiting.is_empty() {
            waited.add_one();
        }
        self.waiting.push((guard, waited));
        guard
    }

    /// Guard number `guard` dropped. When its count counted the query, the
    /// next guard's count takes the query over, before this one gives it up.
    #[cfg(debug_assertions)]
    fn stop(&mut self, guard: u64) {
        let at = self
            .waiting
            .iter()
            .position(|(number, _)| *number == guard)
            .expect("a guard's count is kept until the guard drops");
        let (_, waited) = self.waiting.remove(at);
        if at == 0 && self.owed {
            if let Some((_, next)) = self.waiting.first() {
                next.add_one();
            }
            waited.remove_one();
        }
    }
}

#[cfg(all(test, debug_assertions))]
#[path = "undelivered_tests.rs"]
mod tests;
