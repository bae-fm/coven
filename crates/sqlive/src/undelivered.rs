//! In debug builds, how many of a handle's live queries a write has marked to
//! run again whose run has not yet returned its result (SPEC.md section 3).
//! A release build counts nothing, and its types hold nothing.

#[cfg(debug_assertions)]
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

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

/// Whether one live query is counted in its handle's `Undelivered`. Its
/// subscription changes it under the lock of its tracking, where a write
/// marks it, so a mark and a delivery never cross.
pub(crate) struct Owing {
    #[cfg(debug_assertions)]
    count: Option<Undelivered>,
    #[cfg(debug_assertions)]
    owed: bool,
}

impl Owing {
    /// A subscription's part of its handle's count: a live query's counts in
    /// `undelivered`, and any other waiter's, with none, counts nowhere.
    pub(crate) fn new(undelivered: Option<Undelivered>) -> Self {
        #[cfg(debug_assertions)]
        {
            Self { count: undelivered, owed: false }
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
        }
    }

    /// The query's run returned: count it no more, until a write marks it
    /// again.
    pub(crate) fn settle(&mut self) {
        #[cfg(debug_assertions)]
        if let (Some(count), true) = (&self.count, self.owed) {
            self.owed = false;
            count.fetch_sub(1, Ordering::Relaxed);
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
}
