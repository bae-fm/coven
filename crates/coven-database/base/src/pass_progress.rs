//! How far the running sync pass has got with what it moved last (§19.1,
//! E5): the bytes it has sent of the slot it claimed, or the slots it has
//! read and applied once it knows where they end. A step of bytes or a slot
//! moves it, so it is progress this process holds in memory: no table holds
//! it and no live query reads it, and a `PassProgressWatch` hears it.

use crate::store_failure::StoreHandle;
use crate::TransferProgress;
use sqlive::CommitSubscription;
use std::sync::Arc;
use tokio::sync::watch;

/// How far a running pass has got with what it moved last, where that has a
/// count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassProgress {
    /// The pass sends the slot it claimed: the bytes of the slot's object it
    /// has handed to the connection, out of its whole size.
    Sending(TransferProgress),
    /// The pass reads the slots up to the last one, then applies them.
    Reading {
        /// The slots read so far.
        read: u64,
        /// The slots applied so far.
        applied: u64,
        /// The slots from the first the pass reads to the last one it
        /// found. It grows when a slot lands past that one while the pass
        /// reads.
        total: u64,
    },
}

/// What the sync loop's pass has told of itself.
#[derive(Default)]
struct Told {
    /// Whether a pass runs.
    running: bool,
    /// How far it has got; `None` while what it moved last has no count, and
    /// while no pass runs.
    progress: Option<PassProgress>,
}

/// Where the running pass reports how far it has got: one owner per open
/// store, whose clones share it.
#[derive(Clone)]
pub struct PassReports {
    told: Arc<watch::Sender<Told>>,
    /// The store's handle, which ends each watch as it closes.
    observer: StoreHandle,
}

impl PassReports {
    /// No pass runs yet; each watch ends as `observer`'s store closes.
    pub fn new(observer: StoreHandle) -> Self {
        Self { told: Arc::new(watch::channel(Told::default()).0), observer }
    }

    /// A pass begins, with nothing counted yet. What it reports is heard
    /// until the returned guard drops.
    pub fn pass_begins(&self) -> RunningPass {
        self.told.send_modify(|told| *told = Told { running: true, progress: None });
        RunningPass { told: self.told.clone() }
    }

    /// The running pass has got as far as `progress` says; `None` while what
    /// it moved last has no count. Work outside a pass that reads or claims a
    /// slot reports here too, and nobody hears it.
    pub fn report(&self, progress: Option<PassProgress>) {
        self.told.send_if_modified(|told| {
            if !told.running || told.progress == progress {
                return false;
            }
            told.progress = progress;
            true
        });
    }

    /// Hear how far the running pass has got: as it stands first, then each
    /// change, until the store closes.
    pub fn subscribe(&self) -> PassProgressWatch {
        PassProgressWatch {
            told: self.told.subscribe(),
            heard: None,
            store: self.observer.subscribe(),
        }
    }
}

/// A pass that runs. Dropping it ends the pass: its progress is over.
#[must_use = "dropping it ends the pass at once"]
pub struct RunningPass {
    told: Arc<watch::Sender<Told>>,
}

impl Drop for RunningPass {
    fn drop(&mut self) {
        self.told.send_modify(|told| *told = Told::default());
    }
}

/// Hears how far the running pass has got. Changes that arrive faster than
/// the reader reads are heard as the newest one.
pub struct PassProgressWatch {
    told: watch::Receiver<Told>,
    /// What the reader last heard; `None` before its first read.
    heard: Option<Option<PassProgress>>,
    /// Ends the watch once the store closes.
    store: CommitSubscription,
}

impl PassProgressWatch {
    /// The running pass's progress as it stands on the first read; after
    /// that, wait until it changes. The progress is `None` while no pass
    /// runs, and while what the running pass moved last has no count. The
    /// watch itself answers `None` once the store has closed.
    pub async fn next(&mut self) -> Option<Option<PassProgress>> {
        loop {
            if self.store.state().closed() {
                return None;
            }
            let now = self.told.borrow_and_update().progress;
            if self.heard != Some(now) {
                self.heard = Some(now);
                return Some(now);
            }
            tokio::select! {
                changed = self.told.changed() => changed.ok()?,
                () = self.store.changed() => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "pass_progress_tests.rs"]
mod tests;
