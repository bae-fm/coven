//! How far the running sync pass has got with what it moved last (§19.1,
//! E5): the bytes it has sent of the slot it claimed, or the slots it has
//! read and applied once it knows where they end. A step of bytes or a slot
//! moves it, so it is progress this process holds in memory: no table holds
//! it and no live query reads it, and a `PassProgressWatch` hears it.

use crate::store_failure::StoreHandle;
use crate::TransferProgress;
use sqlive::CommitSubscription;
use std::sync::atomic::{AtomicU64, Ordering};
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
enum Told {
    /// No pass runs.
    #[default]
    Idle,
    /// A pass runs.
    Running {
        /// How far it has got; `None` while what it moved last has no count.
        progress: Option<PassProgress>,
        /// The attempt to send a claimed slot whose bytes `progress` counts,
        /// until something else is reported.
        sending: Option<u64>,
    },
}

impl Told {
    /// How far the running pass has got, where it has a count.
    fn progress(&self) -> Option<PassProgress> {
        match self {
            Self::Idle => None,
            Self::Running { progress, .. } => *progress,
        }
    }
}

/// Where the running pass reports how far it has got: one owner per open
/// store, whose clones share it.
#[derive(Clone)]
pub struct PassReports {
    told: Arc<watch::Sender<Told>>,
    /// The number of the next attempt to send a claimed slot.
    attempts: Arc<AtomicU64>,
    /// The store's handle, which ends each watch as it closes.
    observer: StoreHandle,
}

impl PassReports {
    /// No pass runs yet; each watch ends as `observer`'s store closes.
    pub fn new(observer: StoreHandle) -> Self {
        Self {
            told: Arc::new(watch::channel(Told::Idle).0),
            attempts: Arc::new(AtomicU64::new(0)),
            observer,
        }
    }

    /// A pass begins, with nothing counted yet. What it reports is heard
    /// until the returned guard drops.
    pub fn pass_begins(&self) -> RunningPass {
        self.told.send_replace(Told::Running { progress: None, sending: None });
        RunningPass { told: self.told.clone() }
    }

    /// The running pass has got as far as `progress` says; `None` while what
    /// it moved last has no count. The attempt to send a claimed slot that
    /// was counted, if any, is over. Work outside a pass that reads or claims
    /// a slot reports here too, and nobody hears it.
    pub fn report(&self, progress: Option<PassProgress>) {
        self.told.send_if_modified(|told| match told {
            Told::Idle => false,
            Told::Running { progress: heard, sending } => {
                *sending = None;
                std::mem::replace(heard, progress) != progress
            }
        });
    }

    /// The running pass begins an attempt to send a claimed slot's object of
    /// `size` bytes, `confirmed` of them already at the provider. The
    /// returned meter counts the rest, until something else is reported: a
    /// request still finishing then moves nothing.
    pub fn sending(&self, confirmed: u64, size: u64) -> SlotMeter {
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed);
        self.told.send_if_modified(|told| match told {
            Told::Idle => false,
            Told::Running { progress, sending } => {
                *sending = Some(attempt);
                let now = Some(sent(confirmed, size));
                std::mem::replace(progress, now) != now
            }
        });
        SlotMeter { told: self.told.clone(), attempt, size }
    }

    /// Hear how far the running pass has got: as it stands first, then each
    /// change, until the store closes.
    pub fn subscribe(&self) -> PassProgressWatch {
        PassProgressWatch {
            told: self.told.subscribe(),
            _sender: self.told.clone(),
            heard: None,
            store: self.observer.subscribe(),
        }
    }
}

/// `bytes` of a claimed slot's object of `size` bytes handed to the
/// connection.
fn sent(bytes: u64, size: u64) -> PassProgress {
    PassProgress::Sending(TransferProgress { bytes_transferred: bytes, bytes_total: size })
}

/// Tells one attempt to send a claimed slot how far it has got.
pub struct SlotMeter {
    told: Arc<watch::Sender<Told>>,
    attempt: u64,
    size: u64,
}

impl SlotMeter {
    /// The attempt has moved `bytes` of the slot's object.
    pub fn reached(&self, bytes: u64) {
        self.told.send_if_modified(|told| match told {
            Told::Running { progress, sending } if *sending == Some(self.attempt) => {
                let now = Some(sent(bytes, self.size));
                std::mem::replace(progress, now) != now
            }
            Told::Idle | Told::Running { .. } => false,
        });
    }
}

/// A pass that runs. Dropping it ends the pass: its progress is over.
#[must_use = "dropping it ends the pass at once"]
pub struct RunningPass {
    told: Arc<watch::Sender<Told>>,
}

impl Drop for RunningPass {
    fn drop(&mut self) {
        self.told.send_replace(Told::Idle);
    }
}

/// Hears how far the running pass has got. Changes that arrive faster than
/// the reader reads are heard as the newest one.
pub struct PassProgressWatch {
    told: watch::Receiver<Told>,
    /// Keeps the channel open, so that the store's close alone ends the
    /// watch.
    _sender: Arc<watch::Sender<Told>>,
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
            let now = self.told.borrow_and_update().progress();
            if self.heard != Some(now) {
                self.heard = Some(now);
                return Some(now);
            }
            tokio::select! {
                changed = self.told.changed() => {
                    changed.expect("the sender this watch holds is open");
                }
                () = self.store.changed() => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "pass_progress_tests.rs"]
mod tests;
