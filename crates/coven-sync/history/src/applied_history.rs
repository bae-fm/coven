//! The applied history as the server of the computer that keeps the store
//! reads it: without the lock that a pass holds, and after a connection that
//! applied it is released (§20.2).

use crate::Session;
use coven_foundation::locks::lock_unpoisoned;
use coven_sync_objects::history::History;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// The history that one installation applied last, over each of its
/// connections.
pub struct AppliedHistory {
    now: Mutex<Applied>,
    changes: watch::Sender<u64>,
}

#[derive(Clone)]
struct Applied {
    history: Arc<History>,
    /// The first slot that the floor keeps.
    first: u64,
}

impl AppliedHistory {
    /// The history of an installation that no connection has read yet.
    pub fn unread() -> Self {
        Self {
            now: Mutex::new(Applied { history: Arc::default(), first: 1 }),
            changes: watch::channel(0).0,
        }
    }

    /// `session` applied slots, or read another floor.
    pub(crate) fn publish(&self, session: &Session) {
        let (history, first) = session.published();
        *lock_unpoisoned(&self.now) = Applied { history, first };
        self.changes.send_modify(|changes| *changes = changes.wrapping_add(1));
    }

    /// The history applied last, and the first slot that its floor keeps.
    pub fn read(&self) -> (Arc<History>, u64) {
        let now = lock_unpoisoned(&self.now).clone();
        (now.history, now.first)
    }

    /// How often the applied history has changed.
    pub fn changes(&self) -> u64 {
        *self.changes.borrow()
    }

    /// Wait until the applied history has changed since it had changed
    /// `since` times.
    pub async fn changed(&self, since: u64) {
        let mut changes = self.changes.subscribe();
        changes
            .wait_for(|changes| *changes != since)
            .await
            .expect("the borrowed owner keeps the sender");
    }
}
