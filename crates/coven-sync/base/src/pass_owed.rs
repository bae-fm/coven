//! Whether a sync pass is owed or running, which a debug build of an app
//! reads to know that sync will still change what the app shows
//! (`SequenceState::pass_owed`).
//!
//! A pass is owed from the moment something asks for it until the loop
//! plans again: a commit to the send queue that the loop has not taken, a
//! command that asks for a pass that the loop has not read, and a pass the
//! loop may begin now. A pass that waits out a cooldown or a retry's
//! backoff is not owed, so the report ends while sync waits.

use coven_database::UnseenChanges;
use coven_foundation::locks::lock_unpoisoned;
use std::sync::{Arc, Mutex};

/// One sync loop's share of the report.
#[derive(Default)]
pub struct PassOwes {
    state: Mutex<Owes>,
}

#[derive(Default)]
struct Owes {
    /// Commands that ask for a pass, sent and not yet read by the loop.
    requests: usize,
    /// Whether the loop is started and not paused, so that it takes commits.
    listening: bool,
    /// Whether a pass is running or may begin now.
    owes: bool,
    /// The commits to the send queue that the loop has not taken.
    unseen: Option<UnseenChanges>,
}

impl PassOwes {
    /// A loop's share, with nothing owed.
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// The commits the loop watches, for it to count as owed until it takes
    /// them.
    pub fn watch(&self, unseen: UnseenChanges) {
        lock_unpoisoned(&self.state).unseen = Some(unseen);
    }

    /// A command that asks for a pass is sent.
    pub fn requested(&self) {
        lock_unpoisoned(&self.state).requests += 1;
    }

    /// The command that `requested` counted was never sent.
    pub fn unsent(&self) {
        let mut state = lock_unpoisoned(&self.state);
        state.requests = state.requests.saturating_sub(1);
    }

    /// The loop reads a command that asks for a pass, and from here on is as
    /// `listening` and `owes` say.
    pub fn read_request(&self, listening: bool, owes: bool) {
        let mut state = lock_unpoisoned(&self.state);
        state.requests = state.requests.saturating_sub(1);
        state.listening = listening;
        state.owes = owes;
    }

    /// The loop plans: it is as `listening` and `owes` say.
    pub fn plan(&self, listening: bool, owes: bool) {
        let mut state = lock_unpoisoned(&self.state);
        state.listening = listening;
        state.owes = owes;
    }

    /// Take the commits the loop watches, with `take` running while the
    /// report cannot be read, so that no read sees them neither unseen nor
    /// owed. `take` returns whether the loop owes a pass after it.
    pub fn take<R>(&self, take: impl FnOnce() -> (R, bool)) -> R {
        let mut state = lock_unpoisoned(&self.state);
        let (taken, owes) = take();
        state.owes = owes;
        taken
    }

    /// The loop has ended: nothing is owed.
    pub fn ended(&self) {
        *lock_unpoisoned(&self.state) = Owes::default();
    }

    /// Whether a pass is owed or running.
    pub fn owed(&self) -> bool {
        let state = lock_unpoisoned(&self.state);
        state.requests > 0
            || state.owes
            || (state.listening && state.unseen.as_ref().is_some_and(UnseenChanges::any))
    }
}
