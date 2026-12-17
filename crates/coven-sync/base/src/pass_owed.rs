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

/// What the loop knows when it plans: whether it is started and paused,
/// whether a pass is requested, and whether the retry schedule lets a pass
/// begin now. From these the report derives what is owed.
#[derive(Clone, Copy)]
pub struct LoopPlan {
    /// Whether the loop is started.
    pub started: bool,
    /// Whether the loop is paused.
    pub paused: bool,
    /// Whether a pass is requested and not yet begun.
    pub pending: bool,
    /// Whether no cooldown or backoff holds a pass.
    pub due: bool,
}

/// One sync loop's share of the report.
pub struct PassOwes {
    state: Mutex<Owes>,
}

struct Owes {
    /// Commands that ask for a pass, sent and not yet read by the loop.
    requests: usize,
    /// Whether the loop is started and not paused, so that it takes commits.
    listening: bool,
    /// Whether the retry schedule lets a pass begin now.
    due: bool,
    /// Whether a pass is running or may begin now.
    owes: bool,
    /// The commits to the send queue that the loop has not taken.
    unseen: UnseenChanges,
}

impl Owes {
    /// Nothing is owed: the loop has ended.
    fn end(&mut self) {
        self.requests = 0;
        self.listening = false;
        self.due = false;
        self.owes = false;
    }

    fn plan(&mut self, plan: LoopPlan) {
        self.listening = plan.started && !plan.paused;
        self.due = plan.due;
        self.owes = self.listening && plan.pending && plan.due;
    }
}

impl PassOwes {
    /// A loop's share, with nothing owed. `unseen` reads the commits the
    /// loop watches, which count as owed until it takes them.
    pub fn new(unseen: UnseenChanges) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Owes {
                requests: 0,
                listening: false,
                due: false,
                owes: false,
                unseen,
            }),
        })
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

    /// The loop reads a command that asks for a pass and plans as `plan` says.
    pub fn read_request(&self, plan: LoopPlan) {
        let mut state = lock_unpoisoned(&self.state);
        state.requests = state.requests.saturating_sub(1);
        state.plan(plan);
    }

    /// The loop plans as `plan` says.
    pub fn plan(&self, plan: LoopPlan) {
        lock_unpoisoned(&self.state).plan(plan);
    }

    /// Take the commits the loop watches, with `take` running while the
    /// report cannot be read, so that no read sees them neither unseen nor
    /// owed. After a taken commit the loop plans as `plan` says, with a pass
    /// pending.
    pub fn take<R, E>(&self, plan: LoopPlan, take: impl FnOnce() -> Result<R, E>) -> Result<R, E> {
        let mut state = lock_unpoisoned(&self.state);
        let taken = take();
        if taken.is_ok() {
            state.plan(LoopPlan { pending: true, ..plan });
        } else {
            state.owes = false;
        }
        taken
    }

    /// The loop has ended: nothing is owed.
    pub fn ended(&self) {
        lock_unpoisoned(&self.state).end();
    }

    /// Whether a pass is owed or running. `asked` is whether another part of
    /// the sync asked the loop for a pass that the loop has not read
    /// (`SequenceState::request_pass`), which `SequenceState` keeps with the
    /// loop's wake so that the two change together.
    pub fn owed(&self, asked: bool) -> bool {
        let state = lock_unpoisoned(&self.state);
        state.requests > 0
            || state.owes
            || (state.listening && state.due && (asked || state.unseen.any()))
    }
}
