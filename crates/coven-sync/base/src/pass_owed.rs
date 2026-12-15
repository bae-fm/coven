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
#[derive(Default)]
pub struct PassOwes {
    state: Mutex<Owes>,
}

#[derive(Default)]
struct Owes {
    /// Commands that ask for a pass, sent and not yet read by the loop.
    requests: usize,
    /// Whether another part of the sync asked the loop for a pass
    /// (`SequenceState::request_pass`) that the loop has not read. A flag,
    /// because the loop's wake keeps at most one request.
    woken: bool,
    /// Whether the loop is started and not paused, so that it takes commits.
    listening: bool,
    /// Whether the retry schedule lets a pass begin now.
    due: bool,
    /// Whether a pass is running or may begin now.
    owes: bool,
    /// The commits to the send queue that the loop has not taken.
    unseen: Option<UnseenChanges>,
}

impl Owes {
    fn plan(&mut self, plan: LoopPlan) {
        self.listening = plan.started && !plan.paused;
        self.due = plan.due;
        self.owes = self.listening && plan.pending && plan.due;
    }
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

    /// Something other than a command asks the loop for a pass.
    pub fn woken(&self) {
        lock_unpoisoned(&self.state).woken = true;
    }

    /// The loop reads a command that asks for a pass and plans as `plan` says.
    pub fn read_request(&self, plan: LoopPlan) {
        let mut state = lock_unpoisoned(&self.state);
        state.requests = state.requests.saturating_sub(1);
        state.plan(plan);
    }

    /// The loop reads the wake that `woken` marked and plans as `plan` says.
    pub fn read_wake(&self, plan: LoopPlan) {
        let mut state = lock_unpoisoned(&self.state);
        state.woken = false;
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
        *lock_unpoisoned(&self.state) = Owes::default();
    }

    /// Whether a pass is owed or running.
    pub fn owed(&self) -> bool {
        let state = lock_unpoisoned(&self.state);
        state.requests > 0
            || state.owes
            || (state.listening
                && state.due
                && (state.woken || state.unseen.as_ref().is_some_and(UnseenChanges::any)))
    }
}
