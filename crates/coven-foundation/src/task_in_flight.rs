//! What a test's hung process was doing, for tests only.
//!
//! A test that stops making progress prints nothing but Bazel's timeout.
//! Every blocking or task-run operation coven starts goes through
//! `blocking_completing` or `spawn_completing`, so these record each one by
//! name until its caller has its answer, with the test it began in and the
//! last few that finished. `named` records work that runs inside its
//! caller's task, and `clock::within` each wait of a test, by its line.
//!
//! The report prints once nothing recorded has moved for `HANG_REPORT`, and
//! as a wait of `clock::within` reaches its guard. An operation still
//! running then is the stuck one (its state says whether the pool ever
//! started it), one answered whose caller hasn't taken the answer names a
//! caller nothing polls, and waits alone mean the event they wait for is
//! never sent.

use crate::locks::lock_unpoisoned;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::panic::Location;
use std::sync::{Arc, Mutex, Once};

/// How many finished operations the report keeps.
const RECENT: usize = 8;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// Handed to the blocking pool, not yet started by a thread of it.
    Queued,
    /// A blocking closure a pool thread is running, at the step it last
    /// named.
    Running(Option<&'static str>),
    /// A task on the runtime, polled until it finishes.
    Task,
    /// Work inside its caller's task, polled as that task is.
    Named,
    /// Finished, its answer not yet taken by the caller.
    Answered,
    /// A test's wait, at this line of it.
    Waiting(&'static Location<'static>),
}

/// An operation or wait not yet over.
struct Entry {
    operation: &'static str,
    state: State,
    /// The thread it began on, which the test harness names for its test.
    began_on: Option<String>,
}

struct Flights {
    next: u64,
    /// How many times an entry began, changed or ended.
    moves: u64,
    unfinished: BTreeMap<u64, Entry>,
    /// The latest finished operations, oldest first, by their number.
    recent: Vec<(u64, &'static str)>,
}

thread_local! {
    /// The operation whose closure this pool thread is running.
    static RUNNING_HERE: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Name the step the blocking operation running on this thread has reached,
/// so a hang report says where inside it the operation waits.
pub(crate) fn step(name: &'static str) {
    let Some(id) = RUNNING_HERE.with(Cell::get) else { return };
    change(id, |entry| entry.state = State::Running(Some(name)));
}

static FLIGHTS: Mutex<Option<Flights>> = Mutex::new(None);

fn with_flights<R>(use_it: impl FnOnce(&mut Flights) -> R) -> R {
    let mut slot = lock_unpoisoned(&FLIGHTS);
    use_it(slot.get_or_insert_with(|| Flights {
        next: 0,
        moves: 0,
        unfinished: BTreeMap::new(),
        recent: Vec::new(),
    }))
}

fn change(id: u64, change: impl FnOnce(&mut Entry)) {
    with_flights(|flights| {
        flights.moves += 1;
        if let Some(entry) = flights.unfinished.get_mut(&id) {
            change(entry);
        }
    });
}

/// Print the report each time nothing recorded moves for a whole
/// `HANG_REPORT`, once until something moves again. The process's own
/// standard error gets it: the harness captures what `eprintln!` writes on a
/// thread a test started, and shows it only if that test fails.
fn watch() {
    use std::io::Write;
    let mut reported = None;
    loop {
        let before = with_flights(|flights| flights.moves);
        crate::clock::wait_out_hang_report();
        if with_flights(|flights| flights.moves) == before && reported != Some(before) {
            reported = Some(before);
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a process with no standard error has nowhere to report"
            )]
            let _ = writeln!(std::io::stderr(), "{}", report());
        }
    }
}

/// One operation or wait in the record. Its clones share it: it moves to the
/// recent ones once the last of them drops, as the work has ended, or its
/// runtime dropped it, and its caller has the answer or stopped waiting.
#[derive(Clone)]
pub(crate) struct Flight(Arc<Recorded>);

struct Recorded(u64);

impl Flight {
    pub(crate) fn begin(operation: &'static str, state: State) -> Self {
        static WATCHDOG: Once = Once::new();
        WATCHDOG.call_once(|| {
            // A process that cannot start the thread simply reports nothing.
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the report is a courtesy of a test process"
            )]
            let _ = std::thread::Builder::new().name("coven hang report".into()).spawn(watch);
        });
        let began_on = std::thread::current().name().map(str::to_owned);
        with_flights(|flights| {
            flights.next += 1;
            flights.moves += 1;
            let id = flights.next;
            flights.unfinished.insert(id, Entry { operation, state, began_on });
            Self(Arc::new(Recorded(id)))
        })
    }

    /// A pool thread has started the closure.
    pub(crate) fn started(&self) {
        change(self.0 .0, |entry| entry.state = State::Running(None));
        RUNNING_HERE.with(|here| here.set(Some(self.0 .0)));
    }

    /// The work has ended, and its answer goes to the caller next. This ends
    /// the work's own hold on the record before the caller can have the
    /// answer.
    pub(crate) fn answered(self) {
        RUNNING_HERE.with(|here| {
            if here.get() == Some(self.0 .0) {
                here.set(None);
            }
        });
        change(self.0 .0, |entry| entry.state = State::Answered);
    }
}

impl Drop for Recorded {
    fn drop(&mut self) {
        with_flights(|flights| {
            flights.moves += 1;
            if let Some(entry) = flights.unfinished.remove(&self.0) {
                flights.recent.push((self.0, entry.operation));
                if flights.recent.len() > RECENT {
                    flights.recent.remove(0);
                }
            }
        });
    }
}

/// The operations and waits not over yet and the latest to finish, each by
/// the order the process started it in.
pub(crate) fn report() -> String {
    with_flights(|flights| {
        let mut text = format!(
            "coven operations, {} started, {} unfinished:",
            flights.next,
            flights.unfinished.len()
        );
        for (number, Entry { operation, state, began_on }) in &flights.unfinished {
            text.push_str(&format!("\n  #{number} {operation}: "));
            match state {
                State::Queued => text.push_str("queued on the blocking pool, never started"),
                State::Running(step) => {
                    text.push_str("running on the blocking pool");
                    if let Some(step) = step {
                        text.push_str(&format!(", at: {step}"));
                    }
                }
                State::Task => text.push_str("a task on the runtime"),
                State::Named => text.push_str("running in its caller's task"),
                State::Answered => {
                    text.push_str("finished, its answer not yet taken by its caller");
                }
                State::Waiting(at) => text.push_str(&format!("waiting at {at}")),
            }
            if let Some(thread) = began_on {
                text.push_str(&format!(" (begun on {thread})"));
            }
        }
        text.push_str("\nthe latest to finish:");
        for (number, operation) in &flights.recent {
            text.push_str(&format!("\n  #{number} {operation}"));
        }
        text
    })
}
