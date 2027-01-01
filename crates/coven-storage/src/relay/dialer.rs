//! How a device reaches its computer through the relay, and how long it leaves
//! the relay alone after each answer (`RelayWait` in the IO proofs).

use super::lane::{lane, Arrived, Lane, LaneEnd, RelayedStream};
use super::messages::{Closed, FromRelay, NoMessage, Reason};
use super::socket::{Socket, OUTGOING};
use super::{grown, path_of, Relay, RelayUnreachable, LONGEST_WAIT, LONG_WAIT};
use coven_crypto::ComputerKey;
use coven_foundation::clock::ClockRef;
use coven_foundation::counted::CountWatch;
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::{report, spawn_owned, Bug, BugSinkRef};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::{mpsc, watch};

/// A limit of the household's that the relay told this device (§20.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayLimit {
    /// The computer's connections through the relay used up the day's bytes.
    DayBytes,
    /// As many devices as the relay takes for one computer are connected
    /// through it.
    TooManyDevices,
}

coven_foundation::column_names!(RelayLimit, "relay limit", {
    DayBytes => "day_bytes",
    TooManyDevices => "too_many_devices",
});

/// A limit that holds this device back from the relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayHeld {
    /// Which one.
    pub limit: RelayLimit,
    /// When the relay's next day begins, for [`RelayLimit::DayBytes`].
    pub until: Option<SystemTime>,
}

/// Why no connection to the computer came through the relay.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NotThrough {
    #[error("the relay could not be reached: {0}")]
    Unreachable(#[from] RelayUnreachable),
    #[error("the relay opened no connection to the computer ({0})")]
    Refused(&'static str),
    #[error("whoever is at the relay's other end did not prove the computer's key: {0}")]
    Unproven(#[source] io::Error),
}

/// What holds the dialer.
struct Held {
    /// When it may dial again, by the clock's elapsed time.
    until: Duration,
    /// The events heard as the wait began, for a wait that the next one ends.
    events: Option<u64>,
}

struct Wait {
    /// The unanswered ends since the relay last led to the computer.
    failures: u32,
    held: Option<Held>,
    /// Counts the waits, so that tries made together count as one.
    waits: u64,
}

/// What the dialer and the connections that it opened share.
struct Shared {
    wait: Mutex<Wait>,
    /// What says that the computer may answer now.
    events: Vec<CountWatch>,
    limit: watch::Sender<Option<RelayHeld>>,
    clock: ClockRef,
    bugs: BugSinkRef,
}

impl Shared {
    fn events(&self) -> u64 {
        self.events.iter().map(CountWatch::count).sum()
    }

    /// How long `wait` still holds the dialer, or `None` when it may dial.
    fn left(&self, wait: &Wait) -> Option<Duration> {
        let held = wait.held.as_ref()?;
        let ended = held.events.is_some_and(|since| self.events() != since);
        let left = held.until.checked_sub(self.clock.elapsed())?;
        (!left.is_zero() && !ended).then_some(left)
    }

    /// The connection made during wait number `began` ended as `closed` says.
    /// An ordinary end holds nothing.
    fn ended(&self, began: u64, closed: Closed) {
        let (elapsed, events) = (self.clock.elapsed(), self.events());
        let mut wait = lock_unpoisoned(&self.wait);
        if wait.waits != began {
            return;
        }
        let mut limit = None;
        let day = closed.until.and_then(|until| {
            Some((until, until.duration_since(self.clock.now()).ok().filter(|d| !d.is_zero())?))
        });
        let (held, ends) = match (closed.reason, day) {
            (Some(Reason::Finished), _) => return,
            (Some(Reason::DayLimit), Some((until, left))) => {
                limit = Some(RelayHeld { limit: RelayLimit::DayBytes, until: Some(until) });
                (left, false)
            }
            (Some(Reason::TooManyDevices), _) => {
                limit = Some(RelayHeld { limit: RelayLimit::TooManyDevices, until: None });
                (LONGEST_WAIT, true)
            }
            (Some(Reason::TooManyConnections), _) => (LONGEST_WAIT, true),
            (Some(Reason::BrokenMessage), _) => {
                let bug = "the relay says that this device broke the protocol";
                report(self.bugs.as_ref(), &Bug::new(CARRYING, bug));
                (LONG_WAIT, false)
            }
            // The rest say nothing about when the computer answers again, a
            // day's limit whose time is over or missing among them.
            _ => {
                wait.failures += 1;
                (grown(wait.failures - 1), true)
            }
        };
        wait.waits += 1;
        wait.held = Some(Held { until: elapsed + held, events: ends.then_some(events) });
        self.limit.send_if_modified(|shown| std::mem::replace(shown, limit) != limit);
    }

    /// The computer proved its key over the connection made during wait number
    /// `began`: the next wait is a second again.
    fn proved(&self, began: u64) {
        let mut wait = lock_unpoisoned(&self.wait);
        if wait.waits == began {
            wait.failures = 0;
            wait.held = None;
            self.limit.send_if_modified(|limit| limit.take().is_some());
        }
    }

    /// Resolves once the wait that the limit set is over, and no limit is there
    /// any more.
    async fn limit_over(&self) {
        loop {
            // Heard from before the look at the wait, so that none is missed.
            let mut events: FuturesUnordered<_> = self.events.iter().cloned().map(next).collect();
            let left = {
                let wait = lock_unpoisoned(&self.wait);
                let left = self.left(&wait);
                if left.is_none() {
                    self.limit.send_if_modified(|limit| limit.take().is_some());
                }
                left
            };
            let Some(left) = left else { return };
            tokio::select! {
                () = self.clock.deadline(left) => {}
                Some(()) = events.next() => {}
            }
        }
    }
}

/// Resolves once `event` is raised from now on.
fn next(mut event: CountWatch) -> impl Future<Output = ()> {
    event.read();
    async move {
        // The store's waits end with the store.
        if event.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// What carrying a connection is called in a bug.
const CARRYING: &str = "reach the computer through the relay";

/// Opens streams to one computer through the relay that the app named.
pub(crate) struct RelayDialer {
    relay: Relay,
    shared: Arc<Shared>,
}

impl RelayDialer {
    /// Each of `events` says that the computer may answer now, and ends the
    /// relay's wait, unless the relay gave a time.
    pub(crate) fn new(
        relay: Relay,
        events: Vec<CountWatch>,
        clock: ClockRef,
        bugs: BugSinkRef,
    ) -> Self {
        Self {
            relay,
            shared: Arc::new(Shared {
                wait: Mutex::new(Wait { failures: 0, held: None, waits: 0 }),
                events,
                limit: watch::channel(None).0,
                clock,
                bugs,
            }),
        }
    }

    /// How long the relay is left alone from now on, or `None` when it may be
    /// dialed.
    pub(crate) fn held(&self) -> Option<Duration> {
        self.shared.left(&lock_unpoisoned(&self.shared.wait))
    }

    /// Give `show` the limit that holds the dialer, or none, as that changes, for
    /// as long as this runs.
    pub(crate) async fn show_limits(&self, show: impl Fn(Option<RelayHeld>)) -> Infallible {
        let mut limit = self.shared.limit.subscribe();
        let mut shown = None;
        loop {
            let held = *limit.borrow_and_update();
            if held != shown {
                shown = held;
                show(shown);
            }
            tokio::select! {
                biased;
                changed = limit.changed() => changed.expect("the dialer has the sender"),
                () = self.shared.limit_over(), if shown.is_some() => {}
            }
        }
    }

    /// The limit that the relay told last, until another answer.
    #[cfg(test)]
    pub(crate) fn limit(&self) -> Option<RelayHeld> {
        *self.shared.limit.borrow()
    }

    /// Open a stream to the computer with the key `computer`, and have `prove`
    /// check that the computer is at its other end. What ends the stream, or
    /// keeps it from opening, decides when the relay may be dialed again.
    pub(crate) async fn dial<T, P>(
        &self,
        computer: &ComputerKey,
        prove: impl FnOnce(RelayedStream) -> P,
    ) -> Result<T, NotThrough>
    where
        P: Future<Output = io::Result<T>>,
    {
        let Shared { clock, bugs, .. } = &*self.shared;
        let began = lock_unpoisoned(&self.shared.wait).waits;
        let opened = match self.relay.open(&path_of("device", computer)).await {
            Ok(stream) => {
                let mut socket = Socket::new(stream, clock.clone()).await;
                match socket.first().await {
                    Ok(FromRelay::Opened(0)) => Ok(socket),
                    // An ordinary end is one of a stream that opened.
                    Ok(_) | Err(Closed { reason: Some(Reason::Finished), .. }) => {
                        Err(Closed::UNSAID)
                    }
                    Err(closed) => Err(closed),
                }
                .map_err(|closed| (closed, NotThrough::Refused(said(closed))))
            }
            Err(error) => Err((Closed::UNSAID, error.into())),
        };
        let socket = opened.map_err(|(closed, error)| {
            self.shared.ended(began, closed);
            error
        })?;
        let (lane, stream) = lane(0, clock.clone());
        let shared = self.shared.clone();
        // The stream's drop ends the task, once the last bytes went out.
        drop(spawn_owned(
            CARRYING,
            bugs.clone(),
            async move { shared.ended(began, carry(socket, lane).await) },
            |_| async {},
        ));
        match prove(stream).await {
            Ok(proved) => {
                self.shared.proved(began);
                Ok(proved)
            }
            Err(error) => {
                self.shared.ended(began, Closed::UNSAID);
                Err(NotThrough::Unproven(error))
            }
        }
    }

    /// The relay answered nothing in the time that the computer has to answer.
    pub(crate) fn unanswered(&self) {
        let began = lock_unpoisoned(&self.shared.wait).waits;
        self.shared.ended(began, Closed::UNSAID);
    }
}

/// Carry the one stream of a device's connection, and say how it ended.
async fn carry(socket: Socket, lane: Lane) -> Closed {
    let (out, outgoing) = mpsc::channel(OUTGOING);
    let (arrives, arrived) = mpsc::unbounded_channel();
    let hear = move |message| {
        let arriving = match message {
            FromRelay::Data(0, bytes) => Arrived::Data(bytes),
            FromRelay::Grant(0, count) => Arrived::Grant(count),
            _ => return Err(NoMessage),
        };
        // A stream that ended here takes nothing more.
        drop(arrives.send(arriving));
        Ok(())
    };
    let moving = async move {
        let end = lane.carry(arrived, &out).await;
        if end == LaneEnd::Broken {
            tracing::warn!("the relay passed more than this device granted");
        }
    };
    tokio::join!(socket.carry(outgoing, hear), moving).0
}

/// What an end says, for a log.
fn said(closed: Closed) -> &'static str {
    match closed.reason {
        Some(Reason::NotHere) => "the computer is not connected to it",
        Some(Reason::TooManyDevices) => "too many devices are connected through it",
        Some(Reason::TooManyConnections) => "too many connections from this network",
        Some(Reason::DayLimit) => "the day's bytes are used up",
        Some(Reason::RelayFailed) => "a failure of its own",
        Some(Reason::Replaced) => "the computer connected again",
        Some(Reason::BrokenMessage) => "this device broke the protocol",
        _ => "the connection ended",
    }
}

#[cfg(test)]
#[path = "dialer_tests.rs"]
mod tests;
