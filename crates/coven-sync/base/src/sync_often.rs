//! Apps asking for checks more often while a guard lives: the idle loop's
//! passes (E5) and a waiting join's checks (§13.2).

use std::{collections::BTreeMap, time::Duration};
use tokio::sync::watch;

/// How long an idle loop waits between passes while no app asks for less.
const IDLE_INTERVAL: Duration = Duration::from_secs(30);

/// The same while a relay carries the requests, which sleeps between passes
/// (§20.2).
const RELAYED_INTERVAL: Duration = Duration::from_secs(300);

/// The intervals apps hold, each with how many guards hold it.
pub struct SyncOften(watch::Sender<BTreeMap<Duration, usize>>);

impl SyncOften {
    /// No interval held.
    pub fn new() -> Self {
        Self(watch::channel(BTreeMap::new()).0)
    }
    /// Hold idle passes at most `interval` apart until the guard drops.
    pub fn hold(&self, interval: Duration) -> SyncOftenGuard {
        self.0.send_modify(|held| *held.entry(interval).or_default() += 1);
        SyncOftenGuard { held: self.0.clone(), interval }
    }
    /// The intervals held now, and their changes.
    pub fn subscribe(&self) -> HeldIntervals {
        HeldIntervals(self.0.subscribe())
    }
}

/// What the guards hold, as the owner of a wait reads it.
#[derive(Clone)]
pub struct HeldIntervals(watch::Receiver<BTreeMap<Duration, usize>>);

impl HeldIntervals {
    /// The shortest interval held, if any guard lives.
    pub fn shortest(&self) -> Option<Duration> {
        self.0.borrow().keys().next().copied()
    }
    /// The wait between idle passes: the shortest interval held, and at most 30
    /// seconds, or 5 minutes where a relay carries the requests, as `relayed`
    /// says. The idle loop caps it; a join's checks do not.
    pub fn idle_wait(&self, relayed: bool) -> Duration {
        let longest = if relayed { RELAYED_INTERVAL } else { IDLE_INTERVAL };
        self.shortest().map_or(longest, |shortest| shortest.min(longest))
    }
    /// Resolves when a guard is taken or dropped. Without the owner of the
    /// holds no guard can be taken, and every guard keeps it, so the wait
    /// then never ends.
    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// An app's request for idle passes at most its interval apart. The
/// request lasts until the guard drops; the shortest interval held wins.
#[derive(Debug)]
#[must_use = "dropping the guard ends the request at once"]
pub struct SyncOftenGuard {
    held: watch::Sender<BTreeMap<Duration, usize>>,
    interval: Duration,
}

impl Drop for SyncOftenGuard {
    fn drop(&mut self) {
        self.held.send_modify(|held| {
            let count = held
                .get_mut(&self.interval)
                .expect("a guard's interval stays held until the guard drops");
            *count -= 1;
            if *count == 0 {
                held.remove(&self.interval);
            }
        });
    }
}
