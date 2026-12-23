//! The wall clock that timestamps use (§7.2); the only reader of system time.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{future::Future, pin::Pin};

// The system's wall-clock deadline timer, one per platform; elsewhere a
// wait for a wall-clock time fails.
#[cfg(target_vendor = "apple")]
#[path = "clock_apple.rs"]
mod wall_timer;
#[cfg(any(target_os = "linux", target_os = "android"))]
#[path = "clock_linux.rs"]
mod wall_timer;
#[cfg(windows)]
#[path = "clock_windows.rs"]
mod wall_timer;

/// The wall clock that timestamps use (§7.2).
///
/// Returning `SystemTime` preserves pre-epoch and out-of-range readings so the
/// timestamp layer can reject them when converting to 48-bit milliseconds.
pub trait Clock: Send + Sync {
    /// The wall clock's current time.
    fn now(&self) -> SystemTime;
    /// Monotonic time since an arbitrary origin, counting time the system
    /// spent asleep (§16.6). Readings never decrease within a process; only
    /// differences between two readings of one clock mean anything.
    fn elapsed(&self) -> Duration;
    /// End once `duration` of elapsed time has passed: a deadline that
    /// work races, such as a sign-in's wait for its callback or a stalled
    /// transfer's, or an interval, such as the idle time between passes.
    /// System clocks use the runtime's monotonic timer; controlled clocks
    /// wake only when their supplied time advances.
    fn deadline(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(duration))
    }
    /// Wait out `wait` before trying again: a backoff, a provider's
    /// cooldown, or the spacing between requests the code chose. It passes
    /// as a deadline of the same length does; a test's clock may move its
    /// time to the wait's end as the code arms it, since no work races it.
    fn wait_out(&self, wait: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.deadline(wait)
    }
    /// Wait until the wall clock reads `at` or later, however it gets
    /// there: by running, or by being set past it (§13.2). A time already
    /// reached ends the wait at once, and a clock set back moves the wait's
    /// end with it. The clock itself says when it reaches `at`; nothing reads
    /// it again on a timer. A clock that can't say fails the wait.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>>;
}

/// A clock couldn't wait for a wall-clock time (§13.2): the system refused
/// its timer, or the clock has none.
#[derive(Clone, Debug, thiserror::Error)]
pub enum WallTimerError {
    /// The clock has no timer for a wall-clock time: a platform without one,
    /// or a clock that can't say when its reading reaches it.
    #[error("this clock has no wall-clock timer coven can wait on")]
    NoTimer,
    /// The time is past what the system's wall timer holds.
    #[error("the time is past what the system's wall timer holds")]
    OutOfRange {
        /// The failed conversion, where the system's timer takes the time
        /// as an integer of another size.
        #[source]
        source: Option<std::num::TryFromIntError>,
    },
    /// The system couldn't create its timer source.
    #[error("the system couldn't create a timer source")]
    TimerSource,
    /// A call that arms or waits on the system's timer failed.
    #[error("the system's `{call}` failed")]
    System {
        /// The call that failed.
        call: &'static str,
        /// What the system answered.
        #[source]
        source: Arc<std::io::Error>,
    },
    /// An app's own clock failed to wait.
    #[error("the clock failed to wait for a wall-clock time")]
    Clock(#[source] Arc<dyn std::error::Error + Send + Sync>),
}

impl WallTimerError {
    /// A failure of an app's own clock, which it reports as this.
    pub fn clock(failure: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Clock(Arc::new(failure))
    }

    /// The system's answer to a failed `call`.
    #[cfg(any(target_os = "linux", target_os = "android", windows))]
    pub(crate) fn system(call: &'static str, source: impl Into<std::io::Error>) -> Self {
        Self::System { call, source: Arc::new(source.into()) }
    }
}

/// A shared wall clock, supplied when the store opens.
pub type ClockRef = Arc<dyn Clock>;

/// The system wall clock.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
    fn elapsed(&self) -> Duration {
        boot_time()
    }
    /// The system's own timer for an absolute wall-clock time, which the
    /// system moves when its clock is set. A time at or before the epoch
    /// has passed: no timer is armed for it, since Linux's timer can't hold
    /// one.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>> {
        if at <= UNIX_EPOCH {
            return Box::pin(std::future::ready(Ok(())));
        }
        wall_timer_sleep(at)
    }
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android", windows))]
fn wall_timer_sleep(
    at: SystemTime,
) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>> {
    Box::pin(wall_timer::sleep_until(at))
}

/// Elsewhere, as on the BSDs, coven has no timer the system moves with its
/// clock, and fails the wait rather than read the clock again on a timer.
#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android", windows)))]
fn wall_timer_sleep(
    _at: SystemTime,
) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>> {
    Box::pin(std::future::ready(Err(WallTimerError::NoTimer)))
}

/// Linux and Android count suspension only in `CLOCK_BOOTTIME`.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn boot_time() -> Duration {
    timespec(rustix::time::clock_gettime(rustix::time::ClockId::Boottime))
}

/// Darwin's `CLOCK_MONOTONIC` keeps advancing while the system sleeps,
/// unlike `CLOCK_UPTIME_RAW` and `std::time::Instant`.
#[cfg(target_vendor = "apple")]
fn boot_time() -> Duration {
    timespec(rustix::time::clock_gettime(rustix::time::ClockId::Monotonic))
}

/// Other Unix systems: `CLOCK_MONOTONIC`, whose treatment of suspension is
/// the platform's own.
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android", target_vendor = "apple"))))]
fn boot_time() -> Duration {
    timespec(rustix::time::clock_gettime(rustix::time::ClockId::Monotonic))
}

#[cfg(unix)]
fn timespec(time: rustix::time::Timespec) -> Duration {
    Duration::new(
        u64::try_from(time.tv_sec).expect("monotonic seconds are nonnegative"),
        u32::try_from(time.tv_nsec).expect("nanoseconds below one second"),
    )
}

/// Windows interrupt time counts sleep and hibernation, in 100 ns units.
#[cfg(windows)]
fn boot_time() -> Duration {
    let mut ticks = 0u64;
    // SAFETY: the out pointer refers to a live, writable u64.
    unsafe { windows_sys::Win32::System::WindowsProgramming::QueryInterruptTime(&mut ticks) };
    Duration::from_nanos(ticks.saturating_mul(100))
}

/// How long a test waits on an event before failing instead of hanging.
/// Every wait it bounds ends on the code's own event, so only code that never
/// sends it reaches this. It is not a measure of speed: a guard can bound a
/// whole flow, so it is far above the time of any test the guard bounds.
#[cfg(any(test, feature = "test-utils"))]
pub const HANG_GUARD: Duration = Duration::from_secs(300);

/// How long nothing a test process records may move before its hang report
/// prints. Bazel ends a test target at the time limit of its `size`, a minute
/// for the smallest, and the report prints within twice this of the last
/// move.
#[cfg(any(test, feature = "test-utils"))]
pub const HANG_REPORT: Duration = Duration::from_secs(20);

/// `future`'s output, or `None` once `HANG_GUARD` of real time passes
/// first: a test waiting on the system fails instead of hanging, whatever
/// clock the store under it reads. The process's hang report names the wait
/// by the caller's line, and prints in the test's own output as the guard
/// ends it.
#[cfg(any(test, feature = "test-utils"))]
#[track_caller]
pub fn within<F: Future>(future: F) -> impl Future<Output = Option<F::Output>> {
    let at = std::panic::Location::caller();
    async move {
        let _wait = crate::task::TestWait::begin(at);
        let output = tokio::time::timeout(HANG_GUARD, future).await.ok();
        if output.is_none() {
            eprintln!("{}", crate::task::hang_report());
        }
        output
    }
}

/// Block this thread for `HANG_REPORT` of real time: how long a test
/// process's hang report watches for a move.
#[cfg(any(test, feature = "test-utils"))]
pub fn wait_out_hang_report() {
    std::thread::sleep(HANG_REPORT);
}

/// A clock that returns the instant supplied by a test until it is set again.
#[cfg(feature = "test-utils")]
pub struct FixedClock {
    time: tokio::sync::watch::Sender<FixedTime>,
    /// How many sleeps have begun, and the latest one's deadline by
    /// `elapsed`.
    sleeps: tokio::sync::watch::Sender<(u64, Duration)>,
    /// The resolution of the wall time, as Windows' 100 ns `SystemTime`
    /// truncates what it is given; tests set it to run that rounding anywhere.
    #[cfg(test)]
    wall_tick: Duration,
}

#[cfg(feature = "test-utils")]
struct FixedTime {
    wall: SystemTime,
    elapsed: Duration,
}

#[cfg(feature = "test-utils")]
impl FixedClock {
    /// A clock initially set to `now`.
    pub fn new(now: SystemTime) -> Self {
        Self {
            time: tokio::sync::watch::channel(FixedTime { wall: now, elapsed: Duration::ZERO }).0,
            sleeps: tokio::sync::watch::channel((0, Duration::ZERO)).0,
            #[cfg(test)]
            wall_tick: Duration::ZERO,
        }
    }

    /// A clock whose wall times round down to whole `tick`s past the epoch.
    #[cfg(test)]
    fn with_wall_tick(now: SystemTime, tick: Duration) -> Self {
        Self { wall_tick: tick, ..Self::new(now) }
    }

    /// `wall` as the platform's `SystemTime` keeps it.
    fn representable(&self, wall: SystemTime) -> SystemTime {
        #[cfg(test)]
        if !self.wall_tick.is_zero() {
            let since = wall.duration_since(std::time::UNIX_EPOCH).expect("times follow the epoch");
            let tick = self.wall_tick.as_nanos();
            let nanos = since.as_nanos() / tick * tick;
            return std::time::UNIX_EPOCH
                + Duration::from_nanos(u64::try_from(nanos).expect("test times fit"));
        }
        wall
    }

    /// Set the time every subsequent read returns, including a backward jump.
    pub fn set(&self, now: SystemTime) {
        let now = self.representable(now);
        self.time.send_modify(|time| {
            if let Ok(elapsed) = now.duration_since(time.wall) {
                time.elapsed += elapsed;
            }
            time.wall = now;
        });
    }

    /// Move the time forward by exactly `by`, as sleeping that long would:
    /// elapsed time gains `by` whole, though the wall time can only land on
    /// a time the platform's `SystemTime` holds (Windows keeps 100 ns steps,
    /// so a `set` to a sum with finer nanoseconds would fall short of `by`).
    pub fn advance(&self, by: Duration) {
        self.time.send_modify(|time| {
            time.elapsed += by;
            time.wall = self.representable(time.wall + by);
        });
    }

    /// How many deadlines and waits have begun on this clock so far.
    pub fn sleeps_begun(&self) -> u64 {
        self.sleeps.borrow().0
    }

    /// Wait until a deadline or wait begins after the first `seen`, and
    /// return how many have begun and the latest one's end by `elapsed`,
    /// so a test can set the clock to exactly the wait the code armed.
    pub fn sleep_begun_after(
        &self,
        seen: u64,
    ) -> impl Future<Output = (u64, Duration)> + Send + 'static {
        let mut sleeps = self.sleeps.subscribe();
        async move { *sleeps.wait_for(|(begun, _)| *begun > seen).await.expect("the clock is kept") }
    }
}

#[cfg(feature = "test-utils")]
impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.time.borrow().wall
    }
    /// Forward settings advance it, as sleep would; backward ones do not.
    fn elapsed(&self) -> Duration {
        self.time.borrow().elapsed
    }
    fn deadline(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let mut time = self.time.subscribe();
        let deadline = time.borrow().elapsed + duration;
        self.sleeps.send_modify(|(begun, latest)| {
            *begun += 1;
            *latest = deadline;
        });
        Box::pin(async move {
            time.wait_for(|time| time.elapsed >= deadline)
                .await
                .expect("clock owner retains its sender");
        })
    }
    /// Wakes when a setting reaches `at`; one before it, forward or back,
    /// does not.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>> {
        let mut time = self.time.subscribe();
        Box::pin(async move {
            time.wait_for(|time| time.wall >= at).await.expect("clock owner retains its sender");
            Ok(())
        })
    }
}

#[cfg(feature = "test-utils")]
#[path = "clock_polling.rs"]
mod polling;
#[cfg(feature = "test-utils")]
pub use polling::PollingClock;

/// A clock that calls a supplied function on every read.
#[cfg(feature = "test-utils")]
pub struct ClosureClock<F>(
    /// The function called on each read.
    pub F,
);

#[cfg(feature = "test-utils")]
impl<F: Fn() -> SystemTime + Send + Sync> Clock for ClosureClock<F> {
    fn now(&self) -> SystemTime {
        (self.0)()
    }
    /// A supplied wall reading has no monotonic counterpart: it never advances.
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    /// Nothing says when the function's reading reaches a time.
    fn sleep_until(
        &self,
        _at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>> {
        Box::pin(std::future::ready(Err(WallTimerError::NoTimer)))
    }
}

/// The system wall waits a test listens to the release of, by deadline: a
/// system timer is the process's, so the waits on it are the process's.
#[cfg(test)]
static RELEASED: std::sync::Mutex<Vec<(SystemTime, tokio::sync::oneshot::Sender<()>)>> =
    std::sync::Mutex::new(Vec::new());

/// Told once a system wall wait for `at` has released its timer, so the
/// timer's handler can no longer run.
#[cfg(test)]
fn when_released(at: SystemTime) -> tokio::sync::oneshot::Receiver<()> {
    let (told, telling) = tokio::sync::oneshot::channel();
    crate::locks::lock_unpoisoned(&RELEASED).push((at, told));
    telling
}

/// A system wall wait for `at` has released its timer: tell whoever waits
/// for that.
#[cfg(all(
    test,
    any(target_vendor = "apple", target_os = "linux", target_os = "android", windows)
))]
fn released(at: SystemTime) {
    let mut watched = crate::locks::lock_unpoisoned(&RELEASED);
    let (found, rest): (Vec<_>, Vec<_>) =
        std::mem::take(&mut *watched).into_iter().partition(|(watched, _)| *watched == at);
    *watched = rest;
    for (_, told) in found {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a test that stopped listening has no use for it"
        )]
        let _ = told.send(());
    }
}

/// Dropped after a wait's timer, whose handle closing releases it there.
#[cfg(all(test, any(target_os = "linux", target_os = "android", windows)))]
struct ReleasedOnDrop(SystemTime);

#[cfg(all(test, any(target_os = "linux", target_os = "android", windows)))]
impl Drop for ReleasedOnDrop {
    fn drop(&mut self) {
        released(self.0);
    }
}

#[cfg(test)]
#[path = "clock_tests.rs"]
mod tests;
