//! Work measured within one test's asynchronous and blocking calls.

use std::{
    cell::RefCell,
    future::Future,
    sync::{Arc, Mutex},
};

/// Measured work; unrelated tests never contribute to these counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Binary decoders entered.
    pub decodes: usize,
    /// Passphrase key derivations entered.
    pub custody_derivations: usize,
    /// Snapshot records and their evidence leaves decoded, before or during installation.
    pub snapshot_decodes: usize,
    /// Snapshot records and evidence leaves decoded while the application writer was held.
    pub snapshot_decodes_with_writer: usize,
    /// Byte ranges read from files on disk through `FileReader::read_at`.
    pub file_range_reads: usize,
    /// Bytes read from received objects kept in the input database.
    pub retained_bytes_read: usize,
    /// Bytes fed to object hashers.
    pub object_bytes_hashed: usize,
}

/// The measurements shared by a task and its explicitly bound blocking calls.
#[derive(Clone)]
pub struct Counter(Arc<Mutex<Counts>>);

#[derive(Clone)]
struct Active {
    counter: Counter,
    writing: bool,
}

thread_local! {
    // Clippy asks for a `const` initializer this already has where the
    // target has no native thread locals, as Android: std builds those
    // from a function, which the lint reads as the initializer.
    #[cfg_attr(target_os = "android", allow(clippy::missing_const_for_thread_local))]
    static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) };
}

fn enter<R>(active: Option<Active>, run: impl FnOnce() -> R) -> R {
    struct PreviousActive(Option<Active>);
    impl Drop for PreviousActive {
        fn drop(&mut self) {
            ACTIVE.with(|active| *active.borrow_mut() = self.0.take());
        }
    }
    let _restore = PreviousActive(ACTIVE.with(|current| current.replace(active)));
    run()
}

impl Counter {
    /// A counter with nothing measured yet, for one test.
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Counts::default())))
    }

    /// Take the counts after all measured calls have finished.
    pub fn take(&self) -> Counts {
        std::mem::take(&mut *self.0.lock().expect("work counter poisoned"))
    }

    /// Measure a synchronous call, including calls it binds to another thread.
    pub fn scope<R>(&self, run: impl FnOnce() -> R) -> R {
        enter(Some(Active { counter: self.clone(), writing: false }), run)
    }

    /// Measure each poll without leaving a thread-local scope across an await.
    pub async fn run<F: Future>(&self, future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|context| self.scope(|| future.as_mut().poll(context))).await
    }
}

/// Preserve the initiating measurement when dispatching a blocking call.
pub fn bind<R>(run: impl FnOnce() -> R + Send + 'static) -> impl FnOnce() -> R + Send + 'static {
    let active = ACTIVE.with(|active| active.borrow().clone());
    move || enter(active, run)
}

/// Mark the actual application-writer boundary for the current measurement.
pub fn writing<R>(run: impl FnOnce() -> R) -> R {
    let active = ACTIVE.with(|active| active.borrow().clone()).map(|mut active| {
        active.writing = true;
        active
    });
    enter(active, run)
}

fn record(update: impl FnOnce(&mut Counts, bool)) {
    ACTIVE.with(|active| {
        if let Some(active) = &*active.borrow() {
            update(&mut active.counter.0.lock().expect("work counter poisoned"), active.writing);
        }
    });
}

/// The CPU time this thread has used, in nanoseconds on Unix and in CPU
/// cycles on Windows, which keeps no finer clock of a thread's time. A test
/// compares the costs of two calls on one machine by it.
#[cfg(unix)]
pub fn thread_cpu() -> u64 {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    let seconds = u64::try_from(time.tv_sec).expect("a thread's CPU time isn't negative");
    let nanos = u64::try_from(time.tv_nsec).expect("a clock's nanoseconds aren't negative");
    seconds * 1_000_000_000 + nanos
}

/// The CPU time this thread has used, in nanoseconds on Unix and in CPU
/// cycles on Windows, which keeps no finer clock of a thread's time. A test
/// compares the costs of two calls on one machine by it.
#[cfg(windows)]
pub fn thread_cpu() -> u64 {
    use windows_sys::Win32::System::Threading::GetCurrentThread;
    use windows_sys::Win32::System::WindowsProgramming::QueryThreadCycleTime;
    let mut cycles = 0;
    // SAFETY: the pseudo-handle names the calling thread, and `cycles` is a
    // live `u64` the call writes.
    let read = unsafe { QueryThreadCycleTime(GetCurrentThread(), &mut cycles) };
    assert_ne!(read, 0, "Windows reads the running thread's cycles");
    cycles
}

/// Record entry to a binary decoder.
pub fn decode() {
    record(|counts, _| counts.decodes += 1);
}

/// Record entry to an actual passphrase derivation.
pub fn custody_derivation() {
    record(|counts, _| counts.custody_derivations += 1);
}

/// Record decoding of snapshot records or their authenticated evidence leaves.
pub fn snapshot_record_decode() {
    record(|counts, writing| {
        counts.snapshot_decodes += 1;
        counts.snapshot_decodes_with_writer += usize::from(writing);
    });
}

/// Record a byte range read from a file on disk.
pub fn file_range_read() {
    record(|counts, _| counts.file_range_reads += 1);
}

/// Record bytes read from a received object kept in the input database.
pub fn retained_read(bytes: usize) {
    record(|counts, _| counts.retained_bytes_read += bytes);
}

/// Record bytes fed to an object hasher.
pub fn object_hashed(bytes: usize) {
    record(|counts, _| counts.object_bytes_hashed += bytes);
}

#[cfg(test)]
#[path = "test_work_tests.rs"]
mod tests;
