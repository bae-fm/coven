//! A clock for tests that records each wait and ends it at once.

use std::time::SystemTime;

/// A clock whose every wait ends at once, keeping each wait's length.
#[derive(Default)]
pub struct RecordingClock(std::sync::Mutex<Vec<std::time::Duration>>);
impl RecordingClock {
    /// The length of each wait armed so far, in order.
    pub fn waits(&self) -> Vec<std::time::Duration> {
        self.0.lock().unwrap().clone()
    }
}
impl coven_foundation::clock::Clock for RecordingClock {
    fn now(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH
    }
    fn elapsed(&self) -> std::time::Duration {
        self.0.lock().unwrap().iter().sum()
    }
    fn deadline(
        &self,
        duration: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        self.0.lock().unwrap().push(duration);
        Box::pin(std::future::ready(()))
    }
    fn sleep_until(
        &self,
        _at: SystemTime,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), coven_foundation::clock::WallTimerError>>
                + Send,
        >,
    > {
        Box::pin(std::future::ready(Err(coven_foundation::clock::WallTimerError::NoTimer)))
    }
}
