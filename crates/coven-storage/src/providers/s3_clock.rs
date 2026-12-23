//! The device clock S3 signs with, corrected by the service's own evidence
//! (§20.7, E5). `RequestTimeTooSkewed` means the device clock is off, not that
//! access was denied: `S3Client` sends the request once more, signed with the
//! offset the reply's `Date` states, and a second refusal is `ClockSkew`.

use super::reply::error_code;
use crate::providers::http::{http_date, ProviderResponse};
use coven_foundation::clock::ClockRef;
use std::{
    sync::atomic::{AtomicI64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// S3 refuses a signature dated more than 15 minutes from its own clock.
const SIGNATURE_TOLERANCE: Duration = Duration::from_secs(15 * 60);

/// The injected clock, shifted by the offset the service last stated.
pub(super) struct SigningClock {
    clock: ClockRef,
    /// Milliseconds the service's clock is ahead of the device's.
    offset: AtomicI64,
}

impl SigningClock {
    pub(super) fn new(clock: ClockRef) -> Self {
        Self { clock, offset: AtomicI64::new(0) }
    }

    /// The time to sign with.
    pub(super) fn now(&self) -> SystemTime {
        let time = self.clock.now();
        let offset = self.offset.load(Ordering::Acquire);
        let by = Duration::from_millis(offset.unsigned_abs());
        if offset >= 0 { time.checked_add(by) } else { time.checked_sub(by) }.unwrap_or(time)
    }

    /// Whether `reply` refused this device's clock: S3's code, or HEAD's
    /// bodyless 403 dated beyond the signature tolerance from the time signed.
    pub(super) fn refused(&self, reply: &ProviderResponse) -> bool {
        if reply.status() != 403 {
            return false;
        }
        if reply.body().is_some_and(|body| !body.is_empty()) {
            return error_code(reply)
                .is_ok_and(|code| code.as_deref() == Some("RequestTimeTooSkewed"));
        }
        server_time(reply).is_some_and(|server| {
            let signed = self.now();
            let apart = server
                .duration_since(signed)
                .or_else(|_| signed.duration_since(server))
                .unwrap_or_default();
            apart > SIGNATURE_TOLERANCE
        })
    }

    /// Adopt the offset `reply` states, if it states one.
    pub(super) fn adopt(&self, reply: &ProviderResponse) -> bool {
        let Some(server) = server_time(reply) else {
            return false;
        };
        let device = self.clock.now();
        let offset = match server.duration_since(device) {
            Ok(ahead) => i64::try_from(ahead.as_millis()).unwrap_or(i64::MAX),
            Err(behind) => i64::try_from(behind.duration().as_millis())
                .map(|behind| -behind)
                .unwrap_or(i64::MIN),
        };
        self.offset.store(offset, Ordering::Release);
        true
    }
}

fn server_time(reply: &ProviderResponse) -> Option<SystemTime> {
    let date = reply.headers().get("date")?.to_str().ok()?;
    UNIX_EPOCH.checked_add(http_date(date).ok()?.elapsed_since_epoch())
}

#[cfg(test)]
#[path = "s3_clock_tests.rs"]
mod tests;
