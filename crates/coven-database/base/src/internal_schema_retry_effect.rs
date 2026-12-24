//! What the person's retry would do if made now (§6.7, api.md E5), which
//! app SQL reads as `coven_retry_effect`.
//!
//! What decides it is part of the sync this process runs, in the row of
//! `_coven_sync_run` (`sync_run_facts.rs`): whether a started connection
//! will plan (`syncing`), whether a failure only new credentials, another
//! start, an iCloud account change, an update or a reset can clear holds every
//! pass (`held`), and when
//! the provider cooldown holding every pass ends (`cooling_until`, milliseconds since the
//! Unix epoch by the store's clock). The view computes `effect` from them,
//! so it never disagrees with them. While sync is stopped no owner would
//! write a cooldown's end, so the row keeps none. A held failure stays
//! across stopping, as the connection's retry state does, and starting ends
//! the hold of one a person clears. A store opens with sync stopped and nothing held, and each change puts the
//! row in the step that makes it, on the writer, where the retry's own
//! answer is decided from the same row (`StoreDatabase::change_retry_state`).

use crate::stored_millis::{since_epoch, stored_time, Round};
use crate::DbError;
use std::time::SystemTime;

/// What decides the person's retry, as `coven_retry_effect` shows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryState {
    /// Whether a started connection will plan, and the cooldown holding
    /// its passes.
    pub sync: RetrySync,
    /// A failure only new credentials, another start, an iCloud account
    /// change, an update or a reset can clear holds every pass.
    pub held: bool,
}

/// Whether a started connection will plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetrySync {
    /// None will: a retry is answered at once that sync isn't running.
    Stopped,
    /// One will.
    Started {
        /// A provider cooldown holds every pass until then, by the store's
        /// clock, in whole milliseconds rounded up.
        cooling_until: Option<SystemTime>,
    },
}

/// Whether a started connection will plan, from `syncing` and
/// `cooling_until` as the row holds them.
pub fn sync(syncing: bool, cooling_until: Option<i64>) -> Result<RetrySync, DbError> {
    Ok(if syncing {
        RetrySync::Started { cooling_until: cooling_until.map(stored_time).transpose()? }
    } else {
        RetrySync::Stopped
    })
}

/// A cooldown's end as `_coven_sync_run` holds it: whole milliseconds since
/// the Unix epoch, rounded up so it never comes before the cooldown's own,
/// with the time those milliseconds name. Both are checked once, as the end
/// is made, so neither converts again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredCooldown {
    millis: i64,
    time: SystemTime,
}

impl StoredCooldown {
    /// The end of a cooldown that ends at `time`. A time before the epoch,
    /// past SQLite's integers or past what the clock names is an invariant
    /// failure.
    pub fn of(time: SystemTime) -> Result<Self, DbError> {
        let failure = || DbError::Invariant {
            what: "a cooldown ends between the Unix epoch and SQLite's last millisecond",
        };
        let millis = since_epoch(time, Round::Up).ok_or_else(failure)?;
        let time = stored_time(millis).map_err(|_unnamed_by_clock| failure())?;
        Ok(Self { millis, time })
    }

    /// The milliseconds the row holds.
    pub fn millis(self) -> i64 {
        self.millis
    }

    /// The time the milliseconds name.
    pub fn time(self) -> SystemTime {
        self.time
    }
}

#[cfg(test)]
#[path = "internal_schema_retry_effect_tests.rs"]
mod tests;
