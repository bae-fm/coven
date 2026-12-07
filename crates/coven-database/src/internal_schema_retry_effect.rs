//! What the person's retry would do if made now (§6.7, api.md E5), which
//! app SQL reads as `coven_retry_effect`.
//!
//! What decides it is part of the sync this process runs, in the row of
//! `_coven_sync_run` (`sync_run_facts.rs`): whether a started connection
//! will plan (`syncing`), whether a failure only new credentials, an update
//! or a reset can clear holds every pass (`held`), and when the provider
//! cooldown holding every pass ends (`cooling_until`, milliseconds since the
//! Unix epoch by the store's clock). The view computes `effect` from them,
//! so it never disagrees with them. While sync is stopped no owner would
//! write a cooldown's end, so the row keeps none. A held failure stays
//! across stopping and starting, as the connection's retry state does. A
//! store opens with sync stopped and nothing held, and each change puts the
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
    /// A failure only new credentials, an update or a reset can clear
    /// holds every pass.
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

/// Milliseconds since the Unix epoch, rounded up so a stored end never comes
/// before the cooldown's own. A time before the epoch or past SQLite's
/// integers is an invariant failure.
fn millis(time: SystemTime) -> Result<i64, DbError> {
    since_epoch(time, Round::Up).ok_or(DbError::Invariant {
        what: "a cooldown ends between the Unix epoch and SQLite's last millisecond",
    })
}

/// Whether a started connection will plan, from `syncing` and
/// `cooling_until` as the row holds them.
pub(crate) fn sync(syncing: bool, cooling_until: Option<i64>) -> Result<RetrySync, DbError> {
    Ok(if syncing {
        RetrySync::Started { cooling_until: cooling_until.map(stored_time).transpose()? }
    } else {
        RetrySync::Stopped
    })
}

/// What decides the person's retry, as `_coven_sync_run` holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RetryColumns {
    pub(crate) syncing: bool,
    pub(crate) held: bool,
    pub(crate) cooling_until: Option<i64>,
}

impl RetryColumns {
    /// No connection plans, and nothing holds a pass: how a store opens.
    pub(crate) const NOT_STARTED: Self = Self { syncing: false, held: false, cooling_until: None };

    /// `state` as the row holds it, its cooldown's end rounded up to the
    /// millisecond.
    pub(crate) fn of(state: RetryState) -> Result<Self, DbError> {
        let (syncing, cooling_until) = match state.sync {
            RetrySync::Stopped => (false, None),
            RetrySync::Started { cooling_until } => (true, cooling_until.map(millis).transpose()?),
        };
        Ok(Self { syncing, held: state.held, cooling_until })
    }

    /// The state the row holds.
    pub(crate) fn state(self) -> Result<RetryState, DbError> {
        Ok(RetryState { sync: sync(self.syncing, self.cooling_until)?, held: self.held })
    }
}

#[cfg(test)]
#[path = "internal_schema_retry_effect_tests.rs"]
mod tests;
