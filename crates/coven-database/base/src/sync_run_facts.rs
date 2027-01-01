//! The sync this process runs (§4, §6.7, §19.1): whether a storage location
//! is recorded on this device and this device holds its credentials, with
//! the location; whether a started connection will plan, and what holds its
//! passes; what the running pass moved last; whether a store-wide worker's
//! panic halted sync; which kind of address reaches the computer that keeps
//! the store; what a relay last told this installation; and how this device
//! stands as the one that vouches there. Nothing about it is stored in the
//! database:
//! it is the one row of `_coven_sync_run` (`memory_facts.rs`), which this
//! process puts before any connection reads it, saying no location is
//! recorded and sync isn't running. Opening puts the location the settings
//! file and the keychain give, and each later change puts the row in the
//! step that makes it, so a process that ends, a crash included, leaves no
//! row behind for the next open to put right. App SQL reads the row through
//! `coven_sync_status` and `coven_retry_effect`, beside the facts that
//! outlast the process (`internal_schema_sync_status.rs`), as each
//! transaction's snapshot saw it, and a change runs again each live query
//! that reads what changed.

use crate::internal_schema::retry_effect::StoredCooldown;
use crate::internal_schema::sync_status::columns;
use crate::sqlite::StoreSql;
use crate::{DbError, PassMove, RecordedLocation, RetryState, RetrySync, StoredLocation};
use coven_foundation::locks::lock_unpoisoned;
use sqlive::{HostTables, SqlValue};
use std::sync::{Arc, Mutex};

/// The host table of the sync this process runs.
pub const TABLE: &str = "_coven_sync_run";

/// The sync one open store runs: one per open store, whose clones share it.
#[derive(Clone)]
pub struct SyncRunFacts {
    shared: Arc<Shared>,
}

/// What the sync loop's clones share about its runs.
pub struct Shared {
    tables: HostTables,
    /// The row as `tables` holds it, changed in the same step as the table.
    run: Mutex<SyncRun>,
}

/// The facts of `_coven_sync_run`'s row.
#[derive(Clone)]
pub struct SyncRun {
    location: RecordedLocation<StoredLocation>,
    planning: Planning,
    /// A failure only new credentials, another start, an iCloud account
    /// change, an update or a reset can clear holds every pass.
    held: bool,
    pass: Pass,
    /// Which kind of address of the computer that keeps the store carries this
    /// device's connection to it, by name; none where no other computer keeps
    /// it (§20.2).
    route: Option<&'static str>,
    relay: RelayFacts,
    /// How this device stands as the one that vouches at the relay for the
    /// computer that keeps the store; none until it follows that.
    vouch: Option<VouchFacts>,
}

/// What the row says of this device's vouch at the relay (§20.2): its standing by
/// name, when the vouch ends, and when the device tries again, in milliseconds
/// since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VouchFacts {
    /// The standing.
    pub standing: &'static str,
    /// When the vouch ends, while there is one.
    pub until: Option<i64>,
    /// When the device tries again, where a time decides that.
    pub next: Option<i64>,
}

/// What the row says of the relay that the app named (§20.2), each by name
/// with the millisecond at which it ends, where the relay told one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RelayFacts {
    /// Nothing: no relay holds this device back, and it serves no store.
    #[default]
    Silent,
    /// This computer serves the store, and stands so with the relay.
    Serving(&'static str, Option<i64>),
    /// This device hears of a limit as it asks for the computer.
    Limit(&'static str, Option<i64>),
}

/// Whether a started connection will plan, as the row holds it.
#[derive(Clone, Copy)]
pub enum Planning {
    /// None will.
    Stopped,
    /// One will, and a provider cooldown may hold every pass until its end.
    /// A run started, with the cooldown still in force.
    Started {
        /// The provider's cooldown that was still in force, if any.
        cooling_until: Option<StoredCooldown>,
    },
}

/// What the running pass does, as the row holds it.
#[derive(Clone, Copy)]
pub enum Pass {
    /// No pass moves.
    Idle,
    /// The running pass moved this last.
    Moved(PassMove),
    /// A store-wide worker's panic halted sync until the store reopens, so
    /// no pass moves.
    Halted,
}

impl SyncRun {
    /// The row's values, in the table's columns' order.
    pub fn row(&self) -> Vec<SqlValue> {
        let text =
            |text: Option<&str>| text.map_or(SqlValue::Null, |text| SqlValue::Text(text.into()));
        let flag = |flag: bool| SqlValue::Integer(flag.into());
        let (storage, stored) = columns(&self.location);
        let (syncing, cooling_until) = match self.planning {
            Planning::Stopped => (false, None),
            Planning::Started { cooling_until } => (true, cooling_until),
        };
        let moved = match self.pass {
            Pass::Moved(moved) => Some(moved.column()),
            Pass::Idle | Pass::Halted => None,
        };
        let (serving, limit, until) = match self.relay {
            RelayFacts::Silent => (None, None, None),
            RelayFacts::Serving(serving, until) => (Some(serving), None, until),
            RelayFacts::Limit(limit, until) => (None, Some(limit), until),
        };
        let time = |time: Option<i64>| time.map_or(SqlValue::Null, SqlValue::Integer);
        vec![
            SqlValue::Integer(1),
            SqlValue::Text(storage.into()),
            text(stored.map(|stored| stored.provider.as_str())),
            text(stored.map(|stored| stored.location.as_str())),
            flag(syncing),
            flag(self.held),
            cooling_until.map_or(SqlValue::Null, |end| SqlValue::Integer(end.millis())),
            text(moved),
            flag(matches!(self.pass, Pass::Halted)),
            text(self.route),
            text(serving),
            text(limit),
            time(until),
            text(self.vouch.map(|vouch| vouch.standing)),
            time(self.vouch.and_then(|vouch| vouch.until)),
            time(self.vouch.and_then(|vouch| vouch.next)),
        ]
    }

    /// What decides the person's retry, as the row holds it.
    pub fn retry(&self) -> RetryState {
        let sync = match self.planning {
            Planning::Stopped => RetrySync::Stopped,
            Planning::Started { cooling_until } => {
                RetrySync::Started { cooling_until: cooling_until.map(StoredCooldown::time) }
            }
        };
        RetryState { sync, held: self.held }
    }

    /// Whether a location is recorded and its credentials held, with the
    /// location and its labels, is now `location`.
    pub fn record_location(&mut self, location: RecordedLocation<StoredLocation>) {
        self.location = location;
    }

    /// The address of the kind named `route` reaches the computer that keeps
    /// the store now.
    pub fn record_route(&mut self, route: &'static str) {
        self.route = Some(route);
    }

    /// The relay told this installation `relay` last.
    pub fn record_relay(&mut self, relay: RelayFacts) {
        self.relay = relay;
    }

    /// This device stands so as the one that vouches at the relay.
    pub fn record_vouch(&mut self, vouch: VouchFacts) {
        self.vouch = Some(vouch);
    }

    /// The running pass moved `moved` last. Once a halt holds, it changes
    /// nothing: the halt's failure stands.
    pub fn record_moved(&mut self, moved: PassMove) {
        if !matches!(self.pass, Pass::Halted) {
            self.pass = Pass::Moved(moved);
        }
    }

    /// No pass moves: the running one ended, or sync failed outside one.
    /// After a halt, the halt stands.
    pub fn pass_ended(&mut self) {
        if !matches!(self.pass, Pass::Halted) {
            self.pass = Pass::Idle;
        }
    }

    /// A store-wide worker's panic halted sync until the store reopens, and
    /// nothing moves.
    pub fn halt(&mut self) {
        self.pass = Pass::Halted;
    }

    /// Change what decides the person's retry with `change`, which gets the
    /// state as the row holds it, and return the state as the row then holds
    /// it, its cooldown's end rounded up to the millisecond, so a decision
    /// made from the returned state is the one the row shows. A cooldown's end
    /// the row can't hold fails as an invariant and leaves the row as it was.
    pub fn change_retry(
        &mut self,
        change: impl FnOnce(RetryState) -> RetryState,
    ) -> Result<RetryState, DbError> {
        let state = change(self.retry());
        self.planning = match state.sync {
            RetrySync::Stopped => Planning::Stopped,
            RetrySync::Started { cooling_until } => Planning::Started {
                cooling_until: cooling_until.map(StoredCooldown::of).transpose()?,
            },
        };
        self.held = state.held;
        Ok(self.retry())
    }
}

impl SyncRunFacts {
    /// No location recorded, sync not started, nothing held, moved or halted,
    /// no other computer that keeps the store, no relay and no vouch, put before
    /// any connection reads the table.
    pub fn new(tables: HostTables) -> Self {
        let run = SyncRun {
            location: RecordedLocation::None,
            planning: Planning::Stopped,
            held: false,
            pass: Pass::Idle,
            route: None,
            relay: RelayFacts::Silent,
            vouch: None,
        };
        tables.change(|rows| rows.put(TABLE, run.row()));
        Self { shared: Arc::new(Shared { tables, run: Mutex::new(run) }) }
    }

    /// Change the row with `change`, which returns what to give the caller,
    /// putting it in the table in the same step.
    pub fn change<R>(&self, change: impl FnOnce(&mut SyncRun) -> R) -> R {
        let mut run = lock_unpoisoned(&self.shared.run);
        let result = change(&mut run);
        self.shared.tables.change(|rows| rows.put(TABLE, run.row()));
        result
    }
}

/// Change the row of `facts` with `change` in the commit of the transaction
/// on `writer` that `save` writes, so every read sees both or neither. When
/// `change` or the transaction fails, both stay as they were.
pub fn change_with(
    writer: &mut StoreSql,
    facts: &SyncRunFacts,
    save: impl FnOnce(&StoreSql) -> Result<(), DbError>,
    change: impl FnOnce(&mut SyncRun) -> Result<(), DbError>,
) -> Result<(), DbError> {
    let mut run = lock_unpoisoned(&facts.shared.run);
    let mut changed = run.clone();
    change(&mut changed)?;
    let row = changed.row();
    crate::pending::state_transaction_with_host_rows(writer, save, |rows| {
        rows.put(TABLE, row);
    })?;
    *run = changed;
    Ok(())
}

#[cfg(test)]
#[path = "sync_run_facts_tests.rs"]
mod tests;
