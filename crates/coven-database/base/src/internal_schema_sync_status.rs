//! What this installation's sync state is computed from that the sync loop
//! knows (§19.1, api.md E4, E5), which app SQL reads as `coven_sync_status`,
//! so the app's live queries follow it.
//!
//! Two kinds of fact make up its row. Those of the sync this process runs
//! are the row of `_coven_sync_run` (`sync_run_facts.rs`): whether a
//! location is recorded and this device holds its credentials (`storage`,
//! with the location's `provider` and the `location` itself, with its
//! labels), what the running pass moved last, a slot it read or one it
//! claimed (`moved`), and whether a store-wide worker's panic halted sync
//! until the store reopens (`halted`). Opening puts the location, a
//! connection that records a new label of the location puts it again, and
//! setup, joining and restoring put storage set up.
//!
//! Those that outlast the process are the row of `_coven_sync_record`, which
//! every store holds from its creation on: how the last pass ended
//! (`last_pass`, which sync encodes as JSON and the app reads as `LastPass`),
//! and when sync last finished (`last_synced`, in milliseconds since the Unix
//! epoch by the store's clock): a synced pass's finish, or setup's, joining's
//! or restoring's. That time never goes backward: a write keeps the later of
//! it and the new one, so a clock set back moves nothing. Once a halt holds,
//! no pass writes the row: the halt's failure stands.
//!
//! Each fact is written in the step that changes it. A step that changes both
//! kinds, as a pass's end does, changes them in one commit
//! (`sync_run_facts::change_with`), so no read sees how the pass ended while
//! the pass still moves.

use crate::sqlite::StoreSql;
use crate::DbError;
use coven_schema::sync_status::{SAVE_FINISHED, SAVE_HALT, SAVE_LAST_PASS, SAVE_PASS_END};
use sqlive::rusqlite::types::{FromSql, ValueRef};
use std::time::SystemTime;

/// Whether a storage location is recorded on this device, and whether this
/// device holds credentials for it (§19.1), with the location's provider.
/// The database keeps the provider as the name sync gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordedLocation<P> {
    /// No location is recorded.
    None,
    /// A location is recorded, but this device holds no credentials for it.
    SignedOut(P),
    /// A location is recorded, and this device holds its credentials.
    Connected(P),
}

impl<P> RecordedLocation<P> {
    /// A location is recorded and this device holds its credentials.
    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected(_))
    }

    /// The same location, with its provider as `name` gives it.
    pub fn map<Q>(self, name: impl FnOnce(P) -> Q) -> RecordedLocation<Q> {
        match self {
            Self::None => RecordedLocation::None,
            Self::SignedOut(provider) => RecordedLocation::SignedOut(name(provider)),
            Self::Connected(provider) => RecordedLocation::Connected(name(provider)),
        }
    }

    /// The same location, with its provider as `name` gives it, or the
    /// error `name` fails with.
    pub fn try_map<Q, E>(
        self,
        name: impl FnOnce(P) -> Result<Q, E>,
    ) -> Result<RecordedLocation<Q>, E> {
        Ok(match self {
            Self::None => RecordedLocation::None,
            Self::SignedOut(provider) => RecordedLocation::SignedOut(name(provider)?),
            Self::Connected(provider) => RecordedLocation::Connected(name(provider)?),
        })
    }
}

/// What a running pass moved: a slot it read that it hadn't, or one it claimed
/// for a write (§19.1). The sync state shows syncing, receiving or sending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassMove {
    /// The pass read a slot it hadn't.
    Read,
    /// The pass claimed a slot.
    Claimed,
}

impl PassMove {
    /// The column that holds this location.
    pub fn column(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Claimed => "claimed",
        }
    }

    /// The location `column` holds.
    pub fn from_column(column: &str) -> Result<Self, DbError> {
        match column {
            "read" => Ok(Self::Read),
            "claimed" => Ok(Self::Claimed),
            _ => Err(DbError::DamagedDatabase),
        }
    }
}

/// A recorded location as `coven_sync_status` shows it: its provider's
/// name, which the sync state reads, and the location with its labels, as
/// the text the app reads as `StorageConfig` (api.md E4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredLocation {
    /// The provider's name, as sync gives it.
    pub provider: String,
    /// The location with its labels, as the settings file's text.
    pub location: String,
}

/// `coven_sync_status`'s row as it is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncStatusRow {
    /// Whether a location is recorded and its credentials held.
    pub location: RecordedLocation<String>,
    /// How the last pass ended, as sync encodes it; none until a pass ends
    /// on this device.
    pub last_pass: Option<Vec<u8>>,
    /// What the running pass moved last; none while it has moved nothing.
    pub moved: Option<PassMove>,
    /// When a pass last reached the end of the sequence, or setup, joining
    /// or restoring finished, by the store's clock.
    pub last_synced: Option<SystemTime>,
}

/// Milliseconds since the Unix epoch, rounded down so a stored finish never
/// comes after the pass's own.
pub fn millis(time: SystemTime) -> Result<i64, DbError> {
    crate::stored_millis::since_epoch(time, crate::stored_millis::Round::Down).ok_or(
        DbError::Invariant {
            what: "a sync finishes between the Unix epoch and SQLite's last millisecond",
        },
    )
}

/// The `storage` column of `location`, with what it stores of the location.
pub fn columns(
    location: &RecordedLocation<StoredLocation>,
) -> (&'static str, Option<&StoredLocation>) {
    match location {
        RecordedLocation::None => ("none", None),
        RecordedLocation::SignedOut(stored) => ("signed_out", Some(stored)),
        RecordedLocation::Connected(stored) => ("connected", Some(stored)),
    }
}

/// The row as it stands.
#[cfg(any(test, feature = "test-utils"))]
pub fn read(db: &StoreSql) -> Result<SyncStatusRow, DbError> {
    crate::live_reads::once(&status(), db)
}

/// The one status row, for both a committed read and a live query.
#[cfg(any(test, feature = "test-utils"))]
pub fn status() -> crate::CovenRead<Result<SyncStatusRow, DbError>, SyncStatusRow> {
    crate::CovenRead::new(
        "SELECT storage,provider,last_pass,moved,last_synced FROM coven_sync_status",
        crate::unbound,
        |row| Ok(decode(row, 0)),
    )
    .one()
    .then(|row| row)
}

/// The row from `storage`, `provider`, `last_pass`, `moved` and
/// `last_synced`, in that order from `first` on. For a value the table's
/// checks would refuse, `decode` returns `DamagedDatabase`.
pub fn decode(values: &impl FactValues, first: usize) -> Result<SyncStatusRow, DbError> {
    let storage: String = values.get(first)?;
    let provider: Option<String> = values.get(first + 1)?;
    let moved: Option<String> = values.get(first + 3)?;
    let last_synced: Option<i64> = values.get(first + 4)?;
    let location = match (storage.as_str(), provider) {
        ("none", None) => RecordedLocation::None,
        ("signed_out", Some(provider)) => RecordedLocation::SignedOut(provider),
        ("connected", Some(provider)) => RecordedLocation::Connected(provider),
        _ => return Err(DbError::DamagedDatabase),
    };
    Ok(SyncStatusRow {
        location,
        last_pass: values.get(first + 2)?,
        moved: moved.as_deref().map(PassMove::from_column).transpose()?,
        last_synced: last_synced.map(crate::stored_millis::stored_time).transpose()?,
    })
}

/// Write that sync finished at `finished`, unless it last finished later.
pub fn save_finished(db: &StoreSql, finished: SystemTime) -> Result<(), DbError> {
    db.execute(SAVE_FINISHED, [millis(finished)?])?;
    Ok(())
}

/// Write how the last pass ended, as sync encodes it, when sync failed
/// outside a pass's end. Once a halt holds, it writes nothing: the halt's
/// failure stands.
pub fn save_last_pass(db: &StoreSql, last_pass: &[u8]) -> Result<(), DbError> {
    db.execute(SAVE_LAST_PASS, [last_pass])?;
    Ok(())
}

/// Write `location` as the recorded location on `connection`, a test's
/// connection outside any store, where `_coven_sync_run` is an ordinary
/// table that no process keeps.
#[cfg(any(test, feature = "test-utils"))]
pub fn save_location_outside_store(
    connection: &sqlive::rusqlite::Connection,
    location: &RecordedLocation<StoredLocation>,
) -> Result<(), DbError> {
    let (storage, stored) = columns(location);
    connection.execute(
        "UPDATE _coven_sync_run SET storage=?1,provider=?2,location=?3 WHERE id=1",
        sqlive::rusqlite::params![
            storage,
            stored.map(|stored| stored.provider.as_str()),
            stored.map(|stored| stored.location.as_str()),
        ],
    )?;
    Ok(())
}

/// Write `last_pass` as how the last pass ended on `connection`, a test's
/// connection outside any store, as `save_last_pass` does.
#[cfg(any(test, feature = "test-utils"))]
pub fn save_last_pass_outside_store(
    connection: &sqlive::rusqlite::Connection,
    last_pass: &[u8],
) -> Result<(), DbError> {
    connection.execute(SAVE_LAST_PASS, [last_pass])?;
    Ok(())
}

/// Write a store-wide worker's failure, as sync encodes it, as how the last
/// pass ended, as a halt does.
pub fn save_halt(db: &StoreSql, last_pass: &[u8]) -> Result<(), DbError> {
    db.execute(SAVE_HALT, [last_pass])?;
    Ok(())
}

/// Write how the running pass ended, and, when `finished` names one, that
/// it reached the end of the sequence then. A pass that ends after a halt
/// writes nothing: the halt's failure stands.
pub fn save_pass_end(
    db: &StoreSql,
    last_pass: &[u8],
    finished: Option<SystemTime>,
) -> Result<(), DbError> {
    let finished = finished.map(millis).transpose()?;
    db.execute(SAVE_PASS_END, sqlive::rusqlite::params![last_pass, finished])?;
    Ok(())
}

/// Where the facts are read from: a row of the facts' SELECT, or the
/// arguments of one call of `_coven_sync_state`.
pub trait FactValues {
    /// Value `index`, counted from zero, as SQLite holds it.
    fn value(&self, index: usize) -> sqlive::rusqlite::Result<ValueRef<'_>>;

    /// Value `index`, converted as a row's column is.
    fn get<T: FromSql>(&self, index: usize) -> Result<T, DbError> {
        let value = self.value(index)?;
        T::column_result(value).map_err(|error| {
            DbError::from(sqlive::rusqlite::Error::FromSqlConversionFailure(
                index,
                value.data_type(),
                Box::new(error),
            ))
        })
    }
}

impl FactValues for sqlive::rusqlite::Row<'_> {
    fn value(&self, index: usize) -> sqlive::rusqlite::Result<ValueRef<'_>> {
        self.get_ref(index)
    }
}

impl FactValues for sqlive::rusqlite::functions::Context<'_> {
    fn value(&self, index: usize) -> sqlive::rusqlite::Result<ValueRef<'_>> {
        Ok(self.get_raw(index))
    }
}
