//! Telling damage to a snapshot's staged records on this device from the
//! snapshot's own (§19.1), by the digest of what a staging wrote and of what
//! the disk holds, and, for tests, making such damage.

use super::tables::digest;
#[cfg(any(test, feature = "test-utils"))]
use super::tables::{StagedRow, StagedRows};
use super::{Phase, SnapshotStaging};
use coven_database_base::snapshot_error::{SnapshotError, StagedDigest};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
#[cfg(any(test, feature = "test-utils"))]
use coven_database_domains::staging::snapshot_layout::staged_table_name;

/// Fail with `DamagedDatabase` unless the records the disk holds are the
/// ones `staging` wrote (§16.2). A staging whose stream hasn't ended
/// has no digest yet, and the load refuses it.
pub(super) fn unchanged(db: &StoreSql, staging: &SnapshotStaging) -> Result<(), DbError> {
    let (Phase::Staged { digest, .. }, Some(tables)) = (&staging.phase, &staging.tables) else {
        return Ok(());
    };
    if super::tables::digest(db, tables)? != *digest {
        tracing::warn!("a snapshot's staged records changed on this device since staging");
        return Err(DbError::DamagedDatabase);
    }
    Ok(())
}

/// A failure of a staged snapshot's body carries the digest of its staging
/// as the failed read left it, for its caller to tell damage on this device
/// from the snapshot's own (§19.1). When the staging can't be read back,
/// that failure is the one reported: the input database failed.
pub(super) fn with_staged_digest(
    db: &StoreSql,
    stagings: &[SnapshotStaging],
    error: DbError,
) -> DbError {
    let DbError::Snapshot(SnapshotError::Body { snapshot, error, staged: None }) = error else {
        return error;
    };
    let tables = stagings
        .iter()
        .find(|staging| staging.expected == snapshot)
        .and_then(|staging| staging.tables.as_ref());
    match tables.map(|tables| digest(db, tables)) {
        Some(Ok(staged)) => SnapshotError::Body { snapshot, error, staged: Some(staged) }.into(),
        Some(Err(failure)) => failure,
        None => SnapshotError::Body { snapshot, error, staged: None }.into(),
    }
}

/// Damage a test makes to a staging, as damage on this device's disk would
/// (§19.1).
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StagedDamage {
    /// Its first staged record is cut to one byte, which a load refuses.
    Record,
    /// Its staged writes claim to have read through their own slots, which
    /// finishing the staging refuses.
    Writes,
    /// Its first staged row is gone: the records that remain are valid, and
    /// a load finds nothing wrong with them.
    Row,
}

/// Make `damage` to the staging `staging`.
#[cfg(any(test, feature = "test-utils"))]
pub(super) fn damage(db: &StoreSql, staging: i64, damage: StagedDamage) -> Result<(), DbError> {
    let changed = match damage {
        StagedDamage::Record => {
            let records = staged_table_name(staging, "records");
            db.execute(
                &format!(
                    "UPDATE {records} SET record=substr(record,1,1) WHERE (section,position)=(SELECT section,position FROM {records} ORDER BY section,position LIMIT 1)"
                ),
                [],
            )?
        }
        StagedDamage::Writes => db.execute(
            "UPDATE temp._coven_snapshot_writes SET read_through=slot WHERE source=?1",
            [staging],
        )?,
        StagedDamage::Row => {
            let others: Vec<String> =
                ["generations", "columns", "listed", "past", "creations", "losses", "records"]
                    .iter()
                    .map(|name| {
                        staged_table_name(staging, name).trim_start_matches("temp.").to_owned()
                    })
                    .collect();
            let rows = db.query(
                "SELECT name FROM temp.sqlite_schema WHERE type='table' AND name GLOB ?1
                 ORDER BY rootpage",
                [format!("_coven_staged_{staging}_*")],
                |row| row.get::<_, String>(0),
            )?;
            let mut changed = 0;
            for name in rows.into_iter().filter(|name| !others.contains(name)) {
                let key: String = db.query_row(
                    "SELECT name FROM pragma_table_info(?1,'temp') WHERE pk=1",
                    [&name],
                    |row| row.get(0),
                )?;
                let key = sqlive::sql::identifier(&key);
                let name = format!("temp.{}", sqlive::sql::identifier(&name));
                changed = db.execute(
                    &format!("DELETE FROM {name} WHERE {key}=(SELECT min({key}) FROM {name})"),
                    [],
                )?;
                if changed > 0 {
                    break;
                }
            }
            changed
        }
    };
    match changed {
        0 => {
            Err(DbError::Invariant { what: "a test damages a staging that holds what it changes" })
        }
        _ => Ok(()),
    }
}

/// The staged record `row` with its frame cut to one byte, which a load
/// refuses.
#[cfg(any(test, feature = "test-utils"))]
pub(super) fn cut_record(row: StagedRow<'_>) -> Result<StagedRows, DbError> {
    use sqlive::rusqlite::types::{ToSqlOutput, ValueRef};
    let mut values: Vec<_> = row.values().collect();
    if let Some(ValueRef::Blob(frame)) = values.last_mut() {
        *frame = &frame[..1];
    }
    let values: Vec<_> = values.into_iter().map(ToSqlOutput::Borrowed).collect();
    let values: Vec<&dyn sqlive::rusqlite::ToSql> = values.iter().map(|value| value as _).collect();
    let mut cut = StagedRows::default();
    cut.add(row.table, &values)?;
    Ok(cut)
}

/// The disk error a test's request fails a staging removal with.
#[cfg(any(test, feature = "test-utils"))]
pub(super) fn removal_failure() -> DbError {
    DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(
        sqlive::rusqlite::ffi::Error::new(sqlive::rusqlite::ffi::SQLITE_IOERR),
        Some("injected staging removal failure".into()),
    ))
}

impl crate::StoreDatabase {
    /// Fail the next removal of the stagings a failed load
    /// ends, as a disk error would; the stagings keep their records until
    /// they are dropped (§16.2).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn fail_next_staging_removal(&self) -> Result<(), DbError> {
        self.call(|inner| {
            inner.inputs.fail_removal.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok::<_, DbError>(())
        })
        .await
    }
}

impl SnapshotStaging {
    /// The digest of the records it holds now (§19.1).
    pub async fn digest(&self) -> Result<StagedDigest, DbError> {
        self.id()?;
        let tables = self.tables.clone().expect("a staging with an id holds its tables");
        self.database.call(move |inner| inner.inputs.write(|db, _| digest(db, &tables))).await
    }
}
