//! Telling damage to a snapshot's staged records on this device from the
//! snapshot's own (§19.1), by the digest of what a staging wrote and of what
//! the disk holds, and, for tests, making such damage.

use super::tables::{digest, digests};
#[cfg(any(test, feature = "test-utils"))]
use super::tables::{StagedRow, StagedRows, StagedTables};
use super::{Phase, SnapshotStaging};
use coven_database_base::snapshot_error::{SnapshotError, StagedDigest};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::staging::snapshot_layout::SnapshotLayout;
#[cfg(any(test, feature = "test-utils"))]
use coven_database_domains::staging::{snapshot_layout::staged_table_name, staged_tables::filed};

/// Fail with `DamagedDatabase` unless the disk has the records that `staging`
/// wrote, and the columns that it worked out of them (§16.2). A staging whose
/// stream hasn't ended has no digests yet, and the load refuses it.
pub(super) fn unchanged(
    db: &StoreSql,
    schema: &WriteSchema,
    layout: &SnapshotLayout,
    staging: &SnapshotStaging,
) -> Result<(), DbError> {
    let (Phase::Staged { digests: staged, .. }, Some(tables)) = (&staging.phase, &staging.tables)
    else {
        return Ok(());
    };
    if digests(db, schema, layout, tables)? != *staged {
        tracing::warn!("a snapshot's staged records changed on this device since staging");
        return Err(DbError::DamagedDatabase);
    }
    Ok(())
}

/// A failure of a staged snapshot's body carries the digest of its staging
/// as the failed read left it, for its caller to tell damage on this device
/// from the snapshot's own (§19.1). When the staging can't be read back,
/// that failure is the one reported: this device's disk failed.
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
    /// The schema's verdict on its first present row in a staging file is
    /// another one: no record of the snapshot changed.
    Verdict,
}

/// Make `damage` to the staging of `tables` on the connection that has them.
#[cfg(any(test, feature = "test-utils"))]
pub(super) fn damage(
    db: &StoreSql,
    layout: &SnapshotLayout,
    tables: &StagedTables,
    damage: StagedDamage,
) -> Result<(), DbError> {
    let id = tables.id;
    // One of the staging's tables beside its rows', and the condition on its
    // rows.
    let beside = |name: &str| match tables.load {
        None => (staged_table_name(id, name), "1".to_owned()),
        Some(_) => (filed("main", name), format!("staging={id}")),
    };
    let changed = match damage {
        StagedDamage::Record => {
            let (records, of) = beside("records");
            db.execute(
                &format!(
                    "UPDATE {records} SET record=substr(record,1,1) WHERE {of} AND (section,position)=(SELECT section,position FROM {records} WHERE {of} ORDER BY section,position LIMIT 1)"
                ),
                [],
            )?
        }
        StagedDamage::Writes => {
            let (writes, of) = beside("writes");
            db.execute(&format!("UPDATE {writes} SET read_through=slot WHERE {of}"), [])?
        }
        StagedDamage::Row | StagedDamage::Verdict => {
            let mut changed = 0;
            for table in &layout.tables {
                let (rows, of) = match tables.load {
                    None => (table.staged(id), "1".to_owned()),
                    Some(_) => (table.filed("main"), format!("{}={id}", table.staging())),
                };
                let key = table.column("key");
                let (change, of) = match damage {
                    StagedDamage::Verdict => {
                        let passes = table.passes();
                        (
                            format!("UPDATE {rows} SET {passes}=1-{passes}"),
                            format!("{of} AND {}=1", table.column("present")),
                        )
                    }
                    _ => (format!("DELETE FROM {rows}"), of),
                };
                changed = db.execute(
                    &format!(
                        "{change} WHERE {of} AND {key}=(SELECT min({key}) FROM {rows} WHERE {of})"
                    ),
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
    /// Fail the next removal of the stagings that a load ends, as a disk error
    /// would: a staging file stays in the store's directory, and stagings in
    /// temporary tables keep their records until they are dropped (§16.2).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn fail_next_staging_removal(&self) -> Result<(), DbError> {
        self.call(|inner| {
            inner.inputs.files.faults.removal.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Have the next load's attach of its staging file refused as `refusal`
    /// says (§16.2).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn refuse_next_attach(&self, refusal: crate::AttachRefusal) -> Result<(), DbError> {
        self.call(move |inner| {
            *coven_foundation::locks::lock_unpoisoned(&inner.inputs.files.faults.attach) =
                Some(refusal);
            Ok::<_, DbError>(())
        })
        .await
    }
}

impl SnapshotStaging {
    /// The digest of the records it holds now (§19.1).
    pub async fn digest(&self) -> Result<StagedDigest, DbError> {
        let tables = self.tables()?.clone();
        self.database
            .call(move |inner| inner.inputs.on_staging(tables.load, |db| digest(db, &tables)))
            .await
    }
}
