//! Telling damage to a snapshot's staged records on this device from the
//! snapshot's own (§19.1): the digest of what a staging holds, and, for
//! tests, damage to it.

use super::{Phase, SnapshotStaging, StagedTables};
use coven_database_base::snapshot_error::{SnapshotError, StagedDigest};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::STAGED_WRITES;
#[cfg(any(test, feature = "test-utils"))]
use coven_database_domains::staging::snapshot_layout::staged_table_name;

/// Read back every record `tables` hold and digest them, each table's rows in
/// the order of its key, so two stagings of one body have one digest.
pub(super) fn digest(db: &StoreSql, tables: &StagedTables) -> Result<StagedDigest, DbError> {
    let mut hasher = coven_crypto::ContentHasher::new();
    let mut table = |name: &str, select: &str, params: &[&dyn sqlive::rusqlite::ToSql]| {
        hasher.update(&(name.len() as u64).to_be_bytes());
        hasher.update(name.as_bytes());
        let mut encoding = Vec::new();
        db.for_each(select, params, |row| {
            encoding.clear();
            encode(row, &mut encoding)?;
            hasher.update(&encoding);
            Ok::<_, DbError>(())
        })?;
        hasher.update(&[END_OF_TABLE]);
        Ok::<_, DbError>(())
    };
    // A table is named for its staging; the digest names it without.
    let staging = format!("_coven_staged_{}_", tables.id);
    for name in &tables.tables {
        table(&name.replacen(&staging, "", 1), &format!("SELECT * FROM {name}"), &[])?;
    }
    table(
        "_coven_snapshot_writes",
        &format!("{STAGED_WRITES} ORDER BY device,number"),
        &[&tables.id],
    )?;
    Ok(StagedDigest(*hasher.finish().as_bytes()))
}

/// Fail with `DamagedDatabase` unless the records the disk holds are the
/// ones `staging` ended with (§16.2). A staging whose stream hasn't ended
/// has no digest yet, and the load refuses it.
pub(super) fn unchanged(db: &StoreSql, staging: &SnapshotStaging) -> Result<(), DbError> {
    let (Phase::Staged { digest, .. }, Some(tables)) = (&staging.phase, &staging.tables) else {
        return Ok(());
    };
    if self::digest(db, tables)? != *digest {
        tracing::warn!("a snapshot's staged records changed on this device since staging");
        return Err(DbError::DamagedDatabase);
    }
    Ok(())
}

/// Follows a table's last row, where a further row would begin with the tag of
/// its first value.
const END_OF_TABLE: u8 = 5;

/// Add one row's values to `bytes`, each tagged with its type and text or blob
/// lengths written out, so no two rows share an encoding.
fn encode(row: &sqlive::rusqlite::Row<'_>, bytes: &mut Vec<u8>) -> Result<(), DbError> {
    use sqlive::rusqlite::types::ValueRef;
    for i in 0..row.as_ref().column_count() {
        match row.get_ref(i)? {
            ValueRef::Null => bytes.push(0),
            ValueRef::Integer(value) => {
                bytes.push(1);
                bytes.extend_from_slice(&value.to_be_bytes());
            }
            ValueRef::Real(value) => {
                bytes.push(2);
                bytes.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            ValueRef::Text(value) => encode_bytes(3, value, bytes),
            ValueRef::Blob(value) => encode_bytes(4, value, bytes),
        }
    }
    Ok(())
}

/// Add a text or a blob to `bytes`, under the `tag` of its type.
fn encode_bytes(tag: u8, value: &[u8], bytes: &mut Vec<u8>) {
    bytes.push(tag);
    bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
    bytes.extend_from_slice(value);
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
        let tables = self.tables.as_ref().map(|tables| (tables.id, tables.tables.clone()));
        let (id, tables) = tables.expect("a staging with an id holds its tables");
        self.database
            .call(move |inner| inner.inputs.write(|db, _| digest(db, &StagedTables { id, tables })))
            .await
    }
}
