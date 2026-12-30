//! Original authored plaintext, with format and keys fixed by its first upload attempt.

use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{counter, encoded};
use coven_database_base::DbError;
use coven_format::chunks::CHUNK_SIZE;
use coven_format::sealed_write::WriteObjectPrefix;
use coven_format::write_stream::{PartHeader, WriteHeaderFrame};
use coven_foundation::id_source::DeviceId;
use coven_merge::WriteId;
use sqlive::rusqlite::params;
use std::collections::BTreeSet;
use std::rc::Rc;

/// A waiting write's plaintext, fixed at commit, read under one committed
/// reader transaction.
pub struct UploadPlaintext<'a> {
    /// Identity, causality and the audience stream boundaries.
    pub header: WriteHeaderFrame,
    /// The exact plaintext header frame, sealed as one chunk.
    pub header_frame: Vec<u8>,
    /// Each audience's record stream, in header order, cut into 64 KiB chunks.
    pub parts: UploadParts<'a>,
}

/// A captured write ready to seal. Sealing and transport belong to sync;
/// these are its input streams and the keys it seals with.
pub struct WaitingUpload<'a> {
    /// The plaintext fixed at commit.
    pub plaintext: UploadPlaintext<'a>,
    /// Format and keys fixed by the first attempt.
    pub keys: WriteObjectPrefix,
}

/// A captured queue prefix whose writes all have their first-attempt keys
/// fixed, in queue order. Only `StoreDatabase::prepare_uploads`
/// makes one, and `StoreDatabase::read_uploads` reads its
/// writes' plaintext.
pub struct PreparedUploads {
    writes: Vec<PreparedUpload>,
}

/// One captured write: its queue row and the keys it seals with.
struct PreparedUpload {
    pub rowid: i64,
    pub write: WriteId,
    pub keys: WriteObjectPrefix,
}

impl PreparedUploads {
    /// How many writes the prefix captured.
    pub fn len(&self) -> usize {
        self.writes.len()
    }

    /// Whether the prefix captured no write.
    pub fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }
}

/// A queue read failed in the database or in its consumer.
#[derive(Debug, thiserror::Error)]
#[cfg(any(test, feature = "test-utils"))]
pub enum UploadReadError<E> {
    /// Reading the committed queue state failed.
    #[error(transparent)]
    Database(#[from] DbError),
    /// The consumer failed while reading or using the stream.
    #[error("upload consumer: {0}")]
    Consumer(E),
}

#[cfg(any(test, feature = "test-utils"))]
impl<E: coven_foundation::task::CarriesBug> coven_foundation::task::CarriesBug
    for UploadReadError<E>
{
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Database(error) => error.bug(),
            Self::Consumer(error) => error.bug(),
        }
    }
}

/// An incremental SQLite BLOB reader. It never collects the waiting write.
#[derive(Clone)]
pub struct UploadBytes<'a> {
    blob: Rc<sqlive::rusqlite::blob::Blob<'a>>,
    offset: usize,
    end: usize,
}

impl<'a> UploadBytes<'a> {
    /// The bytes of `blob`, read as they are needed.
    pub fn new(blob: sqlive::rusqlite::blob::Blob<'a>) -> Self {
        let end = blob.len();
        Self { blob: Rc::new(blob), offset: 0, end }
    }

    fn read(&self, offset: usize, length: usize) -> Result<Vec<u8>, DbError> {
        self.check_length(offset, length)?;
        let mut bytes = vec![0; length];
        self.blob.read_at_exact(&mut bytes, offset)?;
        Ok(bytes)
    }

    fn check_length(&self, offset: usize, length: usize) -> Result<(), DbError> {
        if offset > self.end || length > self.end - offset {
            return Err(DbError::Invariant {
                what: "upload reads stay inside the queued plaintext",
            });
        }
        Ok(())
    }
}

impl Iterator for UploadBytes<'_> {
    type Item = Result<Vec<u8>, DbError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.offset == self.end {
            return None;
        }
        let length = (self.end - self.offset).min(CHUNK_SIZE);
        let result = self.read(self.offset, length);
        self.offset = if result.is_ok() { self.offset + length } else { self.end };
        Some(result)
    }
}

/// Audience stream descriptors paired with their bounded plaintext readers.
#[derive(Clone)]
pub struct UploadParts<'a> {
    bytes: UploadBytes<'a>,
    headers: std::vec::IntoIter<PartHeader>,
}

impl<'a> Iterator for UploadParts<'a> {
    type Item = (PartHeader, UploadBytes<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let header = self.headers.next()?;
        let offset = self.bytes.offset;
        self.bytes.offset += header.plaintext_length as usize;
        Some((
            header,
            UploadBytes { blob: self.bytes.blob.clone(), offset, end: self.bytes.offset },
        ))
    }
}

impl UploadParts<'_> {
    /// Each part's authorship root (D11), read from the queued plaintext
    /// without consuming these streams. `hasher` gives the keyed leaf hasher
    /// of a part, by its index in header order, under its first-attempt key.
    pub fn roots<E: From<DbError> + From<coven_format::Error>>(
        &self,
        mut hasher: impl FnMut(usize, &PartHeader) -> Result<coven_crypto::AuthorshipHasher, E>,
    ) -> Result<Vec<[u8; 32]>, E> {
        let mut roots = Vec::new();
        for (index, (header, bytes)) in self.clone().enumerate() {
            let hasher = hasher(index, &header)?;
            let mut builder = coven_format::authorship::RootBuilder::new(&hasher);
            part_frames::<E>(header, bytes, |frame| {
                let record = match &frame {
                    coven_format::dismissal::WriteFrame::Change(row) => {
                        coven_format::write::PartRecord::Change(row)
                    }
                    coven_format::dismissal::WriteFrame::Execution(execution) => {
                        coven_format::write::PartRecord::Execution(execution)
                    }
                    coven_format::dismissal::WriteFrame::Dismissal(_) => return Ok(()),
                };
                for leaf in coven_format::authorship::record_leaves(record) {
                    builder.push(&leaf)?;
                }
                Ok(())
            })?;
            roots.push(builder.finish());
        }
        Ok(roots)
    }
}

/// Pass each frame of one queued part, whose stream `header` describes and
/// `bytes` reads, to `consume`.
pub fn part_frames<E: From<DbError> + From<coven_format::Error>>(
    header: PartHeader,
    mut bytes: UploadBytes<'_>,
    consume: impl FnMut(coven_format::dismissal::WriteFrame) -> Result<(), E>,
) -> Result<(), E> {
    coven_format::write_stream::visit_part::<E>(
        header,
        |chunk| {
            let plain = bytes.next().ok_or(DbError::DamagedDatabase)??;
            if plain.len() != chunk.len() {
                return Err(DbError::DamagedDatabase.into());
            }
            chunk.copy_from_slice(&plain);
            Ok(())
        },
        consume,
    )
}

/// A write waiting in `_coven_uploads`: its row, its id, and the keys its
/// first attempt fixed, when that is known.
pub struct QueueEntry {
    rowid: i64,
    write: WriteId,
    keys: Option<Vec<u8>>,
}

impl QueueEntry {
    /// An entry selected as `rowid,device,number` from `_coven_uploads`,
    /// then its upload keys' `sealing_keys`, or NULL for none known.
    pub fn read(row: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<Self> {
        Ok(Self {
            rowid: row.get(0)?,
            write: WriteId { device: row.get::<_, DeviceId>(1)?, number: counter(row.get(2)?)? },
            keys: row.get(3)?,
        })
    }
}

/// The oldest queued write.
#[cfg(any(test, feature = "test-utils"))]
pub fn oldest(database: &StoreSql) -> Result<Option<QueueEntry>, DbError> {
    Ok(database
        .query(
            "SELECT u.rowid,u.device,u.number,k.sealing_keys FROM _coven_uploads u LEFT JOIN _coven_upload_keys k ON k.device=u.device AND k.number=u.number ORDER BY u.rowid LIMIT 1",
            [],
            QueueEntry::read,
        )?
        .pop())
}

/// The oldest waiting write and the keys its first attempt fixed, if any.
#[cfg(any(test, feature = "test-utils"))]
pub fn oldest_keys(
    database: &StoreSql,
) -> Result<Option<(WriteId, Option<WriteObjectPrefix>)>, DbError> {
    let Some(entry) = oldest(database)? else {
        return Ok(None);
    };
    let keys =
        entry.keys.as_deref().map(WriteObjectPrefix::decode).transpose().map_err(DbError::from)?;
    Ok(Some((entry.write, keys)))
}

/// The header, records and bytes of the queued write at `rowid`.
pub fn plaintext<'a>(
    database: &'a StoreSql,
    rowid: i64,
    write: WriteId,
) -> Result<(WriteHeaderFrame, Vec<u8>, UploadBytes<'a>), DbError> {
    let mut bytes =
        UploadBytes::new(database.open_blob("_coven_uploads", "record", rowid, true)?);
    let prefix = bytes.read(0, coven_format::FRAME_PREFIX_LEN)?;
    let length = encoded(coven_format::frame_length(&prefix))?;
    let header_frame = bytes.read(0, length)?;
    let header = encoded(WriteHeaderFrame::decode(&header_frame))?;
    let total =
        header.parts.iter().try_fold(length as u64, |n, p| n.checked_add(p.plaintext_length));
    if total != Some(bytes.end as u64) || header.header.position != write {
        return Err(DbError::DamagedDatabase);
    }
    bytes.offset = length;
    Ok((header, header_frame, bytes))
}

/// Pass the oldest upload's plaintext to `consume`.
#[cfg(any(test, feature = "test-utils"))]
pub fn read<R, E>(
    database: &StoreSql,
    consume: impl FnOnce(UploadPlaintext<'_>) -> Result<R, E>,
) -> Result<Option<R>, UploadReadError<E>> {
    let Some(entry) = oldest(database)? else {
        return Ok(None);
    };
    consume(read_plaintext(database, entry.rowid, entry.write)?)
        .map(Some)
        .map_err(UploadReadError::Consumer)
}

/// The plaintext of the queued write at `rowid`.
pub fn read_plaintext<'a>(
    database: &'a StoreSql,
    rowid: i64,
    write: WriteId,
) -> Result<UploadPlaintext<'a>, DbError> {
    let (header, header_frame, bytes) = plaintext(database, rowid, write)?;
    let parts = UploadParts { bytes, headers: header.parts.clone().into_iter() };
    Ok(UploadPlaintext { header, header_frame, parts })
}

/// The queued writes of `device` up to number `through`.
pub fn batch(
    database: &StoreSql,
    device: DeviceId,
    through: u64,
) -> Result<Vec<QueueEntry>, DbError> {
    Ok(database.query(
        "SELECT u.rowid,u.device,u.number,k.sealing_keys FROM _coven_uploads u
        LEFT JOIN _coven_upload_keys k ON k.device=u.device AND k.number=u.number
        WHERE u.device=?1 AND u.number<=?2 ORDER BY u.number",
        params![device, through.to_be_bytes()],
        QueueEntry::read,
    )?)
}

/// Fix the keys of every write in `device`'s queue through `through` that
/// has none yet, keeping the keys earlier attempts fixed.
pub fn prepare_batch<E: From<DbError> + From<coven_format::Error>>(
    database: &mut StoreSql,
    device: DeviceId,
    through: u64,
    mut select: impl FnMut(&WriteHeaderFrame) -> Result<WriteObjectPrefix, E>,
) -> Result<PreparedUploads, E> {
    let mut writes = Vec::new();
    let mut selected = Vec::new();
    for entry in batch(database, device, through)? {
        let keys = match entry.keys {
            Some(keys) => WriteObjectPrefix::decode(&keys).map_err(DbError::from)?,
            None => {
                let (header, _, _) = plaintext(database, entry.rowid, entry.write)?;
                let keys = select(&header)?;
                selected.push((entry.write, keys.encode()?));
                keys
            }
        };
        writes.push(PreparedUpload { rowid: entry.rowid, write: entry.write, keys });
    }
    if !selected.is_empty() {
        database.stream_transaction(|database| {
            for (write, keys) in selected {
                keep_keys(database, write, &keys)?;
            }
            Ok::<_, DbError>(())
        })?;
    }
    Ok(PreparedUploads { writes })
}

/// Fix the keys a queued write is sealed with, at its first attempt.
pub fn keep_keys(database: &StoreSql, write: WriteId, keys: &[u8]) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO _coven_upload_keys(device,number,sealing_keys) VALUES(?1,?2,?3)",
        params![write.device, write.number.to_be_bytes(), keys],
    )?;
    Ok(())
}

/// Read each prepared write's plaintext, with the keys it seals with.
pub fn read_batch<E: From<DbError>>(
    database: &StoreSql,
    prepared: PreparedUploads,
    mut consume: impl FnMut(WaitingUpload<'_>) -> Result<(), E>,
) -> Result<(), E> {
    for PreparedUpload { rowid, write, keys } in prepared.writes {
        consume(WaitingUpload { plaintext: read_plaintext(database, rowid, write)?, keys })?;
    }
    Ok(())
}

/// Queue this device's write `write`, its plaintext `record` fixed at
/// commit, to wait for its upload, with the rows its dismissals name,
/// `dismissed`.
pub fn queue<'a>(
    database: &StoreSql,
    write: WriteId,
    record: &[u8],
    changed: impl IntoIterator<Item = &'a coven_merge::RowId>,
    dismissed: impl IntoIterator<Item = &'a coven_merge::RowId>,
) -> Result<(), DbError> {
    let number = write.number.to_be_bytes();
    database.execute(
        "INSERT INTO _coven_uploads(device,number,record) VALUES(?1,?2,?3)",
        params![write.device, number.as_slice(), record],
    )?;
    for row in changed {
        database.execute(
            "INSERT INTO _coven_queued_rows(device,number,table_name,key,audience) VALUES(?1,?2,?3,?4,?5)",
            params![write.device, number.as_slice(), row.table, row.key, &row.audience],
        )?;
    }
    for row in dismissed {
        database.execute(
            "INSERT INTO _coven_queued_dismissals(device,number,table_name,key,audience) VALUES(?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
            params![write.device, number.as_slice(), row.table, row.key, &row.audience],
        )?;
    }
    Ok(())
}

/// The rows that this device's queued write `write` changes, as it names them.
pub fn changed(database: &StoreSql, write: WriteId) -> Result<Vec<coven_merge::RowId>, DbError> {
    Ok(database.query(
        "SELECT table_name,key,audience FROM _coven_queued_rows WHERE device=?1 AND number=?2",
        params![write.device, write.number.to_be_bytes().as_slice()],
        coven_database_base::row_queries::read_identity,
    )?)
}

/// The writes of `device` that wait for their slot, oldest first, its migration
/// writes left out.
pub fn unsent(database: &StoreSql, device: DeviceId) -> Result<Vec<WriteId>, DbError> {
    Ok(database.query(
        &format!(
            "SELECT u.number FROM _coven_uploads u JOIN _coven_writes w ON {WRITE_DEVICE_SQL}=u.device AND w.number=u.number
             WHERE u.device=?1 AND w.slot IS NULL
               AND NOT EXISTS(SELECT 1 FROM _coven_migration_writes m WHERE m.device=u.device AND m.number=u.number)
             ORDER BY u.number"
        ),
        [device],
        |r| Ok(WriteId { device, number: counter(r.get(0)?)? }),
    )?)
}

/// The rows the dismissals of this device's queued write `write` name.
pub fn dismissed(database: &StoreSql, write: WriteId) -> Result<Vec<coven_merge::RowId>, DbError> {
    Ok(database.query(
        "SELECT table_name,key,audience FROM _coven_queued_dismissals WHERE device=?1 AND number=?2",
        params![write.device, write.number.to_be_bytes().as_slice()],
        coven_database_base::row_queries::read_identity,
    )?)
}

/// Whether any write is queued: in the queue, and in no slot yet.
pub fn waiting(database: &StoreSql) -> Result<bool, DbError> {
    Ok(database.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM _coven_uploads u JOIN _coven_writes w ON {WRITE_DEVICE_SQL}=u.device AND w.number=u.number WHERE w.slot IS NULL)"),
        [],
        |r| r.get(0),
    )?)
}

/// The writes `device`'s landed claim `claim` carried leave the queue.
pub fn forget_claimed(database: &StoreSql, device: DeviceId, claim: u64) -> Result<(), DbError> {
    database.execute(
        "DELETE FROM _coven_uploads WHERE device=?1 AND number IN
         (SELECT number FROM _coven_upload_claims WHERE device=?1 AND claim=?2)",
        params![device, claim.to_be_bytes().as_slice()],
    )?;
    Ok(())
}

/// The header of this device's write `write` while it waits in the queue.
pub fn queued(database: &StoreSql, write: WriteId) -> Result<Option<WriteHeaderFrame>, DbError> {
    Ok(record(database, write)?.map(|record| record.header))
}

/// The plaintext of this device's write `write` while it waits in the queue.
pub fn record<'a>(
    database: &'a StoreSql,
    write: WriteId,
) -> Result<Option<UploadPlaintext<'a>>, DbError> {
    let Some(rowid) = database
        .query(
            "SELECT rowid FROM _coven_uploads WHERE device=?1 AND number=?2",
            params![write.device, write.number.to_be_bytes()],
            |r| r.get::<_, i64>(0),
        )?
        .pop()
    else {
        return Ok(None);
    };
    Ok(Some(read_plaintext(database, rowid, write)?))
}

/// The writes that `device`'s claim `claim` carries, oldest first.
pub fn claimed(database: &StoreSql, device: DeviceId, claim: u64) -> Result<Vec<WriteId>, DbError> {
    Ok(database.query(
        "SELECT number FROM _coven_upload_claims WHERE device=?1 AND claim=?2 ORDER BY number",
        params![device, claim.to_be_bytes().as_slice()],
        |r| Ok(WriteId { device, number: counter(r.get(0)?)? }),
    )?)
}

/// The queued writes of `device` that have no slot.
pub fn unslotted(database: &StoreSql, device: DeviceId) -> Result<BTreeSet<WriteId>, DbError> {
    Ok(database
        .query(
            &format!(
                "SELECT u.number FROM _coven_uploads u JOIN _coven_writes w ON {WRITE_DEVICE_SQL}=u.device AND w.number=u.number
                 WHERE u.device=?1 AND w.slot IS NULL"
            ),
            [device],
            |r| Ok(WriteId { device, number: counter(r.get(0)?)? }),
        )?
        .into_iter()
        .collect())
}

/// Read every waiting plaintext, including attempted entries.
/// The caller holds a reader transaction for a consistent queue view.
pub fn each_plaintext(
    database: &StoreSql,
    mut consume: impl FnMut(WriteHeaderFrame, UploadParts<'_>) -> Result<(), DbError>,
) -> Result<(), DbError> {
    let entries = database.query(
        "SELECT rowid,device,number,NULL FROM _coven_uploads ORDER BY rowid",
        [],
        QueueEntry::read,
    )?;
    for entry in entries {
        let UploadPlaintext { header, parts, .. } =
            read_plaintext(database, entry.rowid, entry.write)?;
        consume(header, parts)?;
    }
    Ok(())
}

/// Prepare the queued writes that `select` picks for upload.
#[cfg(any(test, feature = "test-utils"))]
pub fn prepare(
    database: &mut StoreSql,
    call: &coven_database_base::store_call::StoreCall<'_>,
    log: &coven_database_base::StoreState,
    select: impl FnOnce(
        &coven_database_base::StoreState,
        u32,
        &WriteHeaderFrame,
    ) -> Result<WriteObjectPrefix, DbError>,
) -> Result<Option<WriteId>, DbError> {
    database.stream_transaction(|database| {
        let Some(entry) = oldest(database)? else {
            return Ok(None);
        };
        if entry.keys.is_some() {
            return Ok(Some(entry.write));
        }
        let (header, _, _) = plaintext(database, entry.rowid, entry.write)?;
        let keys = select(
            log,
            coven_database_base::transaction_constants::schema_version(database, call)?,
            &header,
        )?;
        if keys.part_keys.len() != header.parts.len() {
            return Err(DbError::Invariant { what: "sealing selects one key per write part" });
        }
        keep_keys(database, entry.write, &keys.encode()?)?;
        Ok(Some(entry.write))
    })
}

/// The first own queued write at or before `through` not yet confirmed
/// stored. A snapshot covering own writes through `through` is sent only
/// once this is none: capture may precede confirmation, but neither settles
/// a queue slot (§16.1).
pub fn unconfirmed(db: &StoreSql, through: WriteId) -> Result<Option<WriteId>, DbError> {
    Ok(db
        .query(
            &format!("SELECT u.number FROM _coven_uploads u JOIN _coven_writes w ON {WRITE_DEVICE_SQL}=u.device AND w.number=u.number WHERE u.device=?1 AND u.number<=?2 AND w.slot IS NULL ORDER BY u.number LIMIT 1"),
            params![
                through.device,
                through.number.to_be_bytes().as_slice()
            ],
            |r| {
                Ok(WriteId {
                    device: through.device,
                    number: counter(r.get(0)?)?,
                })
            },
        )?
        .pop())
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_uploads SELECT device,n,zeroblob(256) FROM fixture;
         INSERT INTO _coven_upload_keys SELECT device,n,zeroblob(32) FROM fixture;
         INSERT INTO _coven_queued_dismissals SELECT device,n,tab,key,audience FROM fixture;
         INSERT INTO _coven_queued_rows SELECT device,n,tab,key,audience FROM fixture;",
    )
    .unwrap();
}

/// Empty the record of the newest queued write, as damage would.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_newest_record(db: &StoreSql) {
    db.execute(
        "UPDATE _coven_uploads SET record=x'' WHERE rowid=(SELECT max(rowid) FROM _coven_uploads)",
        [],
    )
    .unwrap();
}

/// Empty the upload queue, as though every write in it were sent.
#[cfg(any(test, feature = "test-utils"))]
pub fn empty_queue(db: &StoreSql) {
    db.execute("DELETE FROM _coven_uploads", []).unwrap();
}

/// App SQL that would delete from the upload queue.
#[cfg(any(test, feature = "test-utils"))]
pub const APP_QUEUE_DELETE: &str = "DELETE FROM _coven_uploads";

/// App SQL that would add to the upload queue.
#[cfg(any(test, feature = "test-utils"))]
pub const APP_QUEUE_INSERT: &str =
    "INSERT INTO _coven_uploads(device,number,record) VALUES(x'',x'',x'')";

#[cfg(test)]
#[path = "upload_tests.rs"]
mod tests;
