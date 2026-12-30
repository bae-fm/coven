//! Fallible SQL reads behind the merge decoder's immutable metadata oracle.
use crate::internal_schema::WRITE_DEVICE_SQL;
use crate::sqlite::StoreSql;
use crate::{
    write_encoding::{counter, decoded, slot_counter},
    DbError,
};
use coven_merge::{MergeError, Slot, Timestamp, WriteId, WriteOracle};
use sqlive::rusqlite::params;

/// A record decoded against write metadata failed: reading the metadata
/// failed, or the record failed the format's or the merge's checks. The
/// caller decides what a failed check means for the record it read.
#[derive(Debug)]
pub enum MetadataFailure {
    /// The store's database failed.
    Database(DbError),
    /// A stored record didn't decode.
    Format(coven_format::Error),
}
impl MetadataFailure {
    /// The failure of a record coven stored itself.
    pub fn stored(self) -> DbError {
        match self {
            Self::Database(error) => error,
            Self::Format(error) => error.into(),
        }
    }
    /// The failure of a record a snapshot carried (§16.2).
    pub fn snapshot(self) -> DbError {
        match self {
            Self::Database(error) => error,
            Self::Format(error) => crate::SnapshotError::Format(error).into(),
        }
    }
}
impl From<DbError> for MetadataFailure {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}
impl From<coven_format::Error> for MetadataFailure {
    fn from(error: coven_format::Error) -> Self {
        Self::Format(error)
    }
}
impl From<MergeError> for MetadataFailure {
    fn from(error: MergeError) -> Self {
        Self::Format(coven_format::Error::Merge(error))
    }
}

/// A write coven applied, as its `_coven_writes` row holds it.
#[derive(Clone, Debug)]
pub struct StoredWrite {
    /// The write's place in the order this device recorded them.
    pub ordinal: i64,
    /// The write's timestamp.
    pub timestamp: Timestamp,
    /// The newest slot its author had applied.
    pub read_through: u64,
    /// The slot the write landed in, if it has.
    pub slot: Option<Slot>,
    /// The schema version its author made it at.
    pub schema_version: u32,
}

/// The number of `device`'s newest write in `_coven_writes`, if it has one.
pub fn newest_number(
    db: &StoreSql,
    device: coven_foundation::id_source::DeviceId,
) -> Result<Option<u64>, DbError> {
    let newest: Option<Vec<u8>> = db.query_row(
        &format!("SELECT max(number) FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1"),
        [device],
        |r| r.get(0),
    )?;
    Ok(newest.map(counter).transpose()?)
}

/// Whether `write` landed: a write of its device numbered at or above it
/// landed. A device's writes land in the order it numbered them, and this
/// device keeps each device's last landed write's entry, whatever else it
/// forgot (§16.7).
pub fn landed(db: &StoreSql, write: WriteId) -> Result<bool, DbError> {
    Ok(db.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number>=?2 AND slot IS NOT NULL)"
        ),
        params![write.device, write.number.to_be_bytes().as_slice()],
        |r| r.get(0),
    )?)
}

/// Whether `write` landed before `landing`, the write being judged: a write
/// of its device numbered at or above it landed, other than `landing`. A
/// device's writes land in the order it numbered them, so its later writes'
/// landing shows its own (§6.3, §9.5).
pub fn landed_before(db: &StoreSql, write: WriteId, landing: WriteId) -> Result<bool, DbError> {
    Ok(db.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number>=?2 AND slot IS NOT NULL AND NOT ({WRITE_DEVICE_SQL}=?3 AND number=?4))"
        ),
        params![
            write.device,
            write.number.to_be_bytes().as_slice(),
            landing.device,
            landing.number.to_be_bytes().as_slice()
        ],
        |r| r.get(0),
    )?)
}

/// The last write of `write`'s device that landed numbered below it, if one
/// did. Its device's writes land in number order and its last landed
/// write's entry stays (§16.7), so for a write landing for the first time
/// this is that last write; for one a reload stages again, the nearest
/// earlier write this device keeps.
pub fn landed_below(db: &StoreSql, write: WriteId) -> Result<Option<StoredWrite>, DbError> {
    Ok(db
        .query(
            &format!("SELECT id,timestamp,read_through,slot,schema_version FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number<?2 AND slot IS NOT NULL ORDER BY number DESC LIMIT 1"),
            params![write.device, write.number.to_be_bytes().as_slice()],
            stored,
        )?
        .pop())
}

/// Whether a write of `write`'s device numbered above it landed before
/// `slot`: then `write` landed before `slot` too, since a device's writes
/// land in number order, and `slot` repeats it (§16.7).
pub fn later_landed_before(
    db: &StoreSql,
    write: WriteId,
    slot: coven_merge::Slot,
) -> Result<bool, DbError> {
    Ok(db.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number>?2 AND slot<?3)"
        ),
        params![
            write.device,
            write.number.to_be_bytes().as_slice(),
            slot.get().to_be_bytes().as_slice()
        ],
        |r| r.get(0),
    )?)
}

/// `device`'s last landed write and its `read_through`, if one landed. A
/// device numbers its writes as it commits them and they land in that order,
/// so its landed write with the greatest number landed last; its applied
/// slot never goes back, so that write read furthest (§6.3, §7.1).
pub fn last_landed(
    db: &StoreSql,
    device: coven_foundation::id_source::DeviceId,
) -> Result<Option<(WriteId, u64)>, DbError> {
    Ok(db
        .query(
            &format!("SELECT number,read_through FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND slot IS NOT NULL ORDER BY number DESC LIMIT 1"),
            [device],
            |r| Ok((WriteId { device, number: counter(r.get(0)?)? }, counter(r.get(1)?)?)),
        )?
        .pop())
}

/// `device`'s first write still queued and its `read_through`, if one waits
/// for a slot (§6.2). Each write after it read no less.
pub fn first_queued(
    db: &StoreSql,
    device: coven_foundation::id_source::DeviceId,
) -> Result<Option<(WriteId, u64)>, DbError> {
    Ok(db
        .query(
            &format!("SELECT number,read_through FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND slot IS NULL ORDER BY number LIMIT 1"),
            [device],
            |r| Ok((WriteId { device, number: counter(r.get(0)?)? }, counter(r.get(1)?)?)),
        )?
        .pop())
}

/// `id`'s row in `_coven_writes`, if coven has stored it.
pub fn stored_write(db: &StoreSql, id: WriteId) -> Result<Option<StoredWrite>, DbError> {
    let mut rows = db.query(
        &format!(
            "SELECT id,timestamp,read_through,slot,schema_version FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number=?2"
        ),
        params![id.device, id.number.to_be_bytes().as_slice()],
        stored,
    )?;
    Ok(rows.pop())
}

/// An entry selected as `id,timestamp,read_through,slot,schema_version`.
pub fn stored(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<StoredWrite> {
    Ok(StoredWrite {
        ordinal: r.get(0)?,
        timestamp: decoded(coven_format::merge_fields::decode_timestamp(&r.get::<_, Vec<u8>>(1)?))?,
        read_through: counter(r.get(2)?)?,
        slot: r.get::<_, Option<Vec<u8>>>(3)?.map(slot_counter).transpose()?,
        schema_version: r.get(4)?,
    })
}

/// The metadata of the writes coven applied, read from `_coven_writes`.
pub struct DatabaseMetadata<'a> {
    db: &'a StoreSql,
}
impl<'a> DatabaseMetadata<'a> {
    /// The writes' metadata on `db`.
    pub fn new(db: &'a StoreSql) -> Self {
        Self { db }
    }
}
impl WriteOracle for DatabaseMetadata<'_> {
    type Error = MetadataFailure;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, MetadataFailure> {
        Ok(stored_write(self.db, id)?.map(|w| w.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, MetadataFailure> {
        let reader_write =
            stored_write(self.db, reader)?.ok_or(MergeError::MissingWrite(reader))?;
        let slot = stored_write(self.db, earlier)?.and_then(|w| w.slot);
        Ok(coven_merge::had_read(reader, reader_write.read_through, earlier, slot))
    }
}
