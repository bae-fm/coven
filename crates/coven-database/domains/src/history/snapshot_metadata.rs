//! The decoder's oracle reads only identities carried by this snapshot.

use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{counter, decoded, encoded, slot_counter};
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::DbError;
use coven_format::{merge_fields, snapshot::WriteSlots, snapshot_rows::AppliedWrite};
use coven_foundation::id_source::DeviceId;
use coven_merge::{MergeError, Timestamp, WriteId, WriteOracle};
use sqlive::rusqlite::types::ToSqlOutput;
use sqlive::rusqlite::{params, params_from_iter};
use std::cell::RefCell;
use std::collections::BTreeMap;

/// Section 1 supplies causal metadata for every consumed write, including
/// writes whose rows were excluded. Losses name these writes without repeating
/// their headers or supplying additional oracle entries.
pub struct SnapshotMetadata<'a> {
    database: &'a StoreSql,
    /// The snapshot staged under this number on the input connection, or 0
    /// for the one snapshot a loading transaction installs at a time.
    source: i64,
    /// The applied writes read so far, so a decoder naming the same writes
    /// in many records reads each once. A staged write never changes. This
    /// holds at most the snapshot's writes, a few counters each; staging
    /// makes one oracle per batch.
    read: RefCell<BTreeMap<WriteId, AppliedWrite>>,
    /// The number of the last applied write of each device asked for so far,
    /// or none for a device that has none. Section 0 ends before the first
    /// record that asks for one, so a number read here stays the last.
    last: RefCell<BTreeMap<DeviceId, Option<u64>>>,
}

/// The applied writes of the snapshot staged as `?1`, as [`applied`] reads
/// them.
pub const STAGED_WRITES: &str = "SELECT device,number,timestamp,read_through,slot,schema_version FROM temp._coven_snapshot_writes WHERE source=?1";

/// Keep an applied write with the snapshot staged as `?1`; the values after it
/// are the write's, as [`stored`] gives them.
pub const STAGE_WRITE: &str = "INSERT INTO temp._coven_snapshot_writes(source,device,number,timestamp,read_through,slot,schema_version) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING";

/// The source of the snapshot a loading transaction is installing.
pub const INSTALLING: i64 = 0;

/// Create the table of staged snapshots' applied writes, in the connection's
/// temporary storage.
pub fn create_table(db: &StoreSql) -> Result<(), DbError> {
    Ok(db.batch("CREATE TEMP TABLE _coven_snapshot_writes(source INTEGER NOT NULL,device BLOB NOT NULL,number BLOB NOT NULL,timestamp BLOB NOT NULL,read_through BLOB NOT NULL,slot BLOB NOT NULL,schema_version INTEGER NOT NULL,PRIMARY KEY(source,device,number)) WITHOUT ROWID")?)
}

/// Forget the applied writes of the snapshot staged as `source`.
pub fn remove(db: &StoreSql, source: i64) -> Result<(), DbError> {
    db.execute("DELETE FROM temp._coven_snapshot_writes WHERE source=?1", [source])?;
    Ok(())
}

impl<'a> SnapshotMetadata<'a> {
    /// The applied writes' metadata on `database`.
    pub fn new(database: &'a StoreSql) -> Self {
        Self::staged(database, INSTALLING)
    }

    /// The applied writes of the snapshot staged as `source` (§16.2).
    pub fn staged(database: &'a StoreSql, source: i64) -> Self {
        Self {
            database,
            source,
            read: RefCell::new(BTreeMap::new()),
            last: RefCell::new(BTreeMap::new()),
        }
    }

    /// Keep `write`'s metadata, which another file of the snapshot may have
    /// given already. One that differs from what the device keeps is refused.
    pub fn put(&self, write: &AppliedWrite) -> Result<(), DbError> {
        crate::merge::write_commit::retain_metadata(self.database, write)?;
        self.stage(write)
    }
    /// Keep `write`'s metadata with a snapshot being staged, whose decoder
    /// refuses a repeated write.
    pub fn stage(&self, write: &AppliedWrite) -> Result<(), DbError> {
        let source = ToSqlOutput::from(self.source);
        let values = std::iter::once(source).chain(stored(write)?);
        self.database.execute(STAGE_WRITE, params_from_iter(values))?;
        Ok(())
    }

    /// Read what the writes `timed` and `landed` are asked for when a record
    /// that names them is checked: the metadata of the first, and whether the
    /// others landed.
    pub fn read_ahead(
        &self,
        timed: impl IntoIterator<Item = WriteId>,
        landed: impl IntoIterator<Item = WriteId>,
    ) -> Result<ReadWrites, DbError> {
        Ok(ReadWrites {
            writes: timed
                .into_iter()
                .map(|id| Ok((id, self.read(id)?)))
                .collect::<Result<_, DbError>>()?,
            last: landed
                .into_iter()
                .map(|id| Ok((id.device, self.last(id.device)?)))
                .collect::<Result<_, DbError>>()?,
        })
    }

    /// The metadata of the write `id`.
    pub fn read(&self, id: WriteId) -> Result<Option<AppliedWrite>, DbError> {
        if let Some(write) = self.read.borrow().get(&id) {
            return Ok(Some(write.clone()));
        }
        let row = self.database.query(
            &format!("{STAGED_WRITES} AND device=?2 AND number=?3"),
            params![self.source, id.device, id.number.to_be_bytes().as_slice()],
            applied,
        )?;
        let write = row.into_iter().next();
        if let Some(write) = &write {
            self.read.borrow_mut().insert(id, write.clone());
        }
        Ok(write)
    }

    /// Whether the snapshot covers `write`: its section 0 holds a write of
    /// `write`'s device numbered at or above it. Section 0 keeps each
    /// device's last write through coverage, and a device's writes land in
    /// the order it numbered them (coven.md §16.7).
    pub fn covers(&self, write: WriteId) -> Result<bool, DbError> {
        Ok(self.last(write.device)? >= Some(write.number))
    }

    /// The number of `device`'s last applied write, if it has one.
    fn last(&self, device: DeviceId) -> Result<Option<u64>, DbError> {
        if let Some(last) = self.last.borrow().get(&device) {
            return Ok(*last);
        }
        let last = self
            .database
            .query(
                "SELECT number FROM temp._coven_snapshot_writes WHERE source=?1 AND device=?2 ORDER BY number DESC LIMIT 1",
                params![self.source, device],
                |r| counter(r.get(0)?),
            )?
            .pop();
        self.last.borrow_mut().insert(device, last);
        Ok(last)
    }

    /// Refuse an applied write outside the snapshot's coverage, or one not
    /// stamped after every write it had read: each in a slot up to its
    /// `read_through`, and each earlier write of its own device (§7.2).
    ///
    /// A library's history can hold tens of thousands of writes, so each
    /// write is read once: in slot order, the latest stamp up to each slot
    /// answers what a write that read through that slot had read, and in
    /// each device's number order, the latest stamp so far answers its
    /// earlier writes. This holds the snapshot's writes, a few counters each.
    pub fn validate(&self, covers: u64) -> Result<(), DbError> {
        let writes = self.database.query(
            &format!("{STAGED_WRITES} ORDER BY device,number"),
            [self.source],
            applied,
        )?;
        let mut by_slot: Vec<(u64, Timestamp)> =
            writes.iter().map(|write| (write.slot.get(), write.timestamp)).collect();
        by_slot.sort_unstable();
        let latest_by_slot: Vec<Timestamp> = by_slot
            .iter()
            .scan(None, |latest: &mut Option<Timestamp>, (_, stamp)| {
                let next = latest.map_or(*stamp, |latest| latest.max(*stamp));
                *latest = Some(next);
                Some(next)
            })
            .collect();
        let mut own: Option<(DeviceId, Timestamp)> = None;
        for write in &writes {
            let (slot, through) = (write.slot.get(), write.read_through);
            if slot == 0 || slot > covers || through >= slot {
                return Err(invalid("applied write is outside snapshot coverage"));
            }
            let read = by_slot
                .partition_point(|(slot, _)| *slot <= through)
                .checked_sub(1)
                .map(|last| latest_by_slot[last]);
            let earlier =
                own.filter(|(device, _)| *device == write.id.device).map(|(_, stamp)| stamp);
            if read.max(earlier) >= Some(write.timestamp) {
                return Err(SnapshotError::Format(coven_format::Error::Merge(
                    MergeError::CausalTimestamp(write.id),
                ))
                .into());
            }
            own = Some((
                write.id.device,
                earlier.map_or(write.timestamp, |earlier| earlier.max(write.timestamp)),
            ));
        }
        Ok(())
    }
}

/// The values of `write` in the columns that [`STAGED_WRITES`] selects.
pub fn stored(write: &AppliedWrite) -> Result<[ToSqlOutput<'static>; 6], DbError> {
    let bytes = |bytes: Vec<u8>| ToSqlOutput::Owned(bytes.into());
    Ok([
        bytes(write.id.device.0.to_be_bytes().to_vec()),
        bytes(write.id.number.to_be_bytes().to_vec()),
        bytes(encoded(merge_fields::encode_timestamp(&write.timestamp))?),
        bytes(write.read_through.to_be_bytes().to_vec()),
        bytes(write.slot.get().to_be_bytes().to_vec()),
        write.schema_version.into(),
    ])
}

/// An applied write as `_coven_snapshot_writes` holds it, selected as
/// [`STAGED_WRITES`] selects it.
pub fn applied(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<AppliedWrite> {
    Ok(AppliedWrite {
        id: WriteId { device: r.get::<_, DeviceId>(0)?, number: counter(r.get(1)?)? },
        timestamp: decoded(merge_fields::decode_timestamp(&r.get::<_, Vec<u8>>(2)?))?,
        read_through: counter(r.get(3)?)?,
        slot: slot_counter(r.get(4)?)?,
        schema_version: r.get(5)?,
    })
}

impl WriteOracle for SnapshotMetadata<'_> {
    type Error = MetadataFailure;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, MetadataFailure> {
        Ok(self.read(id)?.map(|w| w.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, MetadataFailure> {
        let write = self.read(reader)?.ok_or(MergeError::MissingWrite(reader))?;
        Ok(coven_merge::had_read(reader, write.read_through, earlier, self.slot(earlier)?))
    }
}

impl WriteSlots for SnapshotMetadata<'_> {
    fn slot(&self, id: WriteId) -> Result<Option<coven_merge::Slot>, MetadataFailure> {
        Ok(self.read(id)?.map(|w| w.slot))
    }
    fn landed(&self, write: WriteId) -> Result<bool, MetadataFailure> {
        Ok(self.covers(write)?)
    }
}

/// What some records of a staged snapshot ask of its applied writes, for the
/// threads that check them without the connection.
pub struct ReadWrites {
    writes: BTreeMap<WriteId, Option<AppliedWrite>>,
    /// The number of the last applied write of each device, if it has one.
    last: BTreeMap<DeviceId, Option<u64>>,
}

impl ReadWrites {
    fn read(&self, id: WriteId) -> Result<Option<&AppliedWrite>, DbError> {
        let read = self.writes.get(&id).ok_or(DbError::Invariant {
            what: "the writes that a snapshot's records name are read before the checks",
        })?;
        Ok(read.as_ref())
    }
}

impl WriteOracle for ReadWrites {
    type Error = MetadataFailure;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, MetadataFailure> {
        Ok(self.read(id)?.map(|w| w.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, MetadataFailure> {
        let write = self.read(reader)?.ok_or(MergeError::MissingWrite(reader))?;
        Ok(coven_merge::had_read(reader, write.read_through, earlier, self.slot(earlier)?))
    }
}

impl WriteSlots for ReadWrites {
    fn slot(&self, id: WriteId) -> Result<Option<coven_merge::Slot>, MetadataFailure> {
        Ok(self.read(id)?.map(|w| w.slot))
    }
    fn landed(&self, write: WriteId) -> Result<bool, MetadataFailure> {
        let last = self.last.get(&write.device).ok_or(DbError::Invariant {
            what: "the devices that a snapshot's records name are read before the checks",
        })?;
        Ok(*last >= Some(write.number))
    }
}
