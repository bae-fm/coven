//! The decoder's oracle reads only identities carried by this snapshot.

use crate::staging::snapshot_layout::staged_table_name;
use crate::staging::staged_tables::declarations;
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
use std::collections::{BTreeMap, BTreeSet};

/// Section 1 supplies causal metadata for every consumed write, including
/// writes whose rows were excluded. Losses name these writes without repeating
/// their headers or supplying additional oracle entries.
pub struct SnapshotMetadata<'a> {
    database: &'a StoreSql,
    /// The table of the applied writes: a staging's, or the one of the
    /// snapshot that a loading transaction installs.
    table: String,
    /// The statement that reads one write of it, by its id.
    one: String,
    /// The applied writes read so far, so a decoder naming the same writes
    /// in many records reads each once. A staged write never changes. This
    /// holds at most the snapshot's writes, a few counters each; staging
    /// makes one oracle per batch.
    read: RefCell<BTreeMap<WriteId, AppliedWrite>>,
}

/// The applied writes of the snapshot that a loading transaction installs.
const INSTALLING: &str = "temp._coven_snapshot_writes";

/// The columns of a table of applied writes: each one's name and what follows
/// it in the declaration. Their order is that of the values [`stored`] gives
/// and [`applied`] reads.
pub(crate) const COLUMNS: &[(&str, &str)] = &[
    ("device", "BLOB NOT NULL"),
    ("number", "BLOB NOT NULL"),
    ("timestamp", "BLOB NOT NULL"),
    ("read_through", "BLOB NOT NULL"),
    ("slot", "BLOB NOT NULL"),
    ("schema_version", "INTEGER NOT NULL"),
];

/// The names of [`COLUMNS`], in their order.
fn names() -> String {
    COLUMNS.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(",")
}

/// The applied writes in `table`, in the order of their ids, as [`applied`]
/// reads them.
fn writes(table: &str) -> String {
    format!("SELECT {} FROM {table} ORDER BY device,number", names())
}

/// The applied writes of the snapshot staged as `staging`, as [`applied`] reads
/// them.
pub fn staged_writes(staging: i64) -> String {
    writes(&staged_table_name(staging, "writes"))
}

/// Create the table of the applied writes of the snapshot that a loading
/// transaction installs.
pub fn create_table(db: &StoreSql) -> Result<(), DbError> {
    Ok(db.batch(&format!(
        "CREATE TABLE {INSTALLING}({},PRIMARY KEY(device,number)) WITHOUT ROWID",
        declarations(COLUMNS)
    ))?)
}

impl<'a> SnapshotMetadata<'a> {
    /// The applied writes of the snapshot that the loading transaction on
    /// `database` installs.
    pub fn new(database: &'a StoreSql) -> Self {
        Self::of(database, INSTALLING.to_owned())
    }

    /// The applied writes of the snapshot staged as `staging` (§16.2).
    pub fn staged(database: &'a StoreSql, staging: i64) -> Self {
        Self::of(database, staged_table_name(staging, "writes"))
    }

    fn of(database: &'a StoreSql, table: String) -> Self {
        let one = format!("SELECT {} FROM {table} WHERE device=?1 AND number=?2", names());
        Self { database, table, one, read: RefCell::new(BTreeMap::new()) }
    }

    /// Keep `write`'s metadata, which another file of the snapshot may have
    /// given already. One that differs from what the device keeps is refused.
    pub fn put(&self, write: &AppliedWrite) -> Result<(), DbError> {
        crate::merge::write_commit::retain_metadata(self.database, write)?;
        self.database.execute(
            &format!(
                "INSERT INTO {}({}) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",
                self.table,
                names()
            ),
            params_from_iter(stored(write)?),
        )?;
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
        let devices: BTreeSet<_> = landed.into_iter().map(|id| id.device).collect();
        Ok(ReadWrites {
            writes: timed
                .into_iter()
                .map(|id| Ok((id, self.read(id)?)))
                .collect::<Result<_, DbError>>()?,
            last: devices
                .into_iter()
                .map(|device| Ok((device, self.last(device)?)))
                .collect::<Result<_, DbError>>()?,
        })
    }

    /// The metadata of the write `id`.
    pub fn read(&self, id: WriteId) -> Result<Option<AppliedWrite>, DbError> {
        if let Some(write) = self.read.borrow().get(&id) {
            return Ok(Some(write.clone()));
        }
        let row = self.database.query(
            &self.one,
            params![id.device, id.number.to_be_bytes().as_slice()],
            applied,
        )?;
        let write = row.into_iter().next();
        if let Some(write) = &write {
            self.read.borrow_mut().insert(id, write.clone());
        }
        Ok(write)
    }

    /// The number of `device`'s last applied write, if it has one. The
    /// snapshot's section 0 keeps each device's last write through coverage,
    /// and ends before the first record that asks for one.
    fn last(&self, device: DeviceId) -> Result<Option<u64>, DbError> {
        Ok(self
            .database
            .query(
                &format!(
                    "SELECT number FROM {} WHERE device=?1 ORDER BY number DESC LIMIT 1",
                    self.table
                ),
                [device],
                |r| counter(r.get(0)?),
            )?
            .pop())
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
        let writes = self.database.query(&writes(&self.table), [], applied)?;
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

/// The values of `write`, in the order of the columns of a table of applied
/// writes.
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

/// The applied write in a row whose values are in the order that [`stored`]
/// gives them.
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
        let slot = self.read(earlier)?.map(|w| w.slot);
        Ok(coven_merge::had_read(reader, write.read_through, earlier, slot))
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
    /// A device's writes land in the order it numbered them (coven.md §16.7).
    fn landed(&self, write: WriteId) -> Result<bool, MetadataFailure> {
        let last = self.last.get(&write.device).ok_or(DbError::Invariant {
            what: "the devices that a snapshot's records name are read before the checks",
        })?;
        Ok(*last >= Some(write.number))
    }
}
