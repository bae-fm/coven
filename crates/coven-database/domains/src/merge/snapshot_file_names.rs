//! The uploaded files a snapshot names, read as its body streams, whatever
//! app version wrote it (§17.10). The names are in coven's own file records,
//! whose columns no app migration changes, so this decodes with coven's
//! format alone: it reads no app schema, builds no row and stages nothing.

use super::file_protection;
use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::DbError;
use coven_format::{
    sealed_snapshot::SnapshotObjectPrefix,
    snapshot::{SnapshotRecord, WriteSlots},
    snapshot_rows::AppliedWrite,
    snapshot_stream::SnapshotChunkDecoder,
};
use coven_foundation::id_source::{DeviceId, ObjectId};
use coven_merge::{MergeError, Slot, Timestamp, WriteId, WriteOracle};
use std::collections::{BTreeMap, BTreeSet};

/// The files named by the records of one snapshot: the coordinates of its
/// file records' merged cells, and the paths its frozen lost values name.
/// Nothing authenticates the bytes here: the caller must, before it uses
/// the names.
pub struct SnapshotFileNames {
    decoder: SnapshotChunkDecoder,
    writes: AppliedWrites,
    files: BTreeSet<(DeviceId, ObjectId)>,
}

/// The applied writes read so far, which the decoder asks about for the rows
/// that follow them. They stay in memory beside the names, so nothing of the
/// body is staged: a write is a few counters, about 100 bytes here, and a
/// name under 40, so a library of a hundred thousand rows, written in as
/// many writes and holding as many files, takes some 15 MB.
#[derive(Default)]
struct AppliedWrites(BTreeMap<WriteId, AppliedWrite>);

impl SnapshotFileNames {
    /// Read the body that follows `prefix`.
    pub fn new(prefix: SnapshotObjectPrefix) -> Self {
        Self {
            decoder: SnapshotChunkDecoder::new(prefix),
            writes: AppliedWrites::default(),
            files: BTreeSet::new(),
        }
    }

    /// Take the names in the next opened bytes of the body.
    pub fn read(&mut self, mut plaintext: &[u8]) -> Result<(), DbError> {
        while let Some(record) = self
            .decoder
            .next_record(&mut plaintext, &self.writes)
            .map_err(MetadataFailure::snapshot)?
        {
            match record {
                SnapshotRecord::Write(write) => {
                    self.writes.0.insert(write.id, write);
                }
                SnapshotRecord::Merge(row) => {
                    let Some(column) = file_protection::location(&row.state.row().table) else {
                        continue;
                    };
                    // A deleted row has no cells. A present record without
                    // its coordinates is damage that would hide a name.
                    if !row.state.present() {
                        continue;
                    }
                    let cell = row
                        .state
                        .cells()
                        .get(column)
                        .ok_or_else(|| invalid("file record lacks its coordinates"))?;
                    file_protection::value(&cell.value.value, &mut self.files).map_err(
                        |error| match error {
                            DbError::DamagedDatabase => {
                                invalid("snapshot file location is invalid")
                            }
                            error => error,
                        },
                    )?;
                }
                SnapshotRecord::Loss(loss) => file_protection::loss(&loss, &mut self.files),
                // A past change has the values of foreign-key columns alone
                // (format.md D7.3), and coordinates are none. No other record
                // carries a value of a file record.
                SnapshotRecord::Column(_)
                | SnapshotRecord::Listed(_)
                | SnapshotRecord::PastChange(_)
                | SnapshotRecord::Creation(_)
                | SnapshotRecord::Evidence(_)
                | SnapshotRecord::Admin(_)
                | SnapshotRecord::KeyCopy(_)
                | SnapshotRecord::Announcement(_)
                | SnapshotRecord::Claim(_)
                | SnapshotRecord::Migration(_) => {}
            }
        }
        Ok(())
    }

    /// The names of a body read to its end, refusing one that ends without
    /// its declared records and end marker.
    pub fn finish(self) -> Result<BTreeSet<(DeviceId, ObjectId)>, DbError> {
        self.decoder.finish().map_err(SnapshotError::Format)?;
        Ok(self.files)
    }
}

impl WriteOracle for AppliedWrites {
    type Error = MetadataFailure;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, MetadataFailure> {
        Ok(self.0.get(&id).map(|write| write.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, MetadataFailure> {
        let write = self.0.get(&reader).ok_or(MergeError::MissingWrite(reader))?;
        Ok(coven_merge::had_read(reader, write.read_through, earlier, self.slot(earlier)?))
    }
}

impl WriteSlots for AppliedWrites {
    fn slot(&self, id: WriteId) -> Result<Option<Slot>, MetadataFailure> {
        Ok(self.0.get(&id).map(|write| write.slot))
    }
    fn landed(&self, write: WriteId) -> Result<bool, MetadataFailure> {
        let last = WriteId { device: write.device, number: u64::MAX };
        Ok(self.0.range(write..=last).next().is_some())
    }
}
