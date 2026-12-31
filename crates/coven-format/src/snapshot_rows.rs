//! Snapshot merge rows carry app values and generations; losses travel separately.

use crate::error::{require, Error, Rule as FormatRule};
use crate::floor::OriginalSlot;
use crate::value::{positive, Slot, Value};
use crate::wire::{wire_struct, Decoder, Encoder, Wire};
use coven_merge::{RowId, RowState, Timestamp, WriteId, WriteOracle};
use std::collections::BTreeMap;

/// Applied write metadata needed to reconstruct merge's state without write bodies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedWrite {
    /// The applied write.
    pub id: WriteId,
    /// Slot containing this published write.
    pub slot: Slot,
    /// Its timestamp.
    pub timestamp: Timestamp,
    /// Last applied slot when authored; own earlier writes are implicit.
    pub read_through: u64,
    /// The schema version it was made at, whose names its changes use.
    pub schema_version: u32,
}
wire_struct!(AppliedWrite, id, slot, timestamp, read_through, schema_version);
impl AppliedWrite {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        positive(self.id.number)?;
        require(
            self.timestamp.device() == self.id.device,
            "applied write timestamp",
            FormatRule::TimestampDevice,
        )?;
        require(
            self.read_through < self.slot.get(),
            "applied write read-through",
            FormatRule::Coverage,
        )
    }
}

/// A synced column, named independently of device-local numeric ids.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SyncedColumn {
    /// The table.
    pub table: String,
    /// The column.
    pub column: String,
}
wire_struct!(SyncedColumn, table => crate::wire::get_name, column => crate::wire::get_name);

/// A row whose records a file has, each as the audience had it at the file's
/// last slot: a listed row with no record of a kind has none of that kind.
/// The name is the one that the records use, so a row of a renamed table can be
/// listed twice, under the name it has and under the one that an older write
/// used (D7.1).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ListedRow {
    /// The table, as the records name it.
    pub table: String,
    /// The row's encoded key.
    pub key: Vec<u8>,
}
impl Wire for ListedRow {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        self.table.put(out)?;
        crate::wire::put_blob(&self.key, out)
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        Ok(Self { table: crate::wire::get_name(input)?, key: crate::wire::get_blob(input)? })
    }
}
impl ListedRow {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        crate::value::name(&self.table)?;
        crate::key::decode_key(&self.key)?;
        Ok(())
    }
}

/// A row's merge state, retained even while removal rules hide it from the app.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeRow {
    /// Generations and winning cells only; losses occupy the loss section.
    pub state: RowState<Value>,
}
impl MergeRow {
    pub(crate) fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        self.state.row().put(out)?;
        self.state.generations().put(out)?;
        self.state.cells().put(out)
    }
    pub(crate) fn validate(&self) -> Result<(), Error> {
        crate::merge_wire::state(&self.state)?;
        require(
            self.state.lost().is_empty(),
            "merge losses belong in the loss section",
            FormatRule::Required,
        )?;
        Ok(())
    }
}

/// A merge row's fields as read, before the metadata of the writes they name
/// makes them a state.
pub(crate) struct MergeParts {
    row: RowId,
    generations: BTreeMap<u64, WriteId>,
    cells: BTreeMap<String, coven_merge::Cell<Value>>,
}
impl MergeParts {
    pub(crate) fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        Ok(Self {
            row: Wire::get(input)?,
            generations: Wire::get(input)?,
            cells: crate::wire::get_name_map(input)?,
        })
    }
    /// The writes whose metadata [`Self::resolve`] reads.
    pub(crate) fn writes(&self) -> impl Iterator<Item = WriteId> + '_ {
        self.generations.values().copied().chain(self.cells.values().map(|cell| cell.write))
    }
    pub(crate) fn resolve<O: WriteOracle>(self, oracle: &O) -> Result<MergeRow, O::Error> {
        let Self { row, generations, cells } = self;
        let state = RowState::from_parts(row, generations, cells, BTreeMap::new(), oracle)?;
        Ok(MergeRow { state })
    }
}

/// When a change stopped holding anything of its row, or one reference of it
/// (coven.md §16.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// It stopped at this slot, for every device.
    At(Slot),
    /// It stopped in one device's own state of its audience, which no slot had
    /// given yet; other devices may still show it (coven.md §18.5).
    Pending,
}
impl Wire for Stop {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        match self {
            Self::At(slot) => {
                0u8.put(out)?;
                slot.put(out)
            }
            Self::Pending => 1u8.put(out),
        }
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        match u8::get(input)? {
            0 => Ok(Self::At(Wire::get(input)?)),
            1 => Ok(Self::Pending),
            tag => Err(Error::UnknownTag { field: "stop", tag }),
        }
    }
}

/// A column that a change set through one foreign key, as the change wrote it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenReference {
    /// The column's value.
    pub value: Value,
    /// The parent it named through the key, or none, as when another column of
    /// the key was NULL.
    pub parent: Option<coven_merge::Parent>,
}
wire_struct!(WrittenReference, value, parent);

/// A migration write in the slots a store snapshot covers, kept for what a
/// later write of its device had read of an audience (coven.md §18.5, D7.8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationWrite {
    /// The migration write.
    pub write: WriteId,
    /// The last slot its device had applied when it migrated.
    pub read_through: u64,
    /// The app version it migrated to, as its header states it.
    pub schema_version: u32,
}
wire_struct!(MigrationWrite, write, read_through, schema_version);
impl MigrationWrite {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        positive(self.write.number)
    }
}

/// What an accepted change held of its row and holds no more: a record of
/// section 5 (coven.md §9.5, D7.3). A change that holds something still has
/// none, since the merge rows show it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PastChange {
    /// The change, named as its write named it.
    pub change: crate::write_sources::ChangeId,
    /// The reference it lost, or none when it holds nothing of the row.
    pub reference: Option<PastReference>,
    /// When it lost it: a slot is at or below the snapshot's coverage.
    pub ended: Stop,
}
wire_struct!(PastChange, change, reference, ended);
impl PastChange {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        positive(self.change.write.number)?;
        crate::value::row(&self.change.row)?;
        self.reference.as_ref().map_or(Ok(()), PastReference::validate)
    }

    /// Its place in its section: by its row, then its write, the change's own
    /// record before those of its references.
    pub fn order(&self) -> (RowId, WriteId, Option<(String, coven_merge::ForeignKey)>) {
        let reference = self.reference.as_ref();
        (
            self.change.row.clone(),
            self.change.write,
            reference.map(|lost| (lost.column.clone(), lost.foreign_key.clone())),
        )
    }
}

/// One foreign key of a column that a change set, in the names of its write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PastReference {
    /// The column.
    pub column: String,
    /// The foreign key.
    pub foreign_key: coven_merge::ForeignKey,
    /// The generation of the row's incarnation in which the change wrote it.
    pub incarnation: u64,
    /// What the change wrote through the key.
    pub written: WrittenReference,
}
wire_struct!(
    PastReference,
    column => crate::wire::get_name,
    foreign_key,
    incarnation,
    written
);
impl PastReference {
    fn validate(&self) -> Result<(), Error> {
        crate::value::name(&self.column)?;
        crate::merge_wire::foreign_key(&self.foreign_key)?;
        require(
            self.foreign_key.columns.0.iter().any(|c| c.eq_ignore_ascii_case(&self.column)),
            "past reference column",
            FormatRule::ColumnOperation,
        )?;
        require(self.incarnation % 2 == 1, "past reference incarnation", FormatRule::Required)?;
        self.written.value.validate()?;
        let parents = self
            .written
            .parent
            .iter()
            .map(|parent| (self.foreign_key.clone(), parent.clone()))
            .collect();
        crate::merge_wire::parents(&parents)
    }
}

/// An admin or admission slot, with the answer that the devices gave its entry
/// (D7.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminSlot {
    /// The slot's signed bytes.
    pub original: OriginalSlot,
    /// Whether the entry took effect. A device that judged a raise or a reset
    /// again could give another answer, once the announcements that decided it
    /// are forgotten.
    pub applied: bool,
}
impl Wire for AdminSlot {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        self.original.put(out)?;
        u8::from(self.applied).put(out)
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        let original = Wire::get(input)?;
        let applied = match u8::get(input)? {
            0 => false,
            1 => true,
            tag => return Err(Error::UnknownTag { field: "admin slot answer", tag }),
        };
        Ok(Self { original, applied })
    }
}

/// A slot whose signed bytes a device keeps (coven.md §16.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeptSlot {
    /// An admin or admission slot.
    Admin(AdminSlot),
    /// A key-copy slot.
    KeyCopy(OriginalSlot),
    /// An announcement slot, which the device accepted.
    Announcement(OriginalSlot),
}
impl KeptSlot {
    /// The slot's signed bytes.
    pub fn original(&self) -> &OriginalSlot {
        match self {
            Self::Admin(admin) => &admin.original,
            Self::KeyCopy(original) | Self::Announcement(original) => original,
        }
    }
    /// The slot's signed bytes, without its answer.
    pub fn into_original(self) -> OriginalSlot {
        match self {
            Self::Admin(admin) => admin.original,
            Self::KeyCopy(original) | Self::Announcement(original) => original,
        }
    }
}
