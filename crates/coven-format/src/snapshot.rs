//! A snapshot's file streams a header, thirteen ordered sections and an end
//! marker (§16.1).
//! The caller stages records and supplies the applied write metadata to merge.

use crate::admin::SnapshotFileId;
use crate::authorship::Evidence;
use crate::encode_frame_with;
use crate::error::{require, Error, Rule};
use crate::kinds;
use crate::loss::{Loss, LossCause, LossIdentity};
use crate::snapshot_rows::*;
use crate::value::{name, positive, Slot};
use crate::wire::{decode_frame, decode_frame_of, Decoder, Encoder, Wire};
use coven_merge::{RowId, WriteId, WriteOracle};

/// Snapshot metadata assembled from its plaintext header and sealed prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotHeader {
    /// Writing device, snapshot number and audience.
    pub id: SnapshotFileId,
    /// The app schema version.
    pub schema_version: u32,
    /// The slot after which its changes start, from the signed sealed prefix;
    /// zero for a whole file.
    pub after: u64,
    /// Last included slot, from the signed sealed prefix.
    pub through: u64,
    /// Counts: applied writes, columns, listed rows, merged rows, losses,
    /// past changes, creations, write evidence, three original-slot sections,
    /// per-device last included claims and migration writes.
    pub counts: [u64; SECTIONS],
}
/// The number of record sections (D7).
pub const SECTIONS: usize = 13;

/// Each record section's place in the stream, and its count's in the
/// header (D7).
pub mod section {
    /// Applied writes.
    pub const WRITE: usize = 0;
    /// Columns.
    pub const COLUMN: usize = 1;
    /// The rows whose records the file has.
    pub const LISTED: usize = 2;
    /// Merged rows.
    pub const MERGE: usize = 3;
    /// Losses.
    pub const LOSS: usize = 4;
    /// What accepted changes held of their rows and hold no more.
    pub const PAST_CHANGE: usize = 5;
    /// Creations.
    pub const CREATION: usize = 6;
    /// Write evidence.
    pub const EVIDENCE: usize = 7;
    /// Original admin slots, the first of the three sections a history
    /// read decodes.
    pub const ADMIN: usize = 8;
    /// Original key-copy slots.
    pub const KEY_COPY: usize = 9;
    /// Original announcement slots.
    pub const ANNOUNCEMENT: usize = 10;
    /// Each device's last included claim.
    pub const CLAIM: usize = 11;
    /// Each device's migration writes.
    pub const MIGRATION: usize = 12;
}
impl Wire for [u64; SECTIONS] {
    fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        for n in self {
            n.put(out)?;
        }
        Ok(())
    }
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        let mut counts = [0; SECTIONS];
        for count in &mut counts {
            *count = Wire::get(input)?;
        }
        Ok(counts)
    }
}
impl SnapshotHeader {
    /// The merge rows the snapshot holds.
    pub fn merge_rows(&self) -> u64 {
        self.counts[section::MERGE]
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        positive(self.id.number)?;
        require(self.after < self.through, "snapshot slots", Rule::Coverage)
    }
}

/// The section a snapshot's frame holds a record of; none for its header and
/// end frames.
#[cfg(any(test, feature = "test-utils"))]
pub fn frame_section(frame: &[u8]) -> Option<usize> {
    (frame[0] == kinds::SNAPSHOT_RECORD).then(|| usize::from(frame[crate::FRAME_PREFIX_LEN]))
}

/// One bounded record in a snapshot, using the owners' logical identities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotRecord<E = crate::authorship::Evidence> {
    /// Applied write metadata, before any row needing it is decoded.
    Write(AppliedWrite),
    /// A synced column.
    Column(SyncedColumn),
    /// A row whose records the file has, before any of them.
    Listed(ListedRow),
    /// One row's generations and winning cells, which are its values; losses
    /// travel separately.
    Merge(MergeRow),
    /// A displaced cell, removed row or excluded write's row.
    Loss(Loss),
    /// What an accepted change held of its row and holds no more.
    PastChange(PastChange),
    /// A row's selected original creation (§9.6).
    Creation(crate::authorship::Creation),
    /// A write's header, roots and openings in this audience, or openings of
    /// what a raise's signer attested.
    Evidence(E),
    /// Original signed admin slots, including creation; store snapshots only.
    Admin(AdminSlot),
    /// Original signed key-copy slots; store snapshots only.
    KeyCopy(crate::floor::OriginalSlot),
    /// Original signed announcement slots; store snapshots only.
    Announcement(crate::floor::OriginalSlot),
    /// Last claim included for each known device, including refused claims.
    Claim(LastClaim),
    /// A migration write in the covered slots; store snapshots only.
    Migration(MigrationWrite),
}

/// A device's last included claim and its complete-slot digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LastClaim {
    /// The known device.
    pub device: coven_foundation::id_source::DeviceId,
    /// Last included claim across all slot kinds.
    pub number: u64,
    /// SHA-256 of that slot's complete bytes; absent exactly when number is zero.
    pub digest: Option<[u8; 32]>,
}
crate::wire::wire_struct!(LastClaim, device, number, digest);

/// Published-write locations from the snapshot's staged metadata and history.
pub trait WriteSlots: WriteOracle {
    /// Containing slot, or absence when no authenticated metadata establishes it.
    fn slot(&self, write: WriteId) -> Result<Option<Slot>, Self::Error>;
    /// Whether the metadata holds a write of `write`'s device numbered at or
    /// above it. A device's writes land in the order it numbered them, so
    /// `write` landed at or before that write's slot (coven.md §16.7).
    fn landed(&self, write: WriteId) -> Result<bool, Self::Error>;
}
impl SnapshotRecord {
    /// Retain decoded records while replacing wire evidence with its checked form.
    pub fn try_map_evidence<E, X>(
        self,
        prepare: impl FnOnce(crate::authorship::Evidence) -> Result<E, X>,
    ) -> Result<SnapshotRecord<E>, X> {
        Ok(match self {
            Self::Write(value) => SnapshotRecord::Write(value),
            Self::Column(value) => SnapshotRecord::Column(value),
            Self::Listed(value) => SnapshotRecord::Listed(value),
            Self::Merge(value) => SnapshotRecord::Merge(value),
            Self::Loss(value) => SnapshotRecord::Loss(value),
            Self::PastChange(value) => SnapshotRecord::PastChange(value),
            Self::Creation(value) => SnapshotRecord::Creation(value),
            Self::Admin(value) => SnapshotRecord::Admin(value),
            Self::KeyCopy(value) => SnapshotRecord::KeyCopy(value),
            Self::Announcement(value) => SnapshotRecord::Announcement(value),
            Self::Claim(value) => SnapshotRecord::Claim(value),
            Self::Migration(value) => SnapshotRecord::Migration(value),
            Self::Evidence(value) => SnapshotRecord::Evidence(prepare(value)?),
        })
    }

    pub(crate) fn put(&self, out: &mut Encoder) -> Result<(), Error> {
        u8::try_from(self.section()).expect("thirteen sections").put(out)?;
        match self {
            Self::Write(v) => v.put(out),
            Self::Column(v) => v.put(out),
            Self::Listed(v) => v.put(out),
            Self::Merge(v) => v.put(out),
            Self::Loss(v) => v.put(out),
            Self::PastChange(v) => v.put(out),
            Self::Creation(v) => v.put(out),
            Self::Evidence(v) => v.put(out),
            Self::Admin(v) => v.put(out),
            Self::KeyCopy(v) | Self::Announcement(v) => v.put(out),
            Self::Claim(v) => v.put(out),
            Self::Migration(v) => v.put(out),
        }
    }
    /// Read back a record frame that [`SnapshotDecoder::frame`] already
    /// checked, as a loader staged it. Only the record's own fields are read;
    /// its order, coverage and the stream it came from are not checked again.
    /// A merge row rebuilds its state with `oracle`, as stored rows do.
    pub fn decode_checked<O: WriteOracle>(frame: &[u8], oracle: &O) -> Result<Self, O::Error>
    where
        O::Error: From<Error>,
    {
        let mut input = decode_frame_of(frame, kinds::SNAPSHOT_RECORD, "snapshot record kind")?;
        let record = ReadRecord::get(&mut input)?.resolve(oracle)?;
        input.finish()?;
        Ok(record)
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Write(v) => v.validate(),
            Self::Column(v) => {
                name(&v.table)?;
                name(&v.column)
            }
            Self::Listed(v) => v.validate(),
            Self::Merge(v) => v.validate(),
            Self::Loss(v) => v.validate(),
            Self::PastChange(v) => v.validate(),
            Self::Creation(v) => v.validate(),
            Self::Evidence(v) => v.validate(),
            // An admission is an admin entry with its member's copies (D7.6).
            Self::Admin(v) => v.original.validate_kind(&[0, 4]),
            Self::KeyCopy(v) => v.validate_kind(&[2]),
            Self::Announcement(v) => v.validate_kind(&[3]),
            Self::Claim(v) => {
                require((v.number == 0) == v.digest.is_none(), "last claim digest", Rule::Required)
            }
            Self::Migration(v) => v.validate(),
        }
    }
    /// The section the record belongs to.
    pub fn section(&self) -> usize {
        match self {
            Self::Write(_) => section::WRITE,
            Self::Column(_) => section::COLUMN,
            Self::Listed(_) => section::LISTED,
            Self::Merge(_) => section::MERGE,
            Self::Loss(_) => section::LOSS,
            Self::PastChange(_) => section::PAST_CHANGE,
            Self::Creation(_) => section::CREATION,
            Self::Evidence(_) => section::EVIDENCE,
            Self::Admin(_) => section::ADMIN,
            Self::KeyCopy(_) => section::KEY_COPY,
            Self::Announcement(_) => section::ANNOUNCEMENT,
            Self::Claim(_) => section::CLAIM,
            Self::Migration(_) => section::MIGRATION,
        }
    }
    /// The record's place in its section's order.
    fn key(&self) -> RecordKey {
        match self {
            Self::Write(v) => RecordKey::Write(v.id, 0),
            Self::Column(v) => RecordKey::Column(v.clone()),
            Self::Listed(v) => RecordKey::Listed(v.clone()),
            Self::Merge(v) => RecordKey::Row(v.state.row().clone()),
            Self::Loss(v) => RecordKey::Loss(v.key()),
            Self::PastChange(v) => RecordKey::PastChange(v.order()),
            Self::Creation(v) => RecordKey::Row(v.row.clone()),
            Self::Evidence(Evidence::Write(v)) => RecordKey::Write(v.write, v.proof.first()),
            Self::Evidence(Evidence::Attestation(v)) => {
                RecordKey::Attestation(v.snapshot.device, v.snapshot.number, v.proof.first())
            }
            Self::Admin(v) => RecordKey::Slot(v.original.slot),
            Self::KeyCopy(v) | Self::Announcement(v) => RecordKey::Slot(v.slot),
            Self::Claim(v) => RecordKey::Device(v.device),
            Self::Migration(v) => RecordKey::Write(v.write, 0),
        }
    }
    fn check_header(&self, h: &SnapshotHeader) -> Result<(), Error> {
        let audience =
            |r: &RowId| require(r.audience == h.id.audience, "snapshot audience", Rule::Audience);
        match self {
            Self::Write(v) => {
                require(v.slot.get() <= h.through, "snapshot write slot", Rule::Coverage)
            }
            Self::Column(_)
            | Self::Listed(_)
            | Self::Claim(_)
            | Self::Evidence(Evidence::Write(_)) => Ok(()),
            Self::Evidence(Evidence::Attestation(v)) => {
                require(v.snapshot.audience == h.id.audience, "snapshot audience", Rule::Audience)
            }
            Self::Loss(v) => {
                audience(&v.row)?;
                if let LossCause::Excluded { version, .. } = v.cause {
                    require(version <= h.schema_version, "loss cause", Rule::Coverage)?;
                }
                if let LossCause::Rules(rules) = &v.cause {
                    require(v.frozen, "loss that removal rules decide", Rule::Required)?;
                    for rule in rules {
                        if let coven_merge::Rule::DeletedCircle(entry) = rule {
                            require(entry.get() <= h.through, "loss cause", Rule::Coverage)?;
                        }
                    }
                }
                Ok(())
            }
            Self::Merge(v) => audience(v.state.row()),
            Self::Creation(v) => audience(&v.row),
            Self::PastChange(v) => {
                audience(&v.change.row)?;
                require(
                    match v.ended {
                        Stop::At(slot) => slot.get() <= h.through,
                        Stop::Pending => true,
                    },
                    "past change slot",
                    Rule::Coverage,
                )
            }
            Self::Admin(AdminSlot { original: v, .. })
            | Self::KeyCopy(v)
            | Self::Announcement(v) => require(
                h.id.audience == coven_merge::Audience::Store && v.slot.get() <= h.through,
                "snapshot historical slot",
                Rule::Coverage,
            ),
            Self::Migration(v) => {
                require(
                    h.id.audience == coven_merge::Audience::Store,
                    "migration write audience",
                    Rule::Audience,
                )?;
                require(v.read_through < h.through, "migration write read-through", Rule::Coverage)
            }
        }
    }

    /// Check references against authenticated published-write locations. Callers
    /// populate these from section 0; unknown evidence cannot establish coverage.
    /// A write whose slot or timestamp a loader reads must have its own entry
    /// at or below `covers`. A write named only as an identity must have
    /// landed: section 0 holds each device's last write through coverage,
    /// but not the entries no check reads (coven.md §16.7).
    pub fn validate_coverage<S: WriteSlots>(&self, covers: u64, slots: &S) -> Result<(), S::Error>
    where
        S::Error: From<Error>,
    {
        let (timed, identities) = self.named_writes();
        for write in timed {
            let covered = slots.slot(write)?.is_some_and(|slot| slot.get() <= covers);
            require(covered, "snapshot write coverage", Rule::Coverage)?;
        }
        for write in identities {
            require(slots.landed(write)?, "snapshot write coverage", Rule::Coverage)?;
        }
        Ok(())
    }

    /// Each write that this record names.
    pub fn writes(&self) -> impl Iterator<Item = WriteId> {
        let (timed, identities) = self.named_writes();
        timed.into_iter().chain(identities)
    }

    /// The writes this record names, each of which the snapshot must cover:
    /// those whose timestamp or slot a loader and later merges read, and
    /// those it names only as identities.
    fn named_writes(&self) -> (Vec<WriteId>, Vec<WriteId>) {
        match self {
            Self::Column(_)
            | Self::Listed(_)
            | Self::Write(_)
            | Self::Admin(_)
            | Self::KeyCopy(_)
            | Self::Announcement(_)
            | Self::Claim(_) => (Vec::new(), Vec::new()),
            // An active lost value follows merge, which reads its setter's
            // and replacer's timestamps; a frozen one keeps them as names.
            Self::Loss(v) if v.frozen => (Vec::new(), v.named_writes()),
            Self::Loss(v) => (v.named_writes(), Vec::new()),
            Self::Merge(v) => (
                v.state
                    .generations()
                    .values()
                    .copied()
                    .chain(v.state.cells().values().map(|cell| cell.write))
                    .collect(),
                Vec::new(),
            ),
            Self::Creation(v) => (Vec::new(), vec![v.write, v.creator.write]),
            Self::Evidence(Evidence::Write(v)) => (Vec::new(), vec![v.write]),
            // Its leaves name writes the merge rows and creations name.
            Self::Evidence(Evidence::Attestation(_)) => (Vec::new(), Vec::new()),
            Self::Migration(v) => (Vec::new(), vec![v.write]),
            // The entry's names are those of its write's schema version.
            Self::PastChange(v) => (vec![v.change.write], Vec::new()),
        }
    }
}

/// A record whose fields are read.
enum ReadRecord {
    /// A merge row becomes a state with its writes' metadata.
    Merge(MergeParts),
    /// Any other record is its fields.
    Whole(SnapshotRecord),
}
impl ReadRecord {
    fn get(input: &mut Decoder<'_>) -> Result<Self, Error> {
        let tag = u8::get(input)?;
        Ok(Self::Whole(match usize::from(tag) {
            section::MERGE => return Ok(Self::Merge(MergeParts::get(input)?)),
            section::WRITE => SnapshotRecord::Write(Wire::get(input)?),
            section::COLUMN => SnapshotRecord::Column(Wire::get(input)?),
            section::LISTED => SnapshotRecord::Listed(Wire::get(input)?),
            section::LOSS => SnapshotRecord::Loss(Wire::get(input)?),
            section::PAST_CHANGE => SnapshotRecord::PastChange(Wire::get(input)?),
            section::CREATION => SnapshotRecord::Creation(Wire::get(input)?),
            section::EVIDENCE => SnapshotRecord::Evidence(Wire::get(input)?),
            section::ADMIN => SnapshotRecord::Admin(Wire::get(input)?),
            section::KEY_COPY => SnapshotRecord::KeyCopy(Wire::get(input)?),
            section::ANNOUNCEMENT => SnapshotRecord::Announcement(Wire::get(input)?),
            section::CLAIM => SnapshotRecord::Claim(Wire::get(input)?),
            section::MIGRATION => SnapshotRecord::Migration(Wire::get(input)?),
            _ => return Err(Error::UnknownTag { field: "snapshot section", tag }),
        }))
    }
    fn resolve<O: WriteOracle>(self, oracle: &O) -> Result<SnapshotRecord, O::Error> {
        Ok(match self {
            Self::Merge(parts) => SnapshotRecord::Merge(parts.resolve(oracle)?),
            Self::Whole(record) => record,
        })
    }
}

/// A frame after a snapshot's header whose fields are read. Accepting it checks
/// them, some against the metadata of the writes that it names.
pub struct ReadFrame<'a> {
    /// The record, or none for the end marker.
    record: Option<ReadRecord>,
    /// What follows the fields, which must be nothing.
    rest: Decoder<'a>,
}
impl<'a> ReadFrame<'a> {
    /// Read the fields of the frame `bytes`.
    pub fn new(bytes: &'a [u8]) -> Result<Self, Error> {
        let (kind, mut rest) = decode_frame(bytes)?;
        if kind == kinds::SNAPSHOT_END {
            return Ok(Self { record: None, rest });
        }
        require(kind == kinds::SNAPSHOT_RECORD, "snapshot record kind", Rule::Kind)?;
        #[cfg(any(test, feature = "test-utils"))]
        coven_foundation::test_work::snapshot_record_decode();
        Ok(Self { record: Some(ReadRecord::get(&mut rest)?), rest })
    }

    /// The writes that accepting it asks an oracle about: those whose slot or
    /// timestamp it reads, then those that must have landed.
    pub fn writes(&self) -> (Vec<WriteId>, Vec<WriteId>) {
        match &self.record {
            None => (Vec::new(), Vec::new()),
            Some(ReadRecord::Merge(parts)) => (parts.writes().collect(), Vec::new()),
            Some(ReadRecord::Whole(record)) => record.named_writes(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum RecordKey {
    Row(RowId),
    /// An applied or a migration write, or an evidence record by the first leaf it
    /// opens.
    Write(WriteId, u64),
    /// An attestation's record by its raise snapshot and first opened leaf.
    Attestation(coven_foundation::id_source::DeviceId, u64, u64),
    Column(SyncedColumn),
    Listed(ListedRow),
    Loss((RowId, u64, LossIdentity, bool, u8, Option<WriteId>)),
    PastChange((RowId, WriteId, Option<(String, coven_merge::ForeignKey)>)),
    Slot(Slot),
    Device(coven_foundation::id_source::DeviceId),
}
struct SnapshotStreamState {
    header: SnapshotHeader,
    remaining: [u64; SECTIONS],
    previous: Option<(usize, RecordKey)>,
    ended: bool,
}
impl SnapshotStreamState {
    fn new(header: SnapshotHeader) -> Self {
        Self { remaining: header.counts, header, previous: None, ended: false }
    }
    /// Check a frame that follows those accepted so far, and return its record,
    /// or none for the end marker. A failure leaves counts and order unchanged.
    fn frame<O: WriteSlots>(
        &mut self,
        frame: ReadFrame<'_>,
        oracle: &O,
    ) -> Result<Option<SnapshotRecord>, O::Error>
    where
        O::Error: From<Error>,
    {
        let Some(record) = frame.record else {
            frame.rest.finish()?;
            self.end()?;
            return Ok(None);
        };
        let record = record.resolve(oracle)?;
        frame.rest.finish()?;
        record.validate()?;
        record.validate_coverage(self.header.through, oracle)?;
        self.accept(&record)?;
        Ok(Some(record))
    }
    fn accept(&mut self, record: &SnapshotRecord) -> Result<(), Error> {
        record.check_header(&self.header)?;
        let section = record.section();
        require(
            !self.ended && self.remaining.iter().position(|n| *n > 0) == Some(section),
            "snapshot section/count",
            Rule::SnapshotSequence,
        )?;
        let place = (section, record.key());
        self.follows(&place)?;
        self.remaining[section] -= 1;
        self.previous = Some(place);
        Ok(())
    }
    /// Refuse a record at `place`, its section and its key there, unless it
    /// follows the last one accepted.
    fn follows(&self, place: &(usize, RecordKey)) -> Result<(), Error> {
        require(
            self.previous
                .as_ref()
                .is_none_or(|previous| previous.0 != place.0 || previous.1 < place.1),
            "snapshot record order",
            Rule::Order,
        )
    }
    fn end(&mut self) -> Result<(), Error> {
        require(
            !self.ended && self.remaining == [0; SECTIONS],
            "snapshot end",
            Rule::SnapshotSequence,
        )?;
        self.ended = true;
        Ok(())
    }
}

/// Encodes bounded frames, retaining only the header, counts and previous identity.
pub struct SnapshotEncoder(SnapshotStreamState);
impl SnapshotEncoder {
    /// Metadata used to construct the sealed prefix before emitting frames.
    pub fn header(&self) -> &SnapshotHeader {
        &self.0.header
    }
    /// Start a snapshot and return its header frame.
    pub fn start(header: SnapshotHeader) -> Result<(Self, Vec<u8>), Error> {
        header.validate()?;
        let bytes = encode_frame_with(kinds::SNAPSHOT_HEADER, |out| {
            header.id.put(out)?;
            header.schema_version.put(out)?;
            header.counts.put(out)
        })?;
        Ok((Self(SnapshotStreamState::new(header)), bytes))
    }
    /// Validate and encode a record. Failure leaves the cursor unchanged.
    pub fn record(&mut self, record: SnapshotRecord) -> Result<Vec<u8>, Error> {
        record.validate()?;
        let bytes = encode_frame_with(kinds::SNAPSHOT_RECORD, |out| record.put(out))?;
        self.0.accept(&record)?;
        Ok(bytes)
    }
    /// Emit the required end marker after all declared records.
    pub fn finish(&mut self) -> Result<Vec<u8>, Error> {
        let bytes = encode_frame_with(kinds::SNAPSHOT_END, |_| Ok(()))?;
        self.0.end()?;
        Ok(bytes)
    }
}

/// Decodes a snapshot without retaining its rows or write history. The caller
/// stages records and commits only after `finish` succeeds. Its oracle must
/// describe the causally closed applied writes recorded by this snapshot.
/// Populate that oracle from section 0. Loss records add no oracle metadata;
/// the consumer validates active losses against merge rows. Only the header, counts and
/// previous record identities are retained between frames. The database consumer
/// checks cross-section completeness, SQL schema rules and app-row visibility;
/// merge's removal computation checks which removal rules actually hold.
pub struct SnapshotDecoder(SnapshotStreamState);
impl SnapshotDecoder {
    /// Extract original slots and claim settlement evidence before the store's
    /// historical signing keys are known. Other sections are counted and skipped;
    /// this is not row validation. A loader must subsequently decode the entire
    /// authenticated snapshot, in runs ([`Self::run_after`], [`Self::append`]),
    /// before installing its data.
    pub fn history_frame(&mut self, bytes: &[u8]) -> Result<Option<SnapshotRecord>, Error> {
        let (kind, mut input) = decode_frame(bytes)?;
        if kind == kinds::SNAPSHOT_END {
            input.finish()?;
            self.0.end()?;
            return Ok(None);
        }
        require(kind == kinds::SNAPSHOT_RECORD, "snapshot record kind", Rule::Kind)?;
        let tag = u8::get(&mut input)?;
        let at = usize::from(tag);
        if at < section::ADMIN || at == section::MIGRATION {
            require(
                !self.0.ended && self.0.remaining.iter().position(|n| *n > 0) == Some(at),
                "snapshot section/count",
                Rule::SnapshotSequence,
            )?;
            self.0.remaining[at] -= 1;
            return Ok(None);
        }
        let record = match at {
            section::ADMIN => SnapshotRecord::Admin(Wire::get(&mut input)?),
            section::KEY_COPY => SnapshotRecord::KeyCopy(Wire::get(&mut input)?),
            section::ANNOUNCEMENT => SnapshotRecord::Announcement(Wire::get(&mut input)?),
            section::CLAIM => SnapshotRecord::Claim(Wire::get(&mut input)?),
            _ => return Err(Error::UnknownTag { field: "snapshot section", tag }),
        };
        input.finish()?;
        record.validate()?;
        self.0.accept(&record)?;
        Ok(Some(record))
    }

    /// Read the initial header frame using coverage from the authenticated sealed prefix.
    pub fn start(
        frame: &[u8],
        prefix: &crate::sealed_snapshot::SnapshotObjectPrefix,
    ) -> Result<Self, Error> {
        let mut input = decode_frame_of(frame, kinds::SNAPSHOT_HEADER, "snapshot header kind")?;
        let header = SnapshotHeader {
            id: Wire::get(&mut input)?,
            schema_version: Wire::get(&mut input)?,
            counts: Wire::get(&mut input)?,
            after: prefix.after,
            through: prefix.through,
        };
        require(header.id.audience == prefix.audience, "snapshot prefix audience", Rule::Audience)?;
        require(
            match prefix.purpose {
                crate::sequence::Purpose::Raise(version) => version == header.schema_version,
                _ => true,
            },
            "snapshot raise version",
            Rule::RaiseVersion,
        )?;
        input.finish()?;
        header.validate()?;
        Ok(Self(SnapshotStreamState::new(header)))
    }
    /// Identity, schema and coverage of this snapshot.
    pub fn header(&self) -> &SnapshotHeader {
        &self.0.header
    }
    /// Decode a record or end marker. Merge checks row invariants using the
    /// supplied oracle. Every error leaves counts and order unchanged.
    pub fn frame<O: WriteSlots>(
        &mut self,
        bytes: &[u8],
        oracle: &O,
    ) -> Result<Option<SnapshotRecord>, O::Error>
    where
        O::Error: From<Error>,
    {
        self.0.frame(ReadFrame::new(bytes)?, oracle)
    }
    /// How many records are still to come of the sections before `section`.
    pub fn left_before(&self, section: usize) -> u64 {
        self.0.remaining[..section].iter().fold(0, |sum, count| sum.saturating_add(*count))
    }
    /// Begin a run of the frames that come after the next `frames` ones, to be
    /// decoded apart from them, as on another thread.
    pub fn run_after(&self, frames: u64) -> SnapshotRun {
        let mut state = SnapshotStreamState::new(self.0.header.clone());
        state.remaining = self.0.remaining;
        let mut left = frames;
        for count in &mut state.remaining {
            let passed = left.min(*count);
            *count -= passed;
            left -= passed;
        }
        // The frame after the last record is the end marker.
        state.ended = self.0.ended || left > 0;
        SnapshotRun { state, first: None }
    }
    /// Go on after `run`, which began where the frames accepted so far end.
    /// Its first record is refused here unless it follows the last one: the
    /// run couldn't compare the two.
    pub fn append(&mut self, run: SnapshotRun) -> Result<(), Error> {
        let SnapshotRun { mut state, first } = run;
        match &first {
            Some(first) => self.0.follows(first)?,
            None => state.previous = self.0.previous.take(),
        }
        self.0 = state;
        Ok(())
    }
    /// Refuse truncation, including EOF between records without an end marker.
    pub fn finish(&self) -> Result<(), Error> {
        if self.0.ended {
            Ok(())
        } else {
            Err(Error::Truncated)
        }
    }
}

/// Frames of a snapshot that follow each other, decoded apart from the ones
/// before them. The counts of the header say which section each frame must be
/// of. Only the order of the first record waits for [`SnapshotDecoder::append`].
pub struct SnapshotRun {
    state: SnapshotStreamState,
    /// The first record's section and its place in that section's order.
    first: Option<(usize, RecordKey)>,
}
impl SnapshotRun {
    /// Check the run's next frame, as [`SnapshotDecoder::frame`] does.
    pub fn frame<O: WriteSlots>(
        &mut self,
        frame: ReadFrame<'_>,
        oracle: &O,
    ) -> Result<Option<SnapshotRecord>, O::Error>
    where
        O::Error: From<Error>,
    {
        let record = self.state.frame(frame, oracle)?;
        if self.first.is_none() {
            self.first.clone_from(&self.state.previous);
        }
        Ok(record)
    }
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod tests;
