//! Snapshots of a store as frames, decoded and edited, and loaded into another store.

use crate::test_support::records;
use crate::StoreDatabase;
use coven_format::admin::SnapshotId;
use coven_format::snapshot::SnapshotDecoder;
use coven_format::snapshot::{SnapshotHeader, SnapshotRecord};
use coven_format::snapshot_rows::{AppliedWrite, Stop};
use coven_format::value::Value;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, WriteId};
use coven_merge::{MergeError, Timestamp, WriteOracle};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct Oracle(pub BTreeMap<WriteId, AppliedWrite>);
impl WriteOracle for Oracle {
    type Error = coven_format::Error;
    fn timestamp(&self, id: WriteId) -> Result<Option<Timestamp>, coven_format::Error> {
        Ok(self.0.get(&id).map(|write| write.timestamp))
    }
    fn had_read(&self, reader: WriteId, earlier: WriteId) -> Result<bool, coven_format::Error> {
        let write = self.0.get(&reader).ok_or(MergeError::MissingWrite(reader))?;
        let slot = self.0.get(&earlier).map(|earlier| earlier.slot);
        Ok(coven_merge::had_read(reader, write.read_through, earlier, slot))
    }
}

impl coven_format::snapshot::WriteSlots for Oracle {
    fn slot(&self, id: WriteId) -> Result<Option<coven_merge::Slot>, coven_format::Error> {
        Ok(self.0.get(&id).map(|w| w.slot))
    }
    fn landed(&self, write: WriteId) -> Result<bool, coven_format::Error> {
        Ok(self.0.keys().any(|id| id.device == write.device && id.number >= write.number))
    }
}

/// Change a merge row's cells with `edit`, as a damaged or dishonest body
/// would hold them.
pub fn edit_cells(
    records: &mut [SnapshotRecord],
    row: impl Fn(&coven_merge::RowId) -> bool,
    edit: impl FnOnce(&mut BTreeMap<String, coven_merge::Cell<Value>>),
) {
    let oracle = Oracle(
        records
            .iter()
            .filter_map(|record| match record {
                SnapshotRecord::Write(write) => Some((write.id, write.clone())),
                _ => None,
            })
            .collect(),
    );
    let merged = records
        .iter_mut()
        .find_map(|record| match record {
            SnapshotRecord::Merge(merged) if row(merged.state.row()) => Some(merged),
            _ => None,
        })
        .expect("the snapshot holds the row");
    let mut cells = merged.state.cells().clone();
    edit(&mut cells);
    merged.state = coven_merge::RowState::from_parts(
        merged.state.row().clone(),
        merged.state.generations().clone(),
        cells,
        BTreeMap::new(),
        &oracle,
    )
    .unwrap();
}

/// A value of the wrong type for a TEXT column: SQLite would store it as text.
pub fn unstored_title(records: &mut [SnapshotRecord]) {
    edit_cells(
        records,
        |_| true,
        |cells| cells.get_mut("title").unwrap().value.value = Value::Integer(1),
    );
}

pub fn id(audience: Audience) -> SnapshotId {
    SnapshotId { device: DeviceId(99), number: 1, audience }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotFrames {
    pub prefix: coven_format::sealed_snapshot::SnapshotObjectPrefix,
    pub frames: Vec<Vec<u8>>,
}
impl SnapshotFrames {
    pub fn concat(&self) -> Vec<u8> {
        self.frames.concat()
    }
    /// The files it names, as file retention reads them.
    pub fn file_names(
        &self,
    ) -> Result<
        std::collections::BTreeSet<(
            coven_foundation::id_source::DeviceId,
            coven_foundation::id_source::ObjectId,
        )>,
        coven_database_base::DbError,
    > {
        let mut names = coven_database_domains::SnapshotFileNames::new(self.prefix.clone());
        names.read(&self.concat())?;
        names.finish()
    }
    pub fn input(
        &self,
    ) -> (SnapshotId, coven_format::sealed_snapshot::SnapshotObjectPrefix, std::io::Cursor<Vec<u8>>)
    {
        (decode(self).0.id, self.prefix.clone(), std::io::Cursor::new(self.concat()))
    }
}

pub fn prefix(header: &SnapshotHeader) -> coven_format::sealed_snapshot::SnapshotObjectPrefix {
    coven_format::sealed_snapshot::SnapshotObjectPrefix {
        audience: header.id.audience.clone(),
        key: coven_foundation::id_source::KeyId(uuid::Uuid::from_u128(1)),
        after: header.after,
        through: header.through,
        purpose: coven_format::sequence::Purpose::Ordinary,
    }
}

pub async fn frames(database: &StoreDatabase, audience: Audience) -> SnapshotFrames {
    frames_for(database, id(audience)).await
}

pub async fn frames_for(database: &StoreDatabase, id: SnapshotId) -> SnapshotFrames {
    for record in records(database) {
        database.receive(record.into()).await.unwrap();
    }
    capture(database, id).await
}

/// The snapshot of the database as it stands, without applying its queue.
pub async fn capture(database: &StoreDatabase, id: SnapshotId) -> SnapshotFrames {
    let frames = Arc::new(Mutex::new(Vec::new()));
    let metadata = Arc::new(Mutex::new(None));
    let output = frames.clone();
    let start = metadata.clone();
    database
        .write_snapshot(
            id,
            move |header| {
                *start.lock().unwrap() = Some(prefix(header));
                Ok(())
            },
            move |frame| {
                output.lock().unwrap().push(frame);
                Ok::<_, std::convert::Infallible>(())
            },
        )
        .await
        .unwrap();
    SnapshotFrames {
        prefix: Arc::try_unwrap(metadata).unwrap().into_inner().unwrap().unwrap(),
        frames: Arc::try_unwrap(frames).unwrap().into_inner().unwrap(),
    }
}

pub fn decode(snapshot: &SnapshotFrames) -> (SnapshotHeader, Vec<SnapshotRecord>) {
    let frames = &snapshot.frames;
    let mut decoder = SnapshotDecoder::start(&frames[0], &snapshot.prefix).unwrap();
    let mut oracle = Oracle::default();
    let mut records = Vec::new();
    for frame in &frames[1..] {
        if let Some(record) = decoder.frame(frame, &oracle).unwrap() {
            if let SnapshotRecord::Write(write) = &record {
                oracle.0.insert(write.id, write.clone());
            }
            records.push(record);
        }
    }
    decoder.finish().unwrap();
    (decoder.header().clone(), records)
}

pub fn stream(
    record: &coven_format::write::WriteRecord,
) -> coven_database_transactions::DownloadedWriteStream<std::io::Cursor<Vec<u8>>> {
    let encoder = coven_format::write_stream::WriteEncoder::new(record).unwrap();
    coven_database_transactions::DownloadedWriteStream {
        signer: crate::test_utils::signer(),
        authorship: crate::test_utils::TestAuthorship::write(record),
        header: encoder.header().clone(),
        parts: (0..record.parts.len())
            .map(|index| {
                let bytes = encoder
                    .part_chunks(index)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
                    .concat();
                coven_database_transactions::DownloadedPartStream::Opened(std::io::Cursor::new(
                    bytes,
                ))
            })
            .collect(),
    }
}

/// Stage and load one snapshot. A failure of its body is returned as the
/// staging's or the loader's own verdict, after checking that the reload
/// named this snapshot.
pub async fn load_one<R: std::io::Read + Send + 'static>(
    database: &StoreDatabase,
    expected: SnapshotId,
    prefix: coven_format::sealed_snapshot::SnapshotObjectPrefix,
    plaintext: R,
) -> Result<(), coven_database_base::DbError> {
    let authorship = std::sync::Arc::new(crate::test_utils::TestAuthorship);
    load_one_by(database, expected, prefix, plaintext, authorship).await
}

/// [`load_one`], authenticating the snapshot's evidence by `authorship`.
pub async fn load_one_by<R: std::io::Read + Send + 'static>(
    database: &StoreDatabase,
    expected: SnapshotId,
    prefix: coven_format::sealed_snapshot::SnapshotObjectPrefix,
    plaintext: R,
    authorship: Arc<dyn coven_database_domains::Authorship>,
) -> Result<(), coven_database_base::DbError> {
    let target = prefix.through;
    let staged =
        crate::test_utils::stage_plaintext(database, expected.clone(), prefix, plaintext).await?;
    load_staged(database, expected, target, staged, authorship).await
}

/// Load the one staged snapshot `expected`, which covers the slots through
/// `target`.
pub async fn load_staged(
    database: &StoreDatabase,
    expected: SnapshotId,
    target: u64,
    staged: crate::SnapshotStaging,
    authorship: Arc<dyn coven_database_domains::Authorship>,
) -> Result<(), coven_database_base::DbError> {
    database
        .load_snapshots::<crate::test_support::pending::Record, std::io::Empty>(
            coven_database_transactions::SnapshotReload {
                target,
                snapshots: vec![coven_database_transactions::SnapshotSource::Stored {
                    id: expected.clone(),
                    input: staged,
                }],
                slots: vec![],
                state: database.store_state().await.unwrap(),
                reads: database
                    .store_state()
                    .await
                    .unwrap()
                    .readable_circles(&crate::test_support::member(1)),
                not_left: database
                    .store_state()
                    .await
                    .unwrap()
                    .readable_circles(&crate::test_support::member(1)),
                roles: Vec::new(),
                cutoffs: vec![],
                provider_access: Vec::new(),
                boundaries: vec![],
                operation: None,
                rebuilds: Vec::new(),
                member: crate::test_support::member(1),
                authorship,
            },
            None,
        )
        .await
        .map(drop)
        .map_err(|error| match error {
            coven_database_base::DbError::Snapshot(coven_database_base::SnapshotError::Body {
                snapshot,
                error,
                ..
            }) => {
                assert_eq!(snapshot, expected);
                *error
            }
            error => error,
        })
}

pub async fn assert_loaded_losses(source: &StoreDatabase, target: &StoreDatabase) {
    let snapshot = frames(source, Audience::Store).await;
    target
        .load_snapshots::<crate::test_support::pending::Record, std::io::Cursor<Vec<u8>>>(
            crate::test_support::reload(
                target,
                vec![snapshot.input()],
                vec![],
                Arc::new(crate::test_utils::TestAuthorship),
            )
            .await,
            None,
        )
        .await
        .unwrap();
    assert_eq!(frames(target, Audience::Store).await, snapshot);
    assert_same_losses(source, target).await;
}

/// Load `snapshot`, which a device that migrated the store wrote, into
/// `target` as its raise's, and give the raise, whose slot the stops that wait
/// for a raise take (§18.5).
pub async fn load_raised(
    target: &StoreDatabase,
    snapshot: &SnapshotFrames,
) -> coven_database_base::Boundary {
    let header = decode(snapshot).0;
    let entry = coven_merge::slot(header.through + 1);
    let boundary = coven_database_base::Boundary::SchemaChange(coven_database_base::StoreVersion {
        number: header.schema_version,
        snapshot: header.id.clone(),
        entry,
    });
    let mut reload = crate::test_support::reload::<_, std::io::Empty>(
        target,
        vec![snapshot.input()],
        vec![],
        Arc::new(crate::test_utils::TestAuthorship),
    )
    .await;
    boundary.apply(&mut reload.state);
    let change = coven_format::admin::StoreChange::RaiseSchema {
        version: header.schema_version,
        announcement: entry,
    };
    reload.target = entry.get();
    reload.boundaries = vec![coven_database_transactions::BoundaryCoverage {
        boundary: boundary.clone(),
        included: header.through,
    }];
    reload.slots = vec![coven_database_transactions::IncomingSlot {
        digest: [0x31; 32],
        slot: entry,
        header: coven_format::sequence::SlotHeader {
            device: header.id.device,
            claim: 1,
            author: crate::test_support::member(1),
            after: header.through,
        },
        content: coven_database_transactions::SlotContent::Admin {
            original: crate::test_support::admin_original(entry, &change),
            effect: None,
        },
    }];
    target.load_snapshots::<crate::test_support::pending::Record, _>(reload, None).await.unwrap();
    boundary
}

/// Load the store of `source`, which migrated, into `target` from its raise,
/// check that both have the same records but for the store's admin slots, the
/// raise's among them, and give the raise.
pub async fn assert_raised_losses(
    source: &StoreDatabase,
    target: &StoreDatabase,
) -> coven_database_base::Boundary {
    let snapshot = frames(source, Audience::Store).await;
    let raise = load_raised(target, &snapshot).await;
    let (header, mut expected) = decode(&snapshot);
    for record in &mut expected {
        if let SnapshotRecord::PastChange(past) = record {
            if past.ended == Stop::Pending {
                past.ended = Stop::At(raise.entry());
            }
        }
    }
    let (_, mut loaded) = decode(&frames(target, Audience::Store).await);
    for records in [&mut expected, &mut loaded] {
        records.retain(|record| match record {
            SnapshotRecord::Admin(_) => false,
            SnapshotRecord::Claim(claim) => claim.device != header.id.device,
            _ => true,
        });
    }
    assert_eq!(loaded, expected);
    assert_same_losses(source, target).await;
    raise
}

async fn assert_same_losses(source: &StoreDatabase, target: &StoreDatabase) {
    let loaded = target.lost_values().await.unwrap();
    let expected = source.lost_values().await.unwrap();
    assert_eq!(loaded.len(), expected.len());
    assert!(expected.iter().all(|loss| loaded.contains(loss)));
}
