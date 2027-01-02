//! Sequence fixtures exercise the public database application and claim APIs.
use crate::StoreDatabase;
use coven_database_base::download::{DownloadedPart, DownloadedWrite};
use coven_database_base::{ApplyOutcome, DbError, Slot, StoreState};
use coven_database_transactions::{DownloadedPartStream, DownloadedWriteStream};
use coven_format::write::WriteRecord;
use coven_foundation::id_source::MemberId;
use coven_merge::{slot, Audience};
use std::io::Cursor;

pub fn stream(write: DownloadedWrite) -> DownloadedWriteStream<Cursor<Vec<u8>>> {
    use coven_format::{
        dismissal::WriteFrame,
        merge_fields::encode_write_frame,
        write_stream::{PartHeader, WriteHeaderFrame},
    };
    let mut header = WriteHeaderFrame { header: write.header, parts: vec![] };
    let mut parts = Vec::new();
    let mut leaves = Vec::new();
    for part in write.parts {
        match part {
            DownloadedPart::Opened(part) => {
                let mut frames: Vec<_> = part
                    .rows
                    .iter()
                    .cloned()
                    .map(WriteFrame::Change)
                    .chain(part.executions.iter().cloned().map(WriteFrame::Execution))
                    .chain(part.dismissals.iter().cloned().map(WriteFrame::Dismissal))
                    .collect();
                frames.sort_by_key(|frame| match frame {
                    WriteFrame::Change(row) => (row.row.clone(), None),
                    WriteFrame::Execution(row) => (row.row.clone(), None),
                    WriteFrame::Dismissal(d) => (d.row.clone(), Some((d.target.clone(), d.write))),
                });
                let bytes: Vec<_> =
                    frames.iter().flat_map(|f| encode_write_frame(f).unwrap()).collect();
                header.parts.push(PartHeader {
                    audience: part.audience.clone(),
                    record_count: frames.len() as u64,
                    plaintext_length: bytes.len() as u64,
                });
                leaves.push(coven_format::authorship::part_leaves(&part));
                parts.push(DownloadedPartStream::Opened(Cursor::new(bytes)));
            }
            DownloadedPart::Skipped(audience) => {
                header.parts.push(PartHeader {
                    audience,
                    record_count: 1,
                    plaintext_length: coven_format::FRAME_PREFIX_LEN as u64,
                });
                leaves.push(vec![]);
                parts.push(DownloadedPartStream::Skipped);
            }
        }
    }
    let mut authorship = crate::test_utils::TestAuthorship::for_header(&header, leaves);
    for (part, hasher) in parts.iter().zip(&mut authorship.hashers) {
        if matches!(part, DownloadedPartStream::Skipped) {
            *hasher = None;
        }
    }
    DownloadedWriteStream { header, parts, signer: crate::test_utils::signer(), authorship }
}

pub async fn publish(db: &StoreDatabase) -> Result<(), DbError> {
    publish_through(db, u64::MAX).await
}

/// Claim, land and finish this device's queued writes numbered through
/// `through` as the next slot. As sync downloads it, a write's part in a
/// circle that the device's member doesn't read is unopened (§15.8).
pub async fn publish_through(db: &StoreDatabase, through: u64) -> Result<(), DbError> {
    let records: Vec<_> = crate::test_support::records(db)
        .into_iter()
        .filter(|r| r.header.position.number <= through)
        .collect();
    if records.is_empty() {
        return Ok(());
    }
    let through = records.last().unwrap().header.position.number;
    let applied = db.applied_slot().await?;
    let path = coven_format::path::ObjectPath::slot(
        crate::test_support::store_id(),
        (applied + 1).try_into().unwrap(),
    );
    let bytes = records.iter().flat_map(plaintext).collect::<Vec<_>>();
    let compare = bytes.clone();
    let claim = db
        .begin_claim(coven_database_domains::ClaimWork::Writes(through), move |_| {
            Ok::<_, coven_database_base::DbError>(coven_database_domains::ClaimAttempt {
                membership: None,
                path,
                bytes: Box::new(std::io::Cursor::new(bytes)),
            })
        })
        .await?;
    db.settle_claim(coven_database_domains::ClaimRead::Kept(Some(Box::new(std::io::Cursor::new(
        compare,
    )))))
    .await?;
    let records: Vec<_> = records
        .into_iter()
        .filter(|record| {
            db.inspect_writer(|db, _| {
                coven_database_base::sequence::write_slot(db, record.header.position)
                    .unwrap()
                    .is_none()
            })
        })
        .collect();
    if records.is_empty() {
        return db.finish_claim(None).await;
    }
    let device = records[0].header.position.device;
    let state = db.store_state().await.unwrap();
    let author =
        state.devices.get(&device).map_or_else(|| crate::test_support::member(1), |d| d.member);
    let outcome = db
        .apply_slot::<crate::test_support::pending::Record, _, _>(
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot: slot(applied + 1),
                header: coven_format::sequence::SlotHeader {
                    device,
                    claim: claim.number,
                    author,
                    after: applied,
                },
                content: coven_database_transactions::SlotContent::Writes {
                    size: 1,
                    writes: records
                        .into_iter()
                        .map(|record| stream(downloaded(record, &state, &author)))
                        .collect(),
                },
            },
            crate::test_support::member(1),
            crate::test_utils::idle_writers(),
            || Ok(()),
        )
        .await?;
    assert_eq!(outcome, ApplyOutcome::Applied);
    db.finish_claim(None).await
}

/// The write `record` as a device of `member` downloads it while the store is
/// at `state`.
fn downloaded(record: WriteRecord, state: &StoreState, member: &MemberId) -> DownloadedWrite {
    let parts = record.parts.into_iter().map(|part| match part.audience {
        Audience::Circle(circle) if !state.reads_circle(circle, member) => {
            DownloadedPart::Skipped(part.audience)
        }
        _ => DownloadedPart::Opened(part),
    });
    DownloadedWrite { header: record.header, parts: parts.collect() }
}

#[doc(hidden)]
impl StoreDatabase {
    pub async fn receive(&self, write: DownloadedWrite) -> Result<ApplyOutcome, DbError> {
        self.receive_stream(stream(write), || Ok(())).await
    }
    /// Receive `write`, with `writers` the devices that can still write.
    pub async fn receive_among(
        &self,
        write: DownloadedWrite,
        writers: coven_database_domains::Writers,
    ) -> Result<ApplyOutcome, DbError> {
        self.apply_next(stream(write), writers, || Ok(())).await
    }

    /// Receive `write` in the next slot, or again in its own, while an idle
    /// device can still write.
    pub async fn receive_stream<R, F>(
        &self,
        write: DownloadedWriteStream<R>,
        authenticate: F,
    ) -> Result<ApplyOutcome, DbError>
    where
        R: std::io::Read + Send + 'static,
        F: Fn() -> Result<(), DbError> + Send + 'static,
    {
        self.apply_next(write, crate::test_utils::idle_writers(), authenticate).await
    }

    async fn apply_next<R, F>(
        &self,
        write: DownloadedWriteStream<R>,
        writers: coven_database_domains::Writers,
        authenticate: F,
    ) -> Result<ApplyOutcome, DbError>
    where
        R: std::io::Read + Send + 'static,
        F: Fn() -> Result<(), DbError> + Send + 'static,
    {
        let device = write.header.header.position.device;
        let number = write.header.header.position.number;
        let applied = self.applied_slot().await?;
        let existing = self
            .inspect_writer(|db, _| {
                coven_database_base::sequence::write_slot(db, write.header.header.position)
            })
            .transpose();
        let slot = match existing {
            Some(Ok(slot)) => slot,
            Some(Err(error)) => return Err(error),
            None => slot(applied + 1),
        };
        let state = self.store_state().await.unwrap();
        let author =
            state.devices.get(&device).map_or_else(|| crate::test_support::member(1), |d| d.member);
        self.apply_slot::<crate::test_support::pending::Record, _, _>(
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot,
                header: coven_format::sequence::SlotHeader {
                    device,
                    claim: number,
                    author,
                    after: slot.get() - 1,
                },
                content: coven_database_transactions::SlotContent::Writes {
                    size: 1,
                    writes: vec![write],
                },
            },
            crate::test_support::member(1),
            writers,
            authenticate,
        )
        .await
    }
}

pub fn plaintext(record: &WriteRecord) -> Vec<u8> {
    let encoder = coven_format::write_stream::WriteEncoder::new(record).unwrap();
    let mut bytes = vec![0; encoder.plaintext_length() as usize];
    encoder.encode_plaintext(&mut bytes).unwrap();
    bytes
}

#[doc(hidden)]
impl StoreDatabase {
    pub async fn admin_fixture(
        &self,
        change: coven_format::admin::StoreChange,
        state: coven_database_base::StoreState,
        boundary: Option<coven_database_base::Boundary>,
    ) -> Result<(), DbError> {
        let applied = self.applied_slot().await?;
        let slot =
            boundary.as_ref().map_or(slot(applied + 1), coven_database_base::Boundary::entry);
        self.apply_slot::<crate::test_support::pending::Record, std::io::Empty, _>(
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot,
                header: coven_format::sequence::SlotHeader {
                    device: coven_foundation::id_source::DeviceId(99),
                    claim: slot.get(),
                    author: crate::test_support::member(1),
                    after: slot.get() - 1,
                },
                content: coven_database_transactions::SlotContent::Admin {
                    original: admin_original(slot, &change),
                    effect: Some(coven_database_transactions::AdminEffect {
                        change,
                        state,
                        boundary,
                        reload: None,
                        provider_access: Vec::new(),
                    }),
                },
            },
            crate::test_support::member(1),
            crate::test_utils::idle_writers(),
            || Ok(()),
        )
        .await
        .map(drop)
    }
}

/// Apply an admin entry in the next slot of `db`. A snapshot has at least slot
/// 1, so a store that a test captures before its first write needs one.
pub async fn apply_entry(db: &StoreDatabase) {
    let state = db.store_state().await.unwrap();
    let change = coven_format::admin::StoreChange::RenameStore { name: "Household".into() };
    db.admin_fixture(change, state, None).await.unwrap();
}

pub fn admin_original(
    slot: Slot,
    change: &coven_format::admin::StoreChange,
) -> coven_format::floor::OriginalSlot {
    let path = coven_format::path::ObjectPath::slot(
        crate::test_support::store_id(),
        slot.get().try_into().unwrap(),
    );
    let header = coven_format::sequence::SlotHeader {
        device: coven_foundation::id_source::DeviceId(99),
        claim: slot.get(),
        author: crate::test_support::member(1),
        after: slot.get() - 1,
    };
    // Boundary tests inject the checked policy result directly. Keep the real
    // framed envelope without requiring their synthetic history to contain an
    // announcement; announcement authorization belongs to the sync reader.
    let mut plain = header.encode(&path).unwrap();
    plain.extend(change.encode().unwrap());
    let key = crate::test_utils::TestAuthorship::key();
    let prefix = coven_format::sealed_slot::SlotObjectPrefix {
        format: coven_format::FormatVersion::CURRENT,
        key: key.id(),
        kind: coven_format::sealed_slot::SlotKind::Admin,
    };
    let chunk = key
        .derive()
        .seal_object_chunk(path.as_str(), &prefix.encode().unwrap(), 0, 0, &plain)
        .unwrap();
    let mut object = prefix.encode_chunk(&chunk).unwrap();
    object.extend_from_slice(&[0; 64]);
    coven_format::floor::OriginalSlot { slot, object }
}

pub async fn delete_circle(
    db: &StoreDatabase,
    circle: coven_foundation::id_source::CircleId,
) -> Result<Slot, DbError> {
    let mut state = db.store_state().await.unwrap();
    if let Some(slot) = state.circle_deletions.get(&circle) {
        return Ok(*slot);
    }
    let slot = slot(db.applied_slot().await? + 1);
    state.circle_deletions.insert(circle, slot);
    db.admin_fixture(coven_format::admin::StoreChange::DeleteCircle { circle }, state, None)
        .await?;
    Ok(slot)
}

pub async fn remove_device(
    db: &StoreDatabase,
    device: coven_foundation::id_source::DeviceId,
) -> Slot {
    let mut state = db.store_state().await.unwrap();
    if let Some(value) = state.devices.get_mut(&device) {
        value.state = coven_database_base::DeviceState::Removed;
    }
    let slot = slot(db.applied_slot().await.unwrap() + 1);
    db.admin_fixture(coven_format::admin::StoreChange::RemoveDevice { device }, state, None)
        .await
        .unwrap();
    slot
}

pub fn data(
    db: &StoreDatabase,
    audience: coven_merge::Audience,
) -> (Vec<coven_merge::RowState<coven_format::value::Value>>, Vec<coven_format::loss::Loss>) {
    db.inspect_writer(|db, call| {
        let schema=coven_database_base::schema::Schema::read(db,&[]).unwrap();
        let store=coven_database_domains::merge::merge_store::MergeStore::from_schema(db, call,&schema);
        let rows=db.query("SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE audience=?1 ORDER BY table_name,key",[&audience],coven_database_base::row_queries::read_identity).unwrap().into_iter().map(|row|store.row(&row).unwrap().state).collect();
        let mut losses=Vec::new();
        coven_database_domains::merge::loss_record::visit_table(db,&audience,coven_database_domains::merge::loss_record::LossTable::Stored,|loss|{losses.push(loss);Ok::<_,DbError>(())}).unwrap();
        (rows,losses)
    })
}

/// A reload of `snapshots`, each staged from its plaintext first (§16.2).
pub async fn reload<R: std::io::Read, W>(
    db: &StoreDatabase,
    snapshots: Vec<(
        coven_format::admin::SnapshotFileId,
        coven_format::sealed_snapshot::SnapshotObjectPrefix,
        R,
    )>,
    writes: Vec<DownloadedWriteStream<W>>,
    authorship: std::sync::Arc<dyn coven_database_domains::Authorship>,
) -> coven_database_transactions::SnapshotReload<crate::SnapshotStaging, DownloadedWriteStream<W>> {
    let load = db.begin_load().await.unwrap();
    let mut staged = Vec::new();
    for (id, prefix, input) in snapshots {
        let covers = prefix.through;
        let snapshot =
            crate::test_utils::stage_plaintext(&load, id.clone(), prefix, input).await.unwrap();
        staged.push((id, covers, snapshot));
    }
    let (applied, state, boundaries) = db.inspect_writer(|db, _| {
        (
            coven_database_base::sequence::applied(db).unwrap(),
            coven_database_domains::store::store_state_tables::read(db).unwrap(),
            coven_database_transactions::slots::write_boundary::selected(db)
                .unwrap()
                .into_iter()
                .filter_map(|boundary| {
                    let included = db
                        .query_row(
                            "SELECT included FROM _coven_boundaries WHERE slot=?1",
                            [boundary.entry().get().to_be_bytes()],
                            |r| r.get::<_, Option<Vec<u8>>>(0),
                        )
                        .unwrap();
                    included.map(|included| coven_database_transactions::BoundaryCoverage {
                        boundary,
                        included: coven_database_base::write_encoding::counter(included).unwrap(),
                    })
                })
                .collect(),
        )
    });
    let first = staged.iter().map(|(_, covers, _)| *covers).min().unwrap_or(0);
    let target = applied
        .max(staged.iter().map(|(_, covers, _)| *covers).max().unwrap_or(0))
        .max(first + writes.len() as u64);
    let slots = writes
        .into_iter()
        .enumerate()
        .map(|(i, write)| {
            let slot = slot(first + i as u64 + 1);
            let device = write.header.header.position.device;
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot,
                header: coven_format::sequence::SlotHeader {
                    device,
                    claim: write.header.header.position.number,
                    author: state
                        .devices
                        .get(&device)
                        .map_or(crate::test_support::member(1), |d| d.member),
                    after: slot.get() - 1,
                },
                content: coven_database_transactions::SlotContent::Writes {
                    size: 1,
                    writes: vec![write],
                },
            }
        })
        .collect();
    coven_database_transactions::SnapshotReload {
        snapshots: staged
            .into_iter()
            .map(|(id, _, input)| coven_database_transactions::SnapshotSource::file(id, input))
            .collect(),
        slots,
        target,
        reads: state.readable_circles(&crate::test_support::member(1)),
        not_left: state.readable_circles(&crate::test_support::member(1)),
        state,
        roles: Vec::new(),
        cutoffs: vec![],
        provider_access: Vec::new(),
        boundaries,
        operation: None,
        rebuilds: Vec::new(),
        member: crate::test_support::member(1),
        authorship,
    }
}
