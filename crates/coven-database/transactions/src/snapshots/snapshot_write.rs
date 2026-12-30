//! A snapshot file streams the counted rows that changed in its slots from one
//! pinned transaction.
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, slot_counter};
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_evidence::Attester;
use coven_database_domains::history::snapshot_view;
use coven_format::next_file::EarlierSnapshot;
use coven_format::snapshot_rows::KeptSlot;
use coven_format::{
    admin::SnapshotFileId,
    merge_fields,
    snapshot::{section, SnapshotEncoder, SnapshotHeader, SnapshotRecord, SECTIONS},
    snapshot_rows::{AppliedWrite, SyncedColumn},
};
use coven_merge::{Audience, WriteId};
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

/// A snapshot failed to read, encode or reach its plaintext consumer.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotWriteError<E> {
    /// Reading committed data failed.
    #[error(transparent)]
    Database(#[from] DbError),
    /// A record could not be encoded.
    #[error(transparent)]
    Format(#[from] coven_format::Error),
    /// The consumer refused a frame.
    #[error("snapshot output: {0}")]
    Output(E),
}

impl<E: coven_foundation::task::CarriesBug> coven_foundation::task::CarriesBug
    for SnapshotWriteError<E>
{
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        match self {
            Self::Database(error) => error.bug(),
            Self::Format(_) => None,
            Self::Output(error) => error.bug(),
        }
    }
}

/// What a written snapshot's announcement and writer need of it.
#[derive(Debug)]
pub struct Written {
    /// Its breaking version, read in the transaction that reads its schema
    /// version (§16.3).
    pub breaking_version: u32,
    /// The root of what its signer attested in it, which its announcement
    /// signs (D7.5).
    pub attests: Option<[u8; 32]>,
}

/// Write the snapshot file `id`. With `earlier`, the audience's newest snapshot,
/// the file may start after one of its slots, and lists the rows that changed
/// since then (§16.2); without it, the file is whole. `attester` is given for a
/// raise's snapshot, whose signer attests the claims of the tables the raise
/// gives owners and those of its own migration writes.
#[expect(
    clippy::too_many_arguments,
    reason = "the file's identity, what it is made from and where it goes"
)]
pub fn write<E>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    id: SnapshotFileId,
    earlier: Option<&EarlierSnapshot>,
    attester: Option<&Attester>,
    begin: impl FnOnce(&SnapshotHeader) -> Result<(), E>,
    mut emit: impl FnMut(Vec<u8>) -> Result<(), E>,
) -> Result<Written, SnapshotWriteError<E>> {
    let through = coven_database_base::sequence::applied(db)?;
    let audience = id.audience.clone();
    let mut counts = [0; SECTIONS];
    let mut columns = BTreeSet::new();
    let after = snapshot_view::gather(db, call, &audience, earlier)?;
    gather_writes(db, after, through)?;
    counts[section::LISTED] = snapshot_view::count_listed(db)?;
    let mut count = |record: SnapshotRecord| -> Result<(), DbError> {
        counts[record.section()] += 1;
        match &record {
            SnapshotRecord::Merge(merged) => {
                let table = &merged.state.row().table;
                columns.extend(
                    merged.state.cells().keys().map(|column| (table.clone(), column.clone())),
                );
            }
            SnapshotRecord::Loss(loss) => {
                if let coven_format::loss::LossValues::Cell { column, .. } = &loss.values {
                    columns.insert((loss.row.table.clone(), column.clone()));
                }
            }
            _ => (),
        }
        list_writes(db, after, record.writes())
    };
    visit_rows(db, call, schema, &audience, &mut count)?;
    if audience == Audience::Store {
        visit_slots(db, after, through, &mut count)?;
    }
    // Its records open what the rows' records name, by the same writes.
    let evidence = coven_database_domains::history::snapshot_evidence::evidence(
        db, call, schema, &id, attester,
    )?;
    counts[section::EVIDENCE] = evidence.records.len() as u64;
    let claims = coven_database_base::sequence::claims(db)?;
    counts[section::CLAIM] = claims.len() as u64;
    // What each device's writes had read of each audience follows from the
    // migration writes, which one store snapshot lists for all of them.
    let migrations = match &audience {
        Audience::Store => coven_database_domains::history::shared_reads::landed(db)?,
        Audience::Circle(_) => Vec::new(),
    };
    counts[section::MIGRATION] = migrations.len() as u64;
    list_writes(db, after, migrations.iter().map(|migration| migration.write))?;
    counts[section::WRITE] = count_writes(db)?;
    counts[section::COLUMN] = columns.len() as u64;
    let breaking = coven_database_base::write_schema::breaking_version(db)?;
    let (mut encoder, header) = SnapshotEncoder::start(SnapshotHeader {
        id,
        schema_version: coven_database_base::transaction_constants::schema_version(db, call)?,
        after,
        through,
        counts,
    })?;
    begin(encoder.header()).map_err(SnapshotWriteError::Output)?;
    emit(header).map_err(SnapshotWriteError::Output)?;
    let mut record = |record| emit(encoder.record(record)?).map_err(SnapshotWriteError::Output);
    visit_writes(db, |write| record(SnapshotRecord::Write(write)))?;
    for (table, column) in columns {
        record(SnapshotRecord::Column(SyncedColumn { table, column }))?;
    }
    snapshot_view::listed(db, |row| record(SnapshotRecord::Listed(row)))?;
    visit_rows(db, call, schema, &audience, &mut record)?;
    for evidence in evidence.records {
        record(SnapshotRecord::Evidence(evidence))?;
    }
    if audience == Audience::Store {
        visit_slots(db, after, through, &mut record)?;
    }
    for claim in claims {
        record(SnapshotRecord::Claim(claim))?;
    }
    for migration in migrations {
        record(SnapshotRecord::Migration(migration))?;
    }
    forget_writes(db)?;
    snapshot_view::forget_gathered(db)?;
    emit(encoder.finish()?).map_err(SnapshotWriteError::Output)?;
    Ok(Written { breaking_version: breaking, attests: evidence.attests })
}

/// Pass the records of each listed row to `visit`, in the order of a file's
/// sections.
fn visit_rows<E: From<DbError>>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    mut visit: impl FnMut(SnapshotRecord) -> Result<(), E>,
) -> Result<(), E> {
    snapshot_view::rows(db, call, schema, audience, |row| visit(SnapshotRecord::Merge(row)))?;
    snapshot_view::losses(db, audience, |loss| visit(SnapshotRecord::Loss(loss)))?;
    coven_database_domains::history::past_changes::visit(db, audience, |past| {
        visit(SnapshotRecord::PastChange(past))
    })?;
    snapshot_view::creations(db, audience, |creation| visit(SnapshotRecord::Creation(creation)))
}

/// Pass the original admin entry, key copy or announcement of each slot after
/// `after` through `through` to `visit`, in the order of a file's sections.
fn visit_slots<E: From<DbError>>(
    db: &StoreSql,
    after: u64,
    through: u64,
    mut visit: impl FnMut(SnapshotRecord) -> Result<(), E>,
) -> Result<(), E> {
    for kind in ["admin", "key", "announcement"] {
        db.for_each(
            "SELECT slot,kind,record,applied FROM _coven_slot_records WHERE kind=?1 AND slot>?2 AND slot<=?3 ORDER BY slot",
            params![kind, after.to_be_bytes(), through.to_be_bytes()],
            |r| {
                hosted(|| {
                    visit(match coven_database_base::sequence::kept_slot(r).map_err(DbError::from)? {
                        KeptSlot::Admin(admin) => SnapshotRecord::Admin(admin),
                        KeptSlot::KeyCopy(original) => SnapshotRecord::KeyCopy(original),
                        KeptSlot::Announcement(original) => SnapshotRecord::Announcement(original),
                    })
                })
            },
        )
        .map_err(Hosted::into_inner)?;
    }
    Ok(())
}

/// Gather the applied writes that a file lists (§16.5): each one that this
/// device keeps of its slots, and each device's last one. [`list_writes`] adds
/// those of the earlier slots that a record names. `_coven_snapshot_writes`, a
/// temporary table that [`forget_writes`] drops, has them in the order of a
/// file.
fn gather_writes(db: &StoreSql, after: u64, through: u64) -> Result<(), DbError> {
    db.batch(
        "CREATE TEMP TABLE _coven_snapshot_writes (
        device BLOB NOT NULL,number BLOB NOT NULL,id INTEGER NOT NULL,PRIMARY KEY(device,number)) WITHOUT ROWID;",
    )?;
    db.execute(
        &format!(
            "INSERT INTO temp._coven_snapshot_writes SELECT {WRITE_DEVICE_SQL},number,id FROM _coven_writes WHERE slot>?1 AND slot<=?2"
        ),
        params![after.to_be_bytes(), through.to_be_bytes()],
    )?;
    db.execute(
        &format!(
            "INSERT OR IGNORE INTO temp._coven_snapshot_writes
             SELECT c.device,w.number,w.id FROM _coven_last_claims c JOIN _coven_writes w
             ON w.id=(SELECT id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=c.device AND slot IS NOT NULL ORDER BY number DESC LIMIT 1)"
        ),
        [],
    )?;
    Ok(())
}

/// List `writes`, which a record of a file that starts after `after` names. A
/// whole file lists each one already.
fn list_writes(
    db: &StoreSql,
    after: u64,
    writes: impl Iterator<Item = WriteId>,
) -> Result<(), DbError> {
    if after == 0 {
        return Ok(());
    }
    for write in writes {
        db.execute(
            &format!(
                "INSERT OR IGNORE INTO temp._coven_snapshot_writes SELECT ?1,number,id FROM _coven_writes WHERE {WRITE_DEVICE_SQL}=?1 AND number=?2"
            ),
            params![write.device, write.number.to_be_bytes().as_slice()],
        )?;
    }
    Ok(())
}

fn count_writes(db: &StoreSql) -> Result<u64, DbError> {
    Ok(db
        .query_row("SELECT count(*) FROM temp._coven_snapshot_writes", [], |r| r.get::<_, i64>(0))?
        as u64)
}

/// Pass each listed write to `visit`, by device and number.
fn visit_writes<E: From<DbError>>(
    db: &StoreSql,
    mut visit: impl FnMut(AppliedWrite) -> Result<(), E>,
) -> Result<(), E> {
    db.for_each(
        "SELECT w.timestamp,w.number,w.read_through,w.slot,w.schema_version FROM temp._coven_snapshot_writes n CROSS JOIN _coven_writes w ON w.id=n.id ORDER BY n.device,n.number",
        [],
        |r| hosted(|| visit(read_write(r).map_err(DbError::from)?)),
    )
    .map_err(Hosted::into_inner)
}

fn forget_writes(db: &StoreSql) -> Result<(), DbError> {
    db.batch("DROP TABLE temp._coven_snapshot_writes")?;
    Ok(())
}

/// The applied write `r` holds.
pub fn read_write(r: &sqlive::rusqlite::Row<'_>) -> sqlive::rusqlite::Result<AppliedWrite> {
    let timestamp = decoded(merge_fields::decode_timestamp(&r.get::<_, Vec<u8>>(0)?))?;
    Ok(AppliedWrite {
        id: WriteId { device: timestamp.device(), number: counter(r.get(1)?)? },
        timestamp,
        read_through: counter(r.get(2)?)?,
        slot: slot_counter(r.get(3)?)?,
        schema_version: r.get(4)?,
    })
}
