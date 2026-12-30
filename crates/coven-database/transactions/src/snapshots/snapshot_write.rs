//! Audience snapshots stream the counted prefix from one pinned transaction.
use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, slot_counter};
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_evidence::Attester;
use coven_database_domains::history::snapshot_view;
use coven_format::snapshot_rows::KeptSlot;
use coven_format::{
    admin::SnapshotId,
    merge_fields,
    snapshot::{section, SnapshotEncoder, SnapshotHeader, SnapshotRecord, SECTIONS},
    snapshot_rows::{AppliedWrite, SyncedColumn},
};
use coven_merge::{Audience, WriteId};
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

/// Write the snapshot `id`. `attester` is given for a raise's snapshot, whose
/// signer attests the claims of the tables the raise gives owners and those of
/// its own migration writes.
pub fn write<E>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    id: SnapshotId,
    attester: Option<&Attester>,
    begin: impl FnOnce(&SnapshotHeader) -> Result<(), E>,
    mut emit: impl FnMut(Vec<u8>) -> Result<(), E>,
) -> Result<Written, SnapshotWriteError<E>> {
    let covers = coven_database_base::sequence::applied(db)?;
    let audience = id.audience.clone();
    let mut counts = [0; SECTIONS];
    let mut columns = BTreeSet::new();
    snapshot_view::rows(db, call, schema, &audience, |row| {
        counts[section::MERGE] += 1;
        columns.extend(
            row.state.cells().keys().map(|column| (row.state.row().table.clone(), column.clone())),
        );
        Ok::<_, DbError>(())
    })?;
    snapshot_view::gather(db, call, &audience)?;
    snapshot_view::losses(db, &audience, |loss| {
        counts[section::LOSS] += 1;
        if let coven_format::loss::LossValues::Cell { column, .. } = &loss.values {
            columns.insert((loss.row.table.clone(), column.clone()));
        }
        Ok::<_, DbError>(())
    })?;
    counts[section::LISTED] = snapshot_view::count_listed(db)?;
    counts[section::WRITE] = db
        .query_row(
            "SELECT count(*) FROM _coven_writes WHERE slot<=?1",
            [covers.to_be_bytes()],
            |r| r.get::<_, i64>(0).map(|n| n as u64),
        )
        .map_err(DbError::from)?;
    counts[section::COLUMN] = columns.len() as u64;
    coven_database_domains::history::past_changes::visit(db, &audience, |_| {
        counts[section::PAST_CHANGE] += 1;
        Ok::<_, DbError>(())
    })?;
    coven_database_domains::history::snapshot_view::creations(db, &audience, |_| {
        counts[section::CREATION] += 1;
        Ok::<_, DbError>(())
    })?;
    let evidence = coven_database_domains::history::snapshot_evidence::evidence(
        db, call, schema, &id, attester,
    )?;
    counts[section::EVIDENCE] = evidence.records.len() as u64;
    if audience == Audience::Store {
        for (at, kind) in [
            (section::ADMIN, "admin"),
            (section::KEY_COPY, "key"),
            (section::ANNOUNCEMENT, "announcement"),
        ] {
            counts[at] = db
                .query_row(
                    "SELECT count(*) FROM _coven_slot_records WHERE kind=?1 AND slot<=?2",
                    sqlive::rusqlite::params![kind, covers.to_be_bytes()],
                    |r| r.get::<_, i64>(0).map(|n| n as u64),
                )
                .map_err(DbError::from)?;
        }
    }
    // What each device's writes had read of each audience follows from the
    // migration writes, which one store snapshot lists for all of them.
    let migrations = match &audience {
        Audience::Store => coven_database_domains::history::shared_reads::landed(db)?,
        Audience::Circle(_) => Vec::new(),
    };
    counts[section::MIGRATION] = migrations.len() as u64;
    let claims = coven_database_base::sequence::claims(db)?;
    counts[section::CLAIM] = claims.len() as u64;
    let breaking = coven_database_base::write_schema::breaking_version(db)?;
    let (mut encoder, header) = SnapshotEncoder::start(SnapshotHeader {
        id,
        schema_version: coven_database_base::transaction_constants::schema_version(db, call)?,
        after: 0,
        through: covers,
        counts,
    })?;
    begin(encoder.header()).map_err(SnapshotWriteError::Output)?;
    emit(header).map_err(SnapshotWriteError::Output)?;
    let mut record = |record| emit(encoder.record(record)?).map_err(SnapshotWriteError::Output);
    db.for_each(&format!("SELECT timestamp,number,read_through,slot,schema_version FROM _coven_writes WHERE slot<=?1 ORDER BY {WRITE_DEVICE_SQL},number"),[covers.to_be_bytes()],|r|hosted(|| record(SnapshotRecord::Write(read_write(r).map_err(DbError::from)?)))).map_err(Hosted::into_inner)?;
    for (table, column) in columns {
        record(SnapshotRecord::Column(SyncedColumn { table, column }))?;
    }
    snapshot_view::listed(db, |row| record(SnapshotRecord::Listed(row)))?;
    snapshot_view::rows(db, call, schema, &audience, |row| record(SnapshotRecord::Merge(row)))?;
    snapshot_view::losses(db, &audience, |loss| record(SnapshotRecord::Loss(loss)))?;
    coven_database_domains::history::past_changes::visit(db, &audience, |past| {
        record(SnapshotRecord::PastChange(past))
    })?;
    coven_database_domains::history::snapshot_view::creations(db, &audience, |creation| {
        record(SnapshotRecord::Creation(creation))
    })?;
    for evidence in evidence.records {
        record(SnapshotRecord::Evidence(evidence))?;
    }
    if audience == Audience::Store {
        for kind in ["admin", "key", "announcement"] {
            db.for_each(
                "SELECT slot,kind,record,applied FROM _coven_slot_records WHERE kind=?1 AND slot<=?2 ORDER BY slot",
                sqlive::rusqlite::params![kind, covers.to_be_bytes()],
                |r| {
                    hosted(|| {
                        record(match coven_database_base::sequence::kept_slot(r).map_err(DbError::from)? {
                            KeptSlot::Admin(admin) => SnapshotRecord::Admin(admin),
                            KeptSlot::KeyCopy(original) => SnapshotRecord::KeyCopy(original),
                            KeptSlot::Announcement(original) => SnapshotRecord::Announcement(original),
                        })
                    })
                },
            )
            .map_err(Hosted::into_inner)?;
        }
    }
    for claim in claims {
        record(SnapshotRecord::Claim(claim))?;
    }
    for migration in migrations {
        record(SnapshotRecord::Migration(migration))?;
    }
    snapshot_view::forget_gathered(db)?;
    emit(encoder.finish()?).map_err(SnapshotWriteError::Output)?;
    Ok(Written { breaking_version: breaking, attests: evidence.attests })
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
