//! A snapshot's checked records, staged on the input connection while its
//! body streams, until one load reads them (§16.2, §21.2).
//! Rows, cells, references, past changes and creations are staged as
//! columns of tables of their own, so installing reads fields rather than
//! decoding records again; the few other records keep their frames.

use super::InputDatabase;
use crate::database::{start_call, DatabaseInner, StoreDatabase};
use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::SnapshotMetadata;
use coven_database_domains::staging::snapshot_layout::SnapshotLayout;
use coven_format::{
    admin::SnapshotFileId, sealed_snapshot::SnapshotObjectPrefix, snapshot::SnapshotHeader,
    snapshot_stream::SnapshotChunkDecoder,
};
use coven_foundation::locks::read_unpoisoned;
use std::collections::BTreeSet;
use std::sync::Arc;

#[path = "snapshot_batch.rs"]
mod batch;
#[path = "staged_records.rs"]
mod records;
#[path = "staged_tables.rs"]
mod tables;
use tables::{Inserts, StagedTables, TableDigests};

/// Created with the input connection, in its temporary storage, so staged
/// records go with the connection: no restart finds them. That storage spills
/// to files once the connection's cache fills; opening refuses a SQLite built
/// to keep it in memory. Only the snapshot loader names these tables.
pub(super) fn create_tables(db: &StoreSql) -> Result<(), DbError> {
    db.batch("PRAGMA temp_store=FILE;")?;
    coven_database_domains::history::snapshot_metadata::create_table(db)
}

#[path = "staged_damage.rs"]
mod damage;
pub use coven_database_base::snapshot_error::StagedDigest;
use damage::with_staged_digest;
#[cfg(any(test, feature = "test-utils"))]
pub use damage::StagedDamage;

/// Drop the tables of each of `stagings` that still holds its records, in
/// the transaction of the operation that ends them.
fn remove_all(db: &StoreSql, stagings: &[SnapshotStaging]) -> Result<(), DbError> {
    stagings
        .iter()
        .filter_map(|staging| staging.tables.as_ref())
        .try_for_each(|tables| tables::remove(db, tables))
}

impl InputDatabase {
    /// Create the tables of a staging whose stream `decoder` reads.
    fn begin_staging(
        &self,
        schema: &WriteSchema,
        decoder: SnapshotChunkDecoder,
    ) -> Result<(StagedTables, Box<StagingState>), DbError> {
        let id = self.stagings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let layout = SnapshotLayout::new(schema);
        let tables = self.write(|db, _| StagedTables::create(db, &layout, id))?;
        let state = StagingState {
            decoder,
            inserts: Inserts::new(&layout, id),
            digests: TableDigests::new(&tables),
            layout,
            records: 0,
            columns: BTreeSet::new(),
            unlisted: false,
            refusal: None,
            #[cfg(any(test, feature = "test-utils"))]
            damage_record: self
                .damage_records
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |count| count.checked_sub(1),
                )
                .is_ok(),
        };
        Ok((tables, Box::new(state)))
    }

    /// The damage a test asked for to the staging finishing now, if any.
    #[cfg(any(test, feature = "test-utils"))]
    fn next_finish_damage(&self) -> Option<StagedDamage> {
        let mut damage = coven_foundation::locks::lock_unpoisoned(&self.damage_finishing);
        let (made, count) = (*damage)?;
        *damage = (count > 1).then_some((made, count - 1));
        Some(made)
    }

    /// Remove a staging's records.
    fn remove_staging(&self, staging: &StagedTables) -> Result<(), DbError> {
        self.with_writer(|writer, _| writer.transaction(|db| tables::remove(db, staging)))
    }

    /// Run one load over `stagings`, the last phase of each: `consume` reads
    /// their records in one input transaction and commits the load, and then
    /// the records are removed, before this returns (§16.2).
    ///
    /// The load has one outcome, the one `consume` returns. Its commit is on
    /// the store's database, so once it has succeeded nothing that fails on
    /// the input connection fails the call. When `consume` fails, a removal
    /// that fails too is reported beside it.
    pub(crate) fn read_staged<T, S: AsMut<[SnapshotStaging]>>(
        &self,
        stagings: &mut S,
        consume: impl FnOnce(
            &StoreSql,
            &coven_database_domains::staging::input_preparation::PreparedInputs<'_>,
            &mut S,
        ) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        self.with_writer(|writer, _| {
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(made) = coven_foundation::locks::lock_unpoisoned(&self.damage_staged).take()
            {
                let first = stagings.as_mut().iter().find_map(|staging| staging.tables.as_ref());
                let first = first.map(|tables| tables.id).ok_or(DbError::Invariant {
                    what: "a test damages a staging that holds its records",
                })?;
                writer.transaction(|db| damage::damage(db, first, made))?;
            }
            // What `consume` returned once it succeeded: the load has landed.
            let mut landed = None;
            let read = writer.transaction(|db| {
                stagings.as_mut().iter().try_for_each(|staging| damage::unchanged(db, staging))?;
                let inputs =
                    coven_database_domains::staging::input_preparation::PreparedInputs::new(db)?;
                landed = Some(consume(db, &inputs, stagings)?);
                inputs.finish()
            });
            let result = match (landed, read) {
                (Some(result), read) => {
                    if let Err(error) = read {
                        tracing::warn!(%error, "a load landed; ending its input transaction failed");
                    }
                    Ok(result)
                }
                (None, Err(error)) => Err(with_staged_digest(writer, stagings.as_mut(), error)),
                (None, Ok(())) => Err(DbError::Invariant {
                    what: "a load's input transaction that succeeded ran the load",
                }),
            };
            let removed = writer.transaction(|db| {
                #[cfg(any(test, feature = "test-utils"))]
                if self.fail_removal.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    return Err(damage::removal_failure());
                }
                remove_all(db, stagings.as_mut())
            });
            match removed {
                Ok(()) => {
                    stagings.as_mut().iter_mut().for_each(SnapshotStaging::taken);
                    result
                }
                // Each staging keeps its tables, which dropping it removes.
                // Should that fail too, no staging names them again, so no
                // load reads them, and they go with the connection.
                Err(removal) => match result {
                    Ok(result) => {
                        tracing::warn!(
                            error = %removal,
                            "a load landed; removing its staged records failed"
                        );
                        Ok(result)
                    }
                    Err(operation) => Err(DbError::StagingCleanup {
                        operation: Box::new(operation),
                        cleanup: Box::new(removal),
                    }),
                },
            }
        })
    }
}

/// One snapshot's staging, from its first batch to the load
/// that reads its records, or the discard that removes them (§16.2). It is
/// the one holder of what it stages for that whole operation: its steps are
/// its phases, and the load takes it whole. Dropped while still holding
/// records, as by a cancelled or panicking caller, it removes them.
pub struct SnapshotStaging {
    database: StoreDatabase,
    expected: SnapshotFileId,
    /// Absent once the load that read them removed them.
    tables: Option<StagedTables>,
    phase: Phase,
    /// The batches staged so far, and the time staging them took.
    batches: usize,
    time: std::time::Duration,
}

/// Where a staging is in its operation.
enum Phase {
    /// The body streams in: sync hands it each batch of opened plaintext,
    /// decoded, checked and committed in one input transaction, outside
    /// the application writer (§21.2). The state, near a kilobyte with its
    /// decoder, lives on the heap: each batch moves it to the blocking pool
    /// and back, and every future holding the staging carries what is inline.
    Streaming(Box<StagingState>),
    /// The stream checked out to its end marker.
    Staged {
        header: SnapshotHeader,
        /// The digest of the records as staging wrote them, which every load
        /// compares with what the disk holds before it reads any (§16.2).
        digest: StagedDigest,
        /// The first record that failed the loader's checks as it staged,
        /// and its section: the load refuses the body with it
        /// where it reaches that section.
        refusal: Option<(usize, DbError)>,
    },
    /// A batch or the end of the stream failed; only discarding is left.
    Failed,
}

/// What staging keeps between batches beside its tables.
struct StagingState {
    decoder: SnapshotChunkDecoder,
    layout: SnapshotLayout,
    inserts: Inserts,
    /// The digest of the rows written so far.
    digests: TableDigests,
    /// How many records were decoded so far.
    records: i64,
    /// The columns the snapshot names.
    columns: BTreeSet<(String, String)>,
    /// Whether a merge row, a past change or a creation is of a row that the
    /// snapshot doesn't list.
    unlisted: bool,
    /// The first record that the loader's checks refuse, and its section.
    refusal: Option<(usize, DbError)>,
    /// Whether to cut the next row of a record that keeps its frame, as a test
    /// asked.
    #[cfg(any(test, feature = "test-utils"))]
    damage_record: bool,
}

impl Drop for SnapshotStaging {
    fn drop(&mut self) {
        let Some(tables) = self.tables.take() else {
            return;
        };
        // A staging still has its tables here when its caller abandoned it,
        // cancelled or panicking, or when a load could not remove them. Its
        // connection's temporary storage goes when the store closes, which
        // waits for this removal. Nobody waits for the removal,
        // so a bug in it goes to the store's bug sink.
        let bugs = self.database.bugs.clone();
        let remove = move |inner: &DatabaseInner| {
            let removed =
                coven_foundation::task::caught_sync("remove an abandoned snapshot staging", || {
                    inner.call(|inner| inner.inputs.remove_staging(&tables))
                });
            match removed {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    if !coven_foundation::task::report_carried(bugs.as_ref(), &error) {
                        tracing::error!(%error, "removing an abandoned snapshot staging failed");
                    }
                }
                Err(bug) => coven_foundation::task::report(bugs.as_ref(), &bug),
            }
            Ok::<_, DbError>(())
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            let removing = start_call(
                "remove an abandoned snapshot staging",
                &self.database.bugs,
                self.database.inner.clone(),
                remove,
            );
            #[cfg(any(test, feature = "test-utils"))]
            coven_foundation::locks::lock_unpoisoned(&self.database.writer.abandoned_stagings)
                .push(removing);
            #[cfg(not(any(test, feature = "test-utils")))]
            drop(removing);
        } else if let Some(inner) = read_unpoisoned(&self.database.inner).as_ref() {
            let _removed = remove(inner);
        }
    }
}

impl StoreDatabase {
    /// Begin staging the snapshot `id`, whose signed prefix is `prefix`
    /// (§16.2). Nothing outside the loader reads what it stages.
    pub async fn stage_snapshot(
        &self,
        id: SnapshotFileId,
        prefix: SnapshotObjectPrefix,
    ) -> Result<SnapshotStaging, DbError> {
        let decoder = SnapshotChunkDecoder::new(prefix);
        let (tables, state) = self
            .call(move |inner| inner.inputs.begin_staging(&inner.access.write_schema, decoder))
            .await?;
        Ok(SnapshotStaging {
            database: self.clone(),
            expected: id,
            tables: Some(tables),
            phase: Phase::Streaming(state),
            batches: 0,
            time: std::time::Duration::ZERO,
        })
    }

    /// Where the input connection keeps temporary tables (`PRAGMA temp_store`):
    /// 1 is in files.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn input_temp_store(&self) -> Result<u8, DbError> {
        self.call(|inner| {
            inner.inputs.with_writer(|writer, _| {
                Ok(writer.query_row("PRAGMA temp_store", [], |row| row.get(0))?)
            })
        })
        .await
    }

    /// Make `damage` to a staging before the next load reads
    /// it, as damage to this device's disk would (§19.1).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn damage_next_staged_read(&self, damage: StagedDamage) -> Result<(), DbError> {
        self.call(move |inner| {
            *coven_foundation::locks::lock_unpoisoned(&inner.inputs.damage_staged) = Some(damage);
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Make `damage` to each of the next `count` stagings as it finishes,
    /// before finishing checks it, as damage to this device's disk would
    /// (§19.1).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn damage_staged_finishes(
        &self,
        damage: StagedDamage,
        count: u32,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            *coven_foundation::locks::lock_unpoisoned(&inner.inputs.damage_finishing) =
                Some((damage, count));
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Have each of the next `count` stagings write the first record that
    /// keeps its frame cut to one byte, as if the snapshot had it so: two
    /// stagings of the snapshot agree on it, and a load refuses it (§19.1).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn cut_staged_records(&self, count: u32) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.inputs.damage_records.store(count, std::sync::atomic::Ordering::SeqCst);
            Ok::<_, DbError>(())
        })
        .await
    }

    /// The records staged on the input connection now, for every snapshot:
    /// the rows of every staging's tables, and their applied writes.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn staged_snapshot_records(&self) -> Result<u64, DbError> {
        self.call(|inner| {
            inner.inputs.with_writer(|writer, _| {
                let tables = writer.query(
                    "SELECT name FROM temp.sqlite_schema WHERE type='table' AND name GLOB '_coven_staged_*'",
                    [],
                    |row| row.get::<_, String>(0),
                )?;
                let mut count: i64 = writer.query_row(
                    "SELECT count(*) FROM temp._coven_snapshot_writes",
                    [],
                    |row| row.get(0),
                )?;
                for table in tables {
                    count += writer.query_row(
                        &format!("SELECT count(*) FROM temp.{}", sqlive::sql::identifier(&table)),
                        [],
                        |row| row.get::<_, i64>(0),
                    )?;
                }
                Ok::<_, DbError>(count)
            })
        })
        .await
        .map(|count| count as u64)
    }
}

/// The failure that ends `stagings` before their load runs,
/// reported once each has removed its records, beside any removal that
/// failed (§16.2).
pub(crate) async fn refuse(stagings: Vec<SnapshotStaging>, error: DbError) -> DbError {
    let mut error = error;
    for staging in stagings {
        if let Err(cleanup) = staging.discard().await {
            error =
                DbError::StagingCleanup { operation: Box::new(error), cleanup: Box::new(cleanup) };
        }
    }
    error
}

impl SnapshotStaging {
    /// The plaintext that a caller stages at a time: 16 chunks, 1 MiB. Each
    /// batch is one input transaction and starts its threads anew, so smaller
    /// ones cost more for the same records.
    pub const BATCH: usize = 16 * coven_format::chunks::CHUNK_SIZE;

    fn id(&self) -> Result<i64, DbError> {
        self.tables.as_ref().map(|tables| tables.id).ok_or(DbError::Invariant {
            what: "a staged snapshot is read once, before it is discarded",
        })
    }

    /// Decode one batch of opened plaintext and commit its records together.
    /// After a failure, discard this staging.
    pub async fn stage(&mut self, plaintext: Vec<u8>) -> Result<(), DbError> {
        let staging = self.id()?;
        let Phase::Streaming(mut state) = std::mem::replace(&mut self.phase, Phase::Failed) else {
            return Err(DbError::Invariant {
                what: "a snapshot stages only until its stream ends or fails",
            });
        };
        let expected = self.expected.clone();
        let (state, time) = self
            .database
            .call(move |inner| {
                let started = inner.clock.elapsed();
                let batch = batch::Staging {
                    schema: &inner.access.write_schema,
                    expected: &expected,
                    id: staging,
                    cores: inner.inputs.cores,
                };
                inner.inputs.write(|db, _call| {
                    #[cfg(any(test, feature = "test-utils"))]
                    if state.records == 0 {
                        _call.record_work(|work| work.snapshot_reads += 1);
                    }
                    batch::stage(db, &batch, &mut state, &plaintext)
                })?;
                Ok::<_, DbError>((state, inner.clock.elapsed() - started))
            })
            .await?;
        self.phase = Phase::Streaming(state);
        self.batches += 1;
        self.time += time;
        Ok(())
    }

    /// Refuse a stream without its header, declared records and end marker,
    /// then check its applied writes. Nothing more stages after this; after a
    /// failure, discard this staging.
    pub async fn finish(&mut self) -> Result<(), DbError> {
        let staging = self.id()?;
        let Phase::Streaming(state) = std::mem::replace(&mut self.phase, Phase::Failed) else {
            return Err(DbError::Invariant {
                what: "a snapshot stages only until its stream ends or fails",
            });
        };
        let records = state.records;
        let (header, refusal, digest) = self
            .database
            .call(move |inner| {
                #[cfg(any(test, feature = "test-utils"))]
                if let Some(made) = inner.inputs.next_finish_damage() {
                    inner.inputs.write(|db, _| damage::damage(db, staging, made))?;
                }
                inner.inputs.write(|db, _| {
                    state.decoder.finish().map_err(SnapshotError::Format)?;
                    let header = state
                        .decoder
                        .header()
                        .ok_or_else(|| invalid("snapshot has no header"))?
                        .clone();
                    SnapshotMetadata::staged(db, staging).validate(header.through)?;
                    if state.unlisted {
                        return Err(unlisted());
                    }
                    Ok((header, state.refusal, state.digests.finish()))
                })
            })
            .await?;
        tracing::info!(
            audience = ?header.id.audience,
            records,
            batches = self.batches,
            time = ?self.time,
            "staged snapshot"
        );
        self.phase = Phase::Staged { header, digest, refusal };
        Ok(())
    }

    /// Remove everything staged so far (§16.2).
    pub async fn discard(mut self) -> Result<(), DbError> {
        let Some(tables) = self.tables.take() else {
            return Ok(());
        };
        self.database.call(move |inner| inner.inputs.remove_staging(&tables)).await
    }

    /// Whether `database` staged it: records on another store's input
    /// connection are not there to read.
    pub(crate) fn staged_by(&self, database: &StoreDatabase) -> bool {
        Arc::ptr_eq(&self.database.inner, &database.inner)
    }

    /// Its records are gone, with the transaction that removed them.
    fn taken(&mut self) {
        self.tables = None;
    }
}

/// Authenticate the staged write evidence of `staging` for the load reading
/// it, in that operation's input transaction `db` (D7.5). A load that runs
/// again reads it once more: the first run met no refusal then.
pub(crate) fn prepare_staged(
    staging: &mut SnapshotStaging,
    db: &StoreSql,
    authorship: &dyn coven_database_domains::Authorship,
) -> Result<coven_database_transactions::snapshots::snapshot_preparation::StagedFile, DbError> {
    let id = staging.id()?;
    let Phase::Staged { header, refusal, .. } = &mut staging.phase else {
        return Err(DbError::Invariant {
            what: "a snapshot is read once its stream checked out to its end",
        });
    };
    coven_database_transactions::snapshots::snapshot_preparation::prepare(
        db,
        id,
        header.clone(),
        refusal.take(),
        authorship,
    )
}

fn unlisted() -> DbError {
    invalid("snapshot has a record of a row that it doesn't list")
}

fn check_header(
    schema: &WriteSchema,
    expected: &SnapshotFileId,
    header: &SnapshotHeader,
) -> Result<(), DbError> {
    if header.id != *expected {
        return Err(invalid("snapshot identity differs from the requested object"));
    }
    if !schema.versions.contains(&header.schema_version) {
        return Err(SnapshotError::Schema {
            snapshot: header.schema_version,
            database: *schema.versions.end(),
        }
        .into());
    }
    Ok(())
}

#[cfg(test)]
#[path = "snapshot_staging_tests.rs"]
mod tests;
