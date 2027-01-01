//! A snapshot's checked records, staged while its body streams, until one load
//! reads them (§16.2, §21.2): in temporary tables of the input connection, or,
//! for a library with no rows, in a file that the load attaches to the writer.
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
use coven_database_domains::staging::staged_tables;
use coven_database_transactions::snapshots::snapshot_preparation::StagedIn;
use coven_format::{
    admin::SnapshotFileId, sealed_snapshot::SnapshotObjectPrefix, snapshot::SnapshotHeader,
    snapshot_stream::SnapshotChunkDecoder,
};
use coven_foundation::locks::read_unpoisoned;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

#[path = "snapshot_batch.rs"]
mod batch;
#[path = "staging_file.rs"]
mod file;
#[path = "staged_records.rs"]
mod records;
#[path = "staged_tables.rs"]
mod tables;
#[cfg(any(test, feature = "test-utils"))]
pub use file::AttachRefusal;
use file::StagingFile;
pub(crate) use file::StagingFiles;
use tables::{Digests, FiledRows, Inserts, StagedTables, TableDigests};

/// Have the input connection, which stages the snapshots of a library with
/// rows in temporary tables, keep them in files. Opening refuses a SQLite built
/// to keep them in memory. They go with the connection: no restart finds them.
/// Only the snapshot loader names these tables.
pub(super) fn keep_tables_in_files(db: &StoreSql) -> Result<(), DbError> {
    Ok(db.batch("PRAGMA temp_store=FILE;")?)
}

#[path = "staged_damage.rs"]
mod damage;
pub use coven_database_base::snapshot_error::StagedDigest;
use damage::with_staged_digest;
#[cfg(any(test, feature = "test-utils"))]
pub use damage::StagedDamage;

/// The staging file of the load that runs, for the writer to attach.
pub(crate) struct LoadFile<'a> {
    /// None where the records are in temporary tables.
    file: Option<&'a StagingFile>,
    /// Why the writer could not detach it, once the load ended.
    undetached: &'a Cell<Option<DbError>>,
}

/// Run `load` on `writer`, which has no transaction open, telling it where it
/// reads the staged records. The writer has the staging file attached for the
/// load alone, whether it commits, fails or panics.
pub(crate) fn reading_staged<R>(
    from: &LoadFile<'_>,
    writer: &mut StoreSql,
    schema: &WriteSchema,
    load: impl FnOnce(&mut StoreSql, StagedIn<'_>) -> Result<R, DbError>,
) -> Result<R, DbError> {
    let Some(file) = from.file else { return load(writer, StagedIn::Temporary) };
    let attachment = file::attach(file, writer, schema)?;
    let loaded = coven_foundation::task::caught_sync("load a snapshot", || {
        load(writer, attachment.staged())
    })
    .unwrap_or_else(|bug| Err(DbError::Bug(bug)));
    from.undetached.set(file::detach(writer, attachment).err());
    loaded
}

/// Whether `stagings` are of one load, whose file has them all, or are in
/// temporary tables.
pub(crate) fn of_one_load(stagings: &[SnapshotStaging]) -> bool {
    let load = |staging: &SnapshotStaging| staging.tables.as_ref().map(|tables| tables.load);
    stagings.windows(2).all(|two| load(&two[0]) == load(&two[1]))
}

impl InputDatabase {
    /// Run `run` in one transaction of the connection that stages for the load
    /// `load`: its file's, or the input one.
    fn on_staging<R>(
        &self,
        load: Option<u64>,
        run: impl FnOnce(&StoreSql) -> Result<R, DbError>,
    ) -> Result<R, DbError> {
        match load {
            None => self.write(|db, _| run(db)),
            Some(load) => {
                self.files.with(load, |file| file.with(|connection| connection.transaction(run)))
            }
        }
    }

    /// Create the tables of a staging for the load `load`, whose stream
    /// `decoder` reads.
    fn begin_staging(
        &self,
        schema: &WriteSchema,
        load: Option<u64>,
        decoder: SnapshotChunkDecoder,
    ) -> Result<(StagedTables, Box<StagingState>), DbError> {
        let id = self.stagings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let layout = SnapshotLayout::new(schema);
        if let Some(load) = load {
            self.files.begin_staging(load, schema)?;
        }
        let created = self.on_staging(load, |db| StagedTables::create(db, &layout, id, load));
        let tables = match (created, load) {
            (Ok(tables), _) => tables,
            (Err(error), None) => return Err(error),
            (Err(error), Some(load)) => {
                return Err(beside_cleanup(error, self.files.end_staging(load)))
            }
        };
        let computed = tables.computed(&layout);
        let state = StagingState {
            decoder,
            inserts: Inserts::new(&layout, &tables),
            digests: TableDigests::new(&tables, computed),
            filed: vec![FiledRows::default(); computed],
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

    /// End a staging that no load took, and remove its records: its temporary
    /// tables, or the load's file once no other staging of the load goes on.
    fn remove_staging(&self, schema: &WriteSchema, staging: &StagedTables) -> Result<(), DbError> {
        match staging.load {
            None => self.with_writer(|writer, _| {
                writer.transaction(|db| {
                    staged_tables::remove(db, &SnapshotLayout::new(schema), staging.id)
                })
            }),
            Some(load) => self.files.end_staging(load),
        }
    }

    /// Run one load over `stagings`, the last phase of each: `consume` reads
    /// their records, beside one input transaction, and commits the load, and
    /// then the records are removed, before this returns (§16.2). They are all
    /// in temporary tables, or all in the file of one load.
    ///
    /// The load has one outcome, the one `consume` returns. Its commit is on
    /// the store's database, so once it has succeeded nothing that fails where
    /// the records are fails the call. When `consume` fails, a removal that
    /// fails too is reported beside it. The connection that `consume` gets staged
    /// the records: it is in the input transaction, or in none where the records
    /// are in a file.
    pub(crate) fn read_staged<T, S: AsMut<[SnapshotStaging]>>(
        &self,
        schema: &WriteSchema,
        stagings: &mut S,
        consume: impl FnOnce(
            &StoreSql,
            &LoadFile<'_>,
            &coven_database_domains::staging::input_preparation::PreparedInputs<'_>,
            &mut S,
        ) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        match stagings.as_mut().iter().find_map(|staging| staging.tables.as_ref()?.load) {
            None => self.read_staged_in(schema, None, stagings, consume),
            Some(load) => self.files.with(load, |file| {
                self.read_staged_in(schema, Some((load, file)), stagings, consume)
            }),
        }
    }

    /// [`Self::read_staged`], of records in the file of a load or in temporary
    /// tables.
    fn read_staged_in<T, S: AsMut<[SnapshotStaging]>>(
        &self,
        schema: &WriteSchema,
        filed: Option<(u64, &StagingFile)>,
        stagings: &mut S,
        consume: impl FnOnce(
            &StoreSql,
            &LoadFile<'_>,
            &coven_database_domains::staging::input_preparation::PreparedInputs<'_>,
            &mut S,
        ) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let layout = SnapshotLayout::new(schema);
        let (load, file) = filed.unzip();
        self.with_writer(|writer, _| {
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(made) = coven_foundation::locks::lock_unpoisoned(&self.damage_staged).take()
            {
                let first = stagings.as_mut().iter().find_map(|staging| staging.tables.as_ref());
                let first = first.ok_or(DbError::Invariant {
                    what: "a test damages a staging that holds its records",
                })?;
                let damage = |db: &StoreSql| damage::damage(db, &layout, first, made);
                match file {
                    None => writer.transaction(damage)?,
                    Some(file) => file.with(|connection| connection.transaction(damage))?,
                }
            }
            let undetached = Cell::new(None);
            // What `consume` returned once it succeeded: the load has landed.
            let mut landed = None;
            let read = writer.transaction(|input| {
                let inputs =
                    coven_database_domains::staging::input_preparation::PreparedInputs::new(input)?;
                let read = |db: &StoreSql| {
                    stagings
                        .as_mut()
                        .iter()
                        .try_for_each(|staging| damage::unchanged(db, schema, &layout, staging))?;
                    let file = LoadFile { file, undetached: &undetached };
                    landed = Some(consume(db, &file, &inputs, stagings)?);
                    Ok(())
                };
                match file {
                    None => read(input)?,
                    Some(file) => file.with(|db| read(db))?,
                }
                inputs.finish()
            });
            let result = match (landed, read) {
                (Some(result), read) => {
                    if let Err(error) = read {
                        tracing::warn!(%error, "a load landed; ending its input transaction failed");
                    }
                    Ok(result)
                }
                (None, Err(error)) => Err(match file {
                    None => with_staged_digest(writer, stagings.as_mut(), error),
                    Some(file) => {
                        file.with(|db| Ok(with_staged_digest(db, stagings.as_mut(), error)))?
                    }
                }),
                (None, Ok(())) => Err(DbError::Invariant {
                    what: "a load's input transaction that succeeded ran the load",
                }),
            };
            let removed = match load {
                None => writer.transaction(|db| {
                    #[cfg(any(test, feature = "test-utils"))]
                    if self.files.faults.removal.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return Err(damage::removal_failure());
                    }
                    stagings
                        .as_mut()
                        .iter()
                        .filter_map(|staging| staging.tables.as_ref())
                        .try_for_each(|tables| staged_tables::remove(db, &layout, tables.id))
                }),
                Some(load) => self.files.end_load(load),
            };
            // Stagings in temporary tables that could not be dropped keep them,
            // and dropping the staging removes them. Should that fail too, no
            // staging names them again, so no load reads them, and they go with
            // the connection. A file that could not be deleted stays until the
            // next open of the store that can write.
            if removed.is_ok() || load.is_some() {
                stagings.as_mut().iter_mut().for_each(SnapshotStaging::taken);
            }
            let cleanup = match (undetached.take(), removed) {
                (Some(detaching), Err(error)) => {
                    tracing::error!(%error, "removing staged snapshot records failed");
                    Err(detaching)
                }
                (Some(detaching), Ok(())) => Err(detaching),
                (None, removed) => removed,
            };
            match (result, cleanup) {
                (Ok(result), Err(error)) => {
                    tracing::warn!(%error, "a load landed; removing its staged records failed");
                    Ok(result)
                }
                (Ok(result), Ok(())) => Ok(result),
                (Err(operation), cleanup) => Err(beside_cleanup(operation, cleanup)),
            }
        })
    }
}

/// `operation`, which failed, with the failure of the removal after it, if that
/// failed too.
fn beside_cleanup(operation: DbError, cleanup: Result<(), DbError>) -> DbError {
    match cleanup {
        Ok(()) => operation,
        Err(cleanup) => {
            DbError::StagingCleanup { operation: Box::new(operation), cleanup: Box::new(cleanup) }
        }
    }
}

/// The stagings of one load, which [`StoreDatabase::begin_load`] begins. They
/// are together in the load's file if the library had no rows then, and in
/// temporary tables of the input connection otherwise (§16.2).
pub struct LoadStagings {
    database: StoreDatabase,
    /// The number of the load that stages in a file.
    load: Option<u64>,
}

impl LoadStagings {
    /// Begin staging the snapshot `id`, whose signed prefix is `prefix`
    /// (§16.2). Nothing outside the loader reads what it stages.
    pub async fn stage_snapshot(
        &self,
        id: SnapshotFileId,
        prefix: SnapshotObjectPrefix,
    ) -> Result<SnapshotStaging, DbError> {
        let decoder = SnapshotChunkDecoder::new(prefix);
        let (database, load) = (self.database.clone(), self.load);
        // The staging is made where its tables are, so a caller that stopped
        // waiting drops it, and its records go.
        self.database
            .call(move |inner| {
                let (tables, state) =
                    inner.inputs.begin_staging(&inner.access.write_schema, load, decoder)?;
                Ok::<_, DbError>(SnapshotStaging {
                    database,
                    expected: id,
                    tables: Some(tables),
                    phase: Phase::Streaming(state),
                    batches: 0,
                    time: std::time::Duration::ZERO,
                })
            })
            .await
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
    /// decoded, checked and committed in one transaction, outside
    /// the application writer (§21.2). The state, near a kilobyte with its
    /// decoder, lives on the heap: each batch moves it to the blocking pool
    /// and back, and every future holding the staging carries what is inline.
    Streaming(Box<StagingState>),
    /// The stream checked out to its end marker.
    Staged {
        header: SnapshotHeader,
        /// The digests of the records as staging wrote them, and of what it
        /// worked out of them, which each load compares with what the disk has
        /// before it reads any (§16.2).
        digests: Digests,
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
    /// The rows written so far to each rows table of a staging file; empty for
    /// temporary tables.
    filed: Vec<FiledRows>,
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
        // cancelled or panicking, or when a load could not remove them. What
        // is staged goes when the store closes too, whether this removal ran
        // before it or finds the store closed. Nobody waits for the removal,
        // so a bug in it goes to the store's bug sink.
        let bugs = self.database.bugs.clone();
        let remove = move |inner: &DatabaseInner| {
            let removed =
                coven_foundation::task::caught_sync("remove an abandoned snapshot staging", || {
                    inner.call(|inner| {
                        inner.inputs.remove_staging(&inner.access.write_schema, &tables)
                    })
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
    /// Begin staging the snapshots that one load reads (§16.2): in a file if the
    /// library has no rows now. The load looks for rows again once it has the
    /// writer.
    pub async fn begin_load(&self) -> Result<LoadStagings, DbError> {
        let load = self
            .call(|inner| {
                let empty = inner.access.with_committed(|db, _| {
                    coven_database_transactions::snapshots::snapshot_install::library_is_empty(
                        db,
                        &inner.access.write_schema,
                    )
                })?;
                Ok::<_, DbError>(empty.then(|| inner.inputs.files.next_load()))
            })
            .await?;
        Ok(LoadStagings { database: self.clone(), load })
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

    /// The records staged now, for each staging that hasn't ended: the rows of
    /// its tables.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn staged_snapshot_records(&self) -> Result<u64, DbError> {
        self.call(|inner| {
            let mut count = 0;
            inner.inputs.each_connection(|db| {
                let mut in_schema = |schema: &str| {
                    let tables = db.query(
                        "SELECT name FROM pragma_table_list WHERE schema=?1 AND type='table' AND name GLOB '_coven_staged_*'",
                        [schema],
                        |row| row.get::<_, String>(0),
                    )?;
                    for table in tables {
                        count += db.query_row(
                            &format!(
                                "SELECT count(*) FROM {schema}.{}",
                                sqlive::sql::identifier(&table)
                            ),
                            [],
                            |row| row.get::<_, i64>(0),
                        )?;
                    }
                    Ok::<_, DbError>(())
                };
                in_schema("main").and_then(|()| in_schema("temp")).expect("counting staged records");
            });
            Ok::<_, DbError>(count)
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
            error = beside_cleanup(error, Err(cleanup));
        }
    }
    error
}

impl SnapshotStaging {
    /// The plaintext that a caller stages at a time: 16 chunks, 1 MiB. Each
    /// batch is one transaction and starts its threads anew, so smaller
    /// ones cost more for the same records.
    pub const BATCH: usize = 16 * coven_format::chunks::CHUNK_SIZE;

    fn tables(&self) -> Result<&StagedTables, DbError> {
        self.tables.as_ref().ok_or(DbError::Invariant {
            what: "a staged snapshot is read once, before it is discarded",
        })
    }

    /// Decode one batch of opened plaintext and commit its records together.
    /// After a failure, discard this staging.
    pub async fn stage(&mut self, plaintext: Vec<u8>) -> Result<(), DbError> {
        let (staging, load) = self.tables().map(|tables| (tables.id, tables.load))?;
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
                #[cfg(any(test, feature = "test-utils"))]
                if state.records == 0 {
                    inner.inputs.tests.record_work(|work| work.snapshot_reads += 1);
                }
                inner
                    .inputs
                    .on_staging(load, |db| batch::stage(db, &batch, &mut state, &plaintext))?;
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
        let tables = self.tables()?.clone();
        let Phase::Streaming(state) = std::mem::replace(&mut self.phase, Phase::Failed) else {
            return Err(DbError::Invariant {
                what: "a snapshot stages only until its stream ends or fails",
            });
        };
        let records = state.records;
        let (header, refusal, digests) = self
            .database
            .call(move |inner| {
                #[cfg(any(test, feature = "test-utils"))]
                if let Some(made) = inner.inputs.next_finish_damage() {
                    inner.inputs.on_staging(tables.load, |db| {
                        damage::damage(db, &state.layout, &tables, made)
                    })?;
                }
                inner.inputs.on_staging(tables.load, |db| {
                    state.decoder.finish().map_err(SnapshotError::Format)?;
                    let header = state
                        .decoder
                        .header()
                        .ok_or_else(|| invalid("snapshot has no header"))?
                        .clone();
                    SnapshotMetadata::staged(db, tables.id).validate(header.through)?;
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
        self.phase = Phase::Staged { header, digests, refusal };
        Ok(())
    }

    /// Remove everything staged so far (§16.2).
    pub async fn discard(mut self) -> Result<(), DbError> {
        let Some(tables) = self.tables.take() else {
            return Ok(());
        };
        self.database
            .call(move |inner| inner.inputs.remove_staging(&inner.access.write_schema, &tables))
            .await
    }

    /// Whether `database` staged it: another store's records are not there to
    /// read.
    pub(crate) fn staged_by(&self, database: &StoreDatabase) -> bool {
        Arc::ptr_eq(&self.database.inner, &database.inner)
    }

    /// Its records are gone, with the transaction that removed them.
    fn taken(&mut self) {
        self.tables = None;
    }
}

/// Authenticate the staged write evidence of `staging` for the load reading
/// it, on the connection `db` that staged it (D7.5). A load that runs
/// again reads it once more: the first run met no refusal then.
pub(crate) fn prepare_staged(
    staging: &mut SnapshotStaging,
    db: &StoreSql,
    authorship: &dyn coven_database_domains::Authorship,
) -> Result<coven_database_transactions::snapshots::snapshot_preparation::StagedFile, DbError> {
    let id = staging.tables()?.id;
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
