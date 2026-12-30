//! A snapshot's checked records, staged on the input connection while its
//! body streams, until one load reads them (§16.2, §21.2).
//! Rows, cells, references, past changes and creations are staged as
//! columns of tables of their own, so installing reads fields rather than
//! decoding records again; the few other records keep their frames.

use super::InputDatabase;
use crate::database::{start_call, DatabaseInner, StoreDatabase};
use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{encoded, sql_value};
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_metadata::SnapshotMetadata;
use coven_database_domains::staging::snapshot_layout::staged_table_name;
use coven_database_domains::staging::snapshot_layout::{SnapshotLayout, TableLayout};
use coven_format::{
    admin::SnapshotFileId,
    merge_fields,
    sealed_snapshot::SnapshotObjectPrefix,
    snapshot::{SnapshotHeader, SnapshotRecord},
    snapshot_rows::{MergeRow, PastChange},
    snapshot_stream::SnapshotChunkDecoder,
    value::Value,
};
use coven_foundation::locks::read_unpoisoned;
use coven_merge::WriteId;
use sqlive::rusqlite::{params, params_from_iter};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Created with the input connection, in its temporary storage, so staged
/// records go with the connection: no restart finds them. That storage spills
/// to files once the connection's cache fills; opening refuses a SQLite built
/// to keep it in memory. Only the snapshot loader names these tables.
pub(super) fn create_tables(db: &StoreSql) -> Result<(), DbError> {
    db.batch("PRAGMA temp_store=FILE;")?;
    coven_database_domains::history::snapshot_metadata::create_table(db)
}

/// One staging's number and the tables that hold its records on the input
/// connection.
struct StagedTables {
    id: i64,
    tables: Vec<String>,
}

#[path = "staged_damage.rs"]
mod damage;
pub use coven_database_base::snapshot_error::StagedDigest;
use damage::with_staged_digest;
#[cfg(any(test, feature = "test-utils"))]
pub use damage::StagedDamage;

/// Each table is sorted by the row, or the section, that its records are of,
/// and none has a column for the audience: a staging has one, its header's. A
/// past change's own entry has an empty column name and foreign key, and the
/// entries of its references have theirs.
fn create_staged(
    db: &StoreSql,
    layout: &SnapshotLayout,
    staging: i64,
) -> Result<Vec<String>, DbError> {
    let mut tables = Vec::new();
    for table in &layout.tables {
        db.batch(&table.create_staged(staging))?;
        tables.push(table.staged(staging));
    }
    let name = |name: &str| staged_table_name(staging, name).trim_start_matches("temp.").to_owned();
    db.batch(&format!(
        "CREATE TEMP TABLE {}(table_name TEXT NOT NULL,key BLOB NOT NULL,generation BLOB NOT NULL,device BLOB NOT NULL,number BLOB NOT NULL,PRIMARY KEY(table_name,key,generation)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(table_name TEXT NOT NULL,column_name TEXT NOT NULL,PRIMARY KEY(table_name,column_name)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(table_name TEXT NOT NULL,key BLOB NOT NULL,PRIMARY KEY(table_name,key)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(table_name TEXT NOT NULL,key BLOB NOT NULL,device BLOB NOT NULL,number BLOB NOT NULL,column_name TEXT NOT NULL,foreign_key BLOB NOT NULL,ended BLOB NOT NULL,incarnation BLOB,reference BLOB,PRIMARY KEY(table_name,key,device,number,column_name,foreign_key)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(table_name TEXT NOT NULL,key BLOB NOT NULL,write_id BLOB NOT NULL,creator BLOB,PRIMARY KEY(table_name,key)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(table_name TEXT NOT NULL,key BLOB NOT NULL,position INTEGER NOT NULL,record BLOB NOT NULL,PRIMARY KEY(table_name,key,position)) WITHOUT ROWID;
         CREATE TEMP TABLE {}(section INTEGER NOT NULL,position INTEGER NOT NULL,record BLOB NOT NULL,PRIMARY KEY(section,position)) WITHOUT ROWID;",
        name("generations"),
        name("columns"),
        name("listed"),
        name("past"),
        name("creations"),
        name("losses"),
        name("records"),
    ))?;
    for name in ["generations", "columns", "listed", "past", "creations", "losses", "records"] {
        tables.push(staged_table_name(staging, name));
    }
    Ok(tables)
}

/// Drop a staging's tables whole.
fn remove(db: &StoreSql, staging: &StagedTables) -> Result<(), DbError> {
    for table in &staging.tables {
        db.batch(&format!("DROP TABLE {table}"))?;
    }
    coven_database_domains::history::snapshot_metadata::remove(db, staging.id)
}

/// Drop the tables of each of `stagings` that still holds its records, in
/// the transaction of the operation that ends them.
fn remove_all(db: &StoreSql, stagings: &[SnapshotStaging]) -> Result<(), DbError> {
    stagings
        .iter()
        .filter_map(|staging| staging.tables.as_ref())
        .try_for_each(|tables| remove(db, tables))
}

/// The statements staging one snapshot runs for its records, written once
/// for its tables.
struct Inserts {
    layout: SnapshotLayout,
    /// Each synced table's row insert, in the layout's order.
    rows: Vec<String>,
    generations: String,
    columns: String,
    listed: String,
    /// Whether the list has a table name and key.
    is_listed: String,
    past: String,
    creations: String,
    losses: String,
    records: String,
}

impl Inserts {
    fn new(layout: SnapshotLayout, staging: i64) -> Self {
        let rows = layout
            .tables
            .iter()
            .map(|table| {
                format!(
                    "INSERT INTO {}({}) VALUES({})",
                    table.staged(staging),
                    table.staged_names().join(","),
                    vec!["?"; table.width() - 1].join(",")
                )
            })
            .collect();
        let insert = |name: &str, columns: &str| {
            let count = columns.split(',').count();
            format!(
                "INSERT INTO {}({columns}) VALUES({})",
                staged_table_name(staging, name),
                (1..=count).map(|i| format!("?{i}")).collect::<Vec<_>>().join(",")
            )
        };
        Self {
            layout,
            rows,
            generations: insert("generations", "table_name,key,generation,device,number"),
            columns: insert("columns", "table_name,column_name"),
            listed: insert("listed", "table_name,key"),
            is_listed: format!(
                "SELECT EXISTS(SELECT 1 FROM {} WHERE table_name=?1 AND key=?2)",
                staged_table_name(staging, "listed")
            ),
            past: insert(
                "past",
                "table_name,key,device,number,column_name,foreign_key,ended,incarnation,reference",
            ),
            creations: insert("creations", "table_name,key,write_id,creator"),
            losses: insert("losses", "table_name,key,position,record"),
            records: insert("records", "section,position,record"),
        }
    }
}

impl InputDatabase {
    fn begin_staging(&self, schema: &WriteSchema) -> Result<(StagedTables, Inserts), DbError> {
        let id = self.stagings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let layout = SnapshotLayout::new(schema);
        let tables = self.write(|db, _| create_staged(db, &layout, id))?;
        Ok((StagedTables { id, tables }, Inserts::new(layout, id)))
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
        self.with_writer(|writer, _| writer.transaction(|db| remove(db, staging)))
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
        /// The digest of the records as staging ended, which every load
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

/// What staging keeps between batches beside its tables: the decoder, the
/// statements that stage records, the records staged so far, the columns the
/// snapshot names, and the first record the loader's checks refuse.
struct StagingState {
    decoder: SnapshotChunkDecoder,
    inserts: Inserts,
    records: i64,
    columns: BTreeSet<(String, String)>,
    refusal: Option<(usize, DbError)>,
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
        let (tables, inserts) =
            self.call(|inner| inner.inputs.begin_staging(&inner.access.write_schema)).await?;
        Ok(SnapshotStaging {
            database: self.clone(),
            expected: id,
            tables: Some(tables),
            phase: Phase::Streaming(Box::new(StagingState {
                decoder: SnapshotChunkDecoder::new(prefix),
                inserts,
                records: 0,
                columns: BTreeSet::new(),
                refusal: None,
            })),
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
    /// (§19.1). Damage to two stagings of one snapshot alike stands for a
    /// snapshot whose own records fail.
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
                inner.inputs.write(|db, call| {
                    stage(
                        db,
                        call,
                        &inner.access.write_schema,
                        &expected,
                        staging,
                        &mut state,
                        &plaintext,
                    )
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
        let expected = self.expected.clone();
        let records = state.records;
        let tables = StagedTables {
            id: staging,
            tables: self.tables.as_ref().map(|tables| tables.tables.clone()).unwrap_or_default(),
        };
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
                    check_header(&inner.access.write_schema, &expected, &header)?;
                    SnapshotMetadata::staged(db, staging).validate(header.through)?;
                    check_listed(db, &state.inserts.layout, staging)?;
                    let digest = damage::digest(db, &tables)?;
                    Ok((header, state.refusal, digest))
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

fn stage(
    db: &StoreSql,
    #[cfg_attr(
        not(any(test, feature = "test-utils")),
        expect(unused_variables, reason = "only tests count coven's work")
    )]
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    expected: &SnapshotFileId,
    staging: i64,
    state: &mut StagingState,
    mut bytes: &[u8],
) -> Result<(), DbError> {
    #[cfg(any(test, feature = "test-utils"))]
    if state.records == 0 {
        call.record_work(|work| work.snapshot_reads += 1);
    }
    let metadata = SnapshotMetadata::staged(db, staging);
    let StagingState { decoder, inserts, records, columns, refusal } = state;
    loop {
        let headed = decoder.header().is_some();
        let record =
            decoder.next_record(&mut bytes, &metadata).map_err(MetadataFailure::snapshot)?;
        if !headed {
            if let Some(header) = decoder.header() {
                check_header(schema, expected, header)?;
            }
        }
        let Some(record) = record else {
            return Ok(());
        };
        if let SnapshotRecord::Write(write) = &record {
            metadata.stage(write)?;
        }
        *records += 1;
        // Once a record is refused the body is, but it is still decoded to
        // its end, so a damaged body is refused for that.
        if refusal.is_some() {
            continue;
        }
        let staged = RecordStaging { db, schema, inserts, position: *records };
        let section = record.section();
        if let Err(refused) = staged.record(record, decoder.frame(), columns)? {
            *refusal = Some((section, refused));
        }
    }
}

/// Where one staging's records go.
struct RecordStaging<'a> {
    db: &'a StoreSql,
    schema: &'a WriteSchema,
    inserts: &'a Inserts,
    /// The record's place in the body, counted from 1.
    position: i64,
}

/// A record the loader's checks accept, or the error refusing it.
type Checked = Result<(), DbError>;

impl RecordStaging<'_> {
    /// Stage one record. Failing to write it fails the batch; a record the
    /// loader refuses is the inner error, which refuses the whole body.
    fn record(
        &self,
        record: SnapshotRecord,
        frame: &[u8],
        columns: &mut BTreeSet<(String, String)>,
    ) -> Result<Checked, DbError> {
        match &record {
            SnapshotRecord::Write(_) => return Ok(Ok(())),
            SnapshotRecord::Column(column) => {
                self.db.execute(&self.inserts.columns, params![column.table, column.column])?;
                columns.insert((column.table.clone(), column.column.clone()));
                return Ok(Ok(()));
            }
            SnapshotRecord::Listed(row) => {
                self.db.execute(&self.inserts.listed, params![row.table, row.key])?;
                return Ok(Ok(()));
            }
            SnapshotRecord::Merge(row) => return self.merged(row, columns),
            SnapshotRecord::PastChange(past) => {
                self.past_change(past)?;
                return Ok(Ok(()));
            }
            SnapshotRecord::Creation(creation) => {
                if let Err(refused) = self.schema.row_table(&creation.row) {
                    return Ok(Err(refused));
                }
                self.db.execute(
                    &self.inserts.creations,
                    params![
                        creation.row.table,
                        creation.row.key,
                        encoded(merge_fields::encode_write_id(&creation.write))?,
                        coven_database_domains::store::ownership::stored_creator(
                            &creation.row,
                            creation.write,
                            &creation.creator,
                        )?
                    ],
                )?;
                return Ok(Ok(()));
            }
            SnapshotRecord::Loss(loss) => {
                if !self.db.query_row(
                    &self.inserts.is_listed,
                    params![loss.row.table, loss.row.key],
                    |row| row.get::<_, bool>(0),
                )? {
                    return Err(unlisted());
                }
                self.db.execute(
                    &self.inserts.losses,
                    params![loss.row.table, loss.row.key, self.position, frame],
                )?;
                return Ok(Ok(()));
            }
            SnapshotRecord::Evidence(_)
            | SnapshotRecord::Admin(_)
            | SnapshotRecord::KeyCopy(_)
            | SnapshotRecord::Announcement(_)
            | SnapshotRecord::Claim(_)
            | SnapshotRecord::Migration(_) => {}
        }
        self.db.execute(
            &self.inserts.records,
            params![record.section() as i64, self.position, frame],
        )?;
        Ok(Ok(()))
    }

    /// A merge row's checks, then its generations, cells and parents.
    fn merged(
        &self,
        merged: &MergeRow,
        columns: &BTreeSet<(String, String)>,
    ) -> Result<Checked, DbError> {
        if let Err(refused) = check_merged(self.schema, merged, columns) {
            return Ok(Err(refused));
        }
        let state = &merged.state;
        let row = state.row();
        let at = self.inserts.layout.position(&row.table);
        let layout = &self.inserts.layout.tables[at];
        let generation = state.generation();
        let writer = state.generations()[&generation];
        let mut values = vec![sqlive::rusqlite::types::Value::Null; layout.width()];
        values[TableLayout::KEY] = row.key.clone().into();
        values[TableLayout::PRESENT] = state.present().into();
        values[TableLayout::GENERATION] = generation.to_be_bytes().to_vec().into();
        values[TableLayout::DEVICE] = writer.device.0.to_be_bytes().to_vec().into();
        values[TableLayout::NUMBER] = writer.number.to_be_bytes().to_vec().into();
        for (j, name) in layout.columns.iter().enumerate() {
            if let Some(cell) = state.cells().get(name) {
                values[layout.value_at(j)] = sql_value(&cell.value.value);
                values[layout.setter_at(j)] = cell.write.device.0.to_be_bytes().to_vec().into();
                values[layout.setter_at(j) + 1] = cell.write.number.to_be_bytes().to_vec().into();
            }
        }
        put_parents(layout, &mut values, |j| {
            state.cells().get(&layout.columns[j]).map(|cell| &cell.value)
        });
        values.remove(TableLayout::AUDIENCE);
        self.db.execute(&self.inserts.rows[at], params_from_iter(values))?;
        for (earlier, write) in state.generations() {
            if *earlier == generation {
                continue;
            }
            self.db.execute(
                &self.inserts.generations,
                params![
                    row.table,
                    row.key,
                    earlier.to_be_bytes().as_slice(),
                    write.device,
                    write.number.to_be_bytes().as_slice()
                ],
            )?;
        }
        Ok(Ok(()))
    }

    /// An entry of a past change, or of one reference of it.
    fn past_change(&self, past: &PastChange) -> Result<(), DbError> {
        let WriteId { device, number } = past.change.write;
        let row = &past.change.row;
        let reference = past
            .reference
            .as_ref()
            .map(|lost| {
                Ok::<_, DbError>((
                    encoded(merge_fields::encode_foreign_key(&lost.foreign_key))?,
                    encoded(merge_fields::encode_reference(&lost.written))?,
                ))
            })
            .transpose()?;
        let (foreign_key, written) = reference.unzip();
        self.db.execute(
            &self.inserts.past,
            params![
                row.table,
                row.key,
                device,
                number.to_be_bytes().as_slice(),
                past.reference.as_ref().map_or("", |lost| lost.column.as_str()),
                foreign_key.unwrap_or_default(),
                coven_database_domains::history::forget_records::stop_bytes(past.ended),
                past.reference.as_ref().map(|lost| lost.incarnation.to_be_bytes().to_vec()),
                written
            ],
        )?;
        Ok(())
    }
}

/// Refuse a snapshot with a merge row, a past change or a creation of a row
/// that it doesn't list (D7.1). Losses are checked as they stage.
fn check_listed(db: &StoreSql, layout: &SnapshotLayout, staging: i64) -> Result<(), DbError> {
    let listed = staged_table_name(staging, "listed");
    // A table of one synced table's rows names it in no column.
    let rows = layout.tables.iter().map(|table| {
        (table.staged(staging), "?1", table.column("key"), Some(table.table.as_str()))
    });
    let others = ["past", "creations"]
        .map(|name| (staged_table_name(staging, name), "r.table_name", "key".into(), None));
    for (records, named, key, name) in rows.chain(others) {
        if db.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM {records} r WHERE NOT EXISTS(
                   SELECT 1 FROM {listed} l WHERE l.table_name={named} AND l.key=r.{key}))"
            ),
            params_from_iter(name),
            |row| row.get::<_, bool>(0),
        )? {
            return Err(unlisted());
        }
    }
    Ok(())
}

fn unlisted() -> DbError {
    invalid("snapshot has a record of a row that it doesn't list")
}

/// The loader's checks of a merge row on its own.
fn check_merged(
    schema: &WriteSchema,
    merged: &MergeRow,
    columns: &BTreeSet<(String, String)>,
) -> Result<(), DbError> {
    let state = &merged.state;
    let row = state.row();
    let table = schema.row_columns(
        row,
        state.present(),
        state.cells().iter().map(|(name, cell)| (name, &cell.value)),
    )?;
    for foreign in &table.foreign_keys {
        let mut setters = foreign.columns.iter().filter_map(|column| {
            state.cells().get(coven_database_base::write_rows::column_name(table, column))
        });
        if let Some(first) = setters.next() {
            if setters.any(|cell| cell.write != first.write) {
                return Err(invalid("multi-column reference setters disagree"));
            }
        }
    }
    if state.generations().is_empty() {
        return Err(invalid("merge row has no generations"));
    }
    for name in state.cells().keys() {
        if !columns.contains(&(row.table.clone(), name.clone())) {
            return Err(invalid("merge cell has no column record"));
        }
    }
    Ok(())
}

/// Stage the parents each column's value carries, by reference pair.
fn put_parents<'a>(
    layout: &TableLayout,
    values: &mut [sqlive::rusqlite::types::Value],
    column: impl Fn(usize) -> Option<&'a coven_merge::ColumnValue<Value>>,
) {
    for (q, (j, key)) in layout.pairs.iter().enumerate() {
        let at = layout.parent_at(q);
        match column(*j).and_then(|value| value.parents.get(key)) {
            Some(parent) => {
                values[at] = parent.row.key.clone().into();
                values[at + 1] = (&parent.row.audience).into();
                values[at + 2] = parent.generation.to_be_bytes().to_vec().into();
            }
            None => {
                values[at] = sqlive::rusqlite::types::Value::Null;
                values[at + 1] = sqlive::rusqlite::types::Value::Null;
                values[at + 2] = sqlive::rusqlite::types::Value::Null;
            }
        }
    }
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
