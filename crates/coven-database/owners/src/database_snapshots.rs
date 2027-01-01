//! Snapshot streams and atomic reload through the database owner.

use super::StoreDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_evidence::Attester;
use coven_database_transactions::snapshots::snapshot_preparation::StagedIn;
use coven_foundation::progress::ProgressReport;

impl StoreDatabase {
    /// The sealed bytes a new device replays for `audience` after a
    /// snapshot's coverage (§16.2): each applied writes slot carrying one of
    /// its parts, and for the store every admin, key-copy and announcement
    /// slot too. Local originals without a slot do not request a snapshot of
    /// unpublished data, and slots this installation loaded inside a
    /// snapshot instead of reading count nothing.
    pub async fn snapshot_slot_bytes(
        &self,
        audience: coven_merge::Audience,
        after: u64,
    ) -> Result<u64, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                let mut bytes = 0u64;
                db.for_each("SELECT s.size FROM _coven_write_slot_audiences a JOIN _coven_write_slots s ON s.slot=a.slot WHERE a.audience=?1 AND a.slot>?2",
                    sqlive::rusqlite::params![audience, after.to_be_bytes()], |row| {
                        let size = u64::try_from(row.get::<_, i64>(0)?).map_err(|_negative| DbError::DamagedDatabase)?;
                        bytes = coven_database_base::sqlite::add_total("snapshot slot bytes", bytes, size)?;
                        Ok::<_, DbError>(())
                    })?;
                if audience == coven_merge::Audience::Store {
                    let records: i64 = db.query_row("SELECT coalesce(sum(length(record)),0) FROM _coven_slot_records WHERE slot>?1",
                        sqlive::rusqlite::params![after.to_be_bytes()], |row| row.get(0))?;
                    let records = u64::try_from(records).map_err(|_negative| DbError::DamagedDatabase)?;
                    bytes = coven_database_base::sqlite::add_total("snapshot slot bytes", bytes, records)?;
                }
                Ok(bytes)
            })
        }).await
    }

    /// Whether an applied writes slot carries a part for `audience` that no
    /// ordinary snapshot of it covers yet (§16.2, §16.4).
    pub async fn audience_holds_parts(
        &self,
        audience: coven_merge::Audience,
    ) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                let held: i64 = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM _coven_write_slot_audiences WHERE audience=?1)",
                    sqlive::rusqlite::params![audience],
                    |row| row.get(0),
                )?;
                Ok(held != 0)
            })
        })
        .await
    }

    /// Headers of waiting plaintext writes, including fixed upload attempts.
    /// Snapshot growth counts these parts before their eventual publication.
    pub async fn waiting_snapshot_headers(
        &self,
    ) -> Result<Vec<coven_format::write_stream::WriteHeaderFrame>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                let mut headers = Vec::new();
                coven_database_domains::sending::upload::each_plaintext(db, |header, _| {
                    headers.push(header);
                    Ok(())
                })?;
                Ok(headers)
            })
        })
        .await
    }

    /// Stream an audience's plaintext snapshot frames from one committed reader
    /// transaction. `begin` receives metadata before any frame, so the consumer
    /// can write the sealed prefix and seal each subsequent frame as it arrives;
    /// commits on the writer connection continue throughout this call. With
    /// `earlier`, the audience's newest snapshot, the file may have the rows
    /// alone that changed since one of its slots (§16.2). While
    /// this device's raise of the audience waits, it refuses with
    /// [`DbError::RaiseWaiting`]: the snapshot would be written at a schema
    /// version the history doesn't hold yet (§16.2). Returns the snapshot's
    /// breaking version, for its announcement (§16.3).
    pub async fn write_snapshot<B, F, E>(
        &self,
        id: coven_format::admin::SnapshotFileId,
        earlier: Option<coven_format::next_file::EarlierSnapshot>,
        begin: B,
        emit: F,
    ) -> Result<u32, coven_database_transactions::SnapshotWriteError<E>>
    where
        B: FnOnce(&coven_format::snapshot::SnapshotHeader) -> Result<(), E> + Send + 'static,
        F: FnMut(Vec<u8>) -> Result<(), E> + Send + 'static,
        E: coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_committed(|reader, call| {
                // In the transaction that reads the schema version the
                // snapshot is written at.
                if coven_database_transactions::migrations::raise_capture::provisional(reader)?
                    .iter()
                    .any(|(audience, _, _)| *audience == id.audience)
                {
                    return Err(DbError::RaiseWaiting.into());
                }
                coven_database_transactions::snapshots::snapshot_write::write(
                    reader,
                    call,
                    &inner.access.write_schema,
                    id,
                    earlier.as_ref(),
                    None,
                    begin,
                    emit,
                )
                .map(|written| written.breaking_version)
            })
        })
        .await
    }

    /// Stream an audience's plaintext frames as [`Self::write_snapshot`] does,
    /// without refusing while a raise of the audience waits: a rebuild's store
    /// holds such raises and writes the circle's state it counted (§18.3). Its
    /// snapshot attests what the raise that follows will (D7.5), hashed by
    /// `hasher` of the audience key `key`, and returns what loading it checks
    /// that against.
    pub(crate) async fn write_counted_snapshot<B, F, E>(
        &self,
        id: coven_format::admin::SnapshotFileId,
        key: coven_foundation::id_source::KeyId,
        hasher: coven_crypto::AuthorshipHasher,
        begin: B,
        emit: F,
    ) -> Result<
        Option<coven_database_domains::AttestingRaise>,
        coven_database_transactions::SnapshotWriteError<E>,
    >
    where
        B: FnOnce(&coven_format::snapshot::SnapshotHeader) -> Result<(), E> + Send + 'static,
        F: FnMut(Vec<u8>) -> Result<(), E> + Send + 'static,
        E: coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_committed(|reader, call| {
                // The raise that follows the rebuild selects the version this
                // store is at, so the audience has not reached it yet.
                let after = coven_database_domains::store::store_state_tables::read(reader)?
                    .reached(&id.audience);
                let version =
                    coven_database_base::transaction_constants::schema_version(reader, call)?;
                let written = coven_database_transactions::snapshots::snapshot_write::write(
                    reader,
                    call,
                    &inner.access.write_schema,
                    id,
                    None,
                    Some(&Attester { after, key, hasher }),
                    begin,
                    emit,
                )?;
                Ok(written.attests.map(|root| coven_database_domains::AttestingRaise {
                    root,
                    version,
                    after,
                    applied: false,
                }))
            })
        })
        .await
    }

    /// The version of the newest breaking migration this installation ran,
    /// zero if none: its snapshots' breaking version (§16.3).
    pub async fn breaking_version(&self) -> Result<u32, DbError> {
        self.call(move |inner| {
            inner
                .access
                .with_reader(|db, _| coven_database_base::write_schema::breaking_version(db))
        })
        .await
    }

    /// The raise snapshots a breaking migration captured through its marker,
    /// one per audience this device read then (§18.3, §11.5).
    pub async fn raise_captures(
        &self,
    ) -> Result<Vec<coven_database_transactions::RaiseCapture>, DbError> {
        self.call(move |inner| {
            inner.access.with_reader(|reader, _| {
                coven_database_transactions::migrations::raise_capture::captures(
                    reader,
                    inner.access.device,
                )
            })
        })
        .await
    }

    /// Whether a raise of `audience` waits for the audience's rebuild or, for a
    /// circle, for the store's shared state (§18.3).
    pub async fn raise_waits(&self, audience: coven_merge::Audience) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_reader(|reader, _| {
                coven_database_transactions::migrations::raise_capture::waits(reader, &audience)
            })
        })
        .await
    }

    /// The capture to seal for an audience's raise, right after a completed
    /// catch-up: kept if that catch-up applied nothing past it, otherwise
    /// captured again from the current state through this device's newest
    /// write, which then joins the prefix to confirm (§16.3, §18.5). None when
    /// a later migration replaced the capture, and while the raise waits.
    pub async fn prepare_raise_capture(
        &self,
        audience: coven_merge::Audience,
        version: u32,
    ) -> Result<Option<coven_database_transactions::RaiseCapture>, DbError> {
        self.call(move |inner| {
            let device = inner.access.device;
            inner.access.with_writer(|writer, _| {
                writer.transaction(|writer| {
                    coven_database_transactions::migrations::raise_capture::prepare(
                        writer,
                        &inner.access.write_schema,
                        device,
                        &audience,
                        version,
                    )
                })
            })
        })
        .await
    }

    /// The first own write of a snapshot's captured prefix, through its
    /// own position, not yet confirmed stored. Any snapshot, ordinary, raise
    /// or reset, is sent only once this is `None` (§16.1); a raise starts
    /// only then (§18.5).
    pub async fn unconfirmed_own_prefix(
        &self,
        through: coven_merge::WriteId,
    ) -> Result<Option<coven_merge::WriteId>, DbError> {
        self.call(move |inner| {
            inner.access.with_reader(|reader, _| {
                coven_database_domains::sending::upload::unconfirmed(reader, through)
            })
        })
        .await
    }

    /// Stream an audience's captured raise snapshot under its published
    /// identity, like `write_snapshot` but from the migration's capture. The
    /// snapshot attests who made each creation and cell of the tables the
    /// raise gives owners, and what this device's migration writes did in
    /// tables that had owners, hashed by `hasher` of the audience key `key`
    /// (§9.6).
    pub async fn write_raise_snapshot<B, F, E>(
        &self,
        id: coven_format::admin::SnapshotFileId,
        version: u32,
        key: coven_foundation::id_source::KeyId,
        hasher: coven_crypto::AuthorshipHasher,
        begin: B,
        emit: F,
    ) -> Result<
        coven_database_transactions::Written,
        coven_database_transactions::SnapshotWriteError<E>,
    >
    where
        B: FnOnce(&coven_format::snapshot::SnapshotHeader) -> Result<(), E> + Send + 'static,
        F: FnMut(Vec<u8>) -> Result<(), E> + Send + 'static,
        E: coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_committed(|reader, call| {
                coven_database_transactions::migrations::raise_capture::check(
                    reader, &id, version,
                )?;
                let after = coven_database_domains::store::store_state_tables::read(reader)?
                    .reached(&id.audience);
                coven_database_transactions::snapshots::snapshot_write::write(
                    reader,
                    call,
                    &inner.access.write_schema,
                    id,
                    None,
                    Some(&Attester { after, key, hasher }),
                    begin,
                    emit,
                )
            })
        })
        .await
    }

    /// Forget a capture whose raise is published or superseded.
    pub async fn discard_raise_capture(
        &self,
        audience: coven_merge::Audience,
        version: u32,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|writer| {
                    coven_database_transactions::migrations::raise_capture::discard(
                        writer, &audience, version,
                    )
                })
            })
        })
        .await
    }

    /// Load authenticated snapshots and gap writes supplied by sync. Each stored
    /// snapshot supplies its identity and its staging, of a body whose stream
    /// checked out to its end, each of the same [`crate::LoadStagings`]; their
    /// write evidence is authenticated, and write parts are staged on the input
    /// connection, before taking the application writer. Inputs name a fixed
    /// target and consecutive retained slots.
    ///
    /// Replaces the selected audiences and replays uncovered parts and waiting
    /// uploads in one transaction. The load is each staging's last phase: it
    /// reads each staged snapshot once and removes its records, whether it
    /// commits or fails. Every audience finishes at the common target slot;
    /// missing history, read errors and failed checks roll the whole load back,
    /// a body's failure as `SnapshotError::Body` naming that snapshot. Returns
    /// the uploaded files each stored snapshot names.
    /// Supply each readable audience's parts, including those needed by waiting
    /// writes and the device's own earlier writes. Other audiences retain their
    /// merge history. Upload records, numbers and sealing key ids stay unchanged.
    /// `progress`, when given, hears the `Installing` and `InstallingSlots`
    /// steps as they run (§13.4).
    pub async fn load_snapshots<P: coven_database_base::PendingValue, W>(
        &self,
        reload: coven_database_transactions::SnapshotReload<
            crate::SnapshotStaging,
            coven_database_transactions::DownloadedWriteStream<W>,
        >,
        progress: Option<ProgressReport<coven_database_base::LoadStep>>,
    ) -> Result<(), DbError>
    where
        W: std::io::Read + Send + 'static,
    {
        self.load_through::<P, W>(reload, progress, None, None).await
    }

    /// Install `circle`, which this device rebuilt. `marker` is the marker of the
    /// rebuild's first step, where the circle's own state begins. The circle's start
    /// is the rebuilt snapshot, its raise is captured through the device's newest
    /// migration write, and its wait for the rebuild ends, all in the one
    /// commit that loads it (§18.3). `reload` is a [`Self::load_snapshots`]
    /// input whose `circle` start is the stored snapshot the rebuild exported.
    pub async fn install_rebuilt<P: coven_database_base::PendingValue, W>(
        &self,
        reload: coven_database_transactions::SnapshotReload<
            crate::SnapshotStaging,
            coven_database_transactions::DownloadedWriteStream<W>,
        >,
        circle: coven_merge::Audience,
        marker: coven_merge::WriteId,
    ) -> Result<(), DbError>
    where
        W: std::io::Read + Send + 'static,
    {
        self.load_through::<P, W>(reload, None, None, Some((circle, marker))).await
    }

    /// [`Self::load_snapshots`], for a rebuild's store when `rebuilding` is
    /// given: the store's parts in slots after `rebuilding.store_through`
    /// aren't read, and a write above this database's version is kept as a
    /// lost value, not waited for (§18.3).
    pub(crate) async fn load_through<P: coven_database_base::PendingValue, W>(
        &self,
        reload: coven_database_transactions::SnapshotReload<
            crate::SnapshotStaging,
            coven_database_transactions::DownloadedWriteStream<W>,
        >,
        progress: Option<ProgressReport<coven_database_base::LoadStep>>,
        rebuilding: Option<coven_database_base::snapshot_coverage::Rebuilding>,
        rebuilt: Option<(coven_merge::Audience, coven_merge::WriteId)>,
    ) -> Result<(), DbError>
    where
        W: std::io::Read + Send + 'static,
    {
        // Each file of a stored source names its staging by its place among them.
        let mut stagings = Vec::new();
        let snapshots: Vec<coven_database_transactions::SnapshotSource<usize>> = reload
            .snapshots
            .into_iter()
            .map(|source| match source {
                coven_database_transactions::SnapshotSource::Stored { audience, files } => {
                    let files = files
                        .into_iter()
                        .map(|file| {
                            stagings.push(file.input);
                            coven_database_transactions::SnapshotInput {
                                id: file.id,
                                input: stagings.len() - 1,
                            }
                        })
                        .collect();
                    coven_database_transactions::SnapshotSource::Stored { audience, files }
                }
                coven_database_transactions::SnapshotSource::Empty(audience, covers) => {
                    coven_database_transactions::SnapshotSource::Empty(audience, covers)
                }
                coven_database_transactions::SnapshotSource::Current(audience) => {
                    coven_database_transactions::SnapshotSource::Current(audience)
                }
                coven_database_transactions::SnapshotSource::Continued(audience) => {
                    coven_database_transactions::SnapshotSource::Continued(audience)
                }
            })
            .collect();
        if !stagings.iter().all(|staging| staging.staged_by(self)) {
            return Err(super::input_database::staging::refuse(stagings, STAGED_ELSEWHERE).await);
        }
        if !super::input_database::staging::of_one_load(&stagings) {
            return Err(super::input_database::staging::refuse(stagings, STAGED_APART).await);
        }
        let authorship = reload.authorship;
        self.call(move |inner| {
            let started = inner.clock.elapsed();
            let mut progress =
                progress.unwrap_or_else(|| ProgressReport::unwatched(inner.clock.clone()));
            let schema = &inner.access.write_schema;
            inner.inputs.read_staged(schema, &mut stagings, |records, file, inputs, stagings| {
                let reload = coven_database_transactions::SnapshotReload {
                    slots: reload
                        .slots
                        .into_iter()
                        .map(|slot| slot.prepare(inputs))
                        .collect::<Result<_, _>>()?,
                    snapshots,
                    target: reload.target,
                    state: reload.state,
                    reads: reload.reads,
                    not_left: reload.not_left,
                    provider_access: reload.provider_access,
                    roles: reload.roles,
                    cutoffs: reload.cutoffs,
                    boundaries: reload.boundaries,
                    operation: reload.operation,
                    rebuilds: reload.rebuilds,
                    member: reload.member,
                    authorship,
                };
                let mut prepare = || {
                    reload
                        .snapshots
                        .iter()
                        .filter_map(|source| match source {
                            coven_database_transactions::SnapshotSource::Stored {
                                files, ..
                            } => Some(files),
                            _ => None,
                        })
                        .flatten()
                        .map(|file| {
                            super::input_database::staging::prepare_staged(
                                &mut stagings[file.input],
                                records,
                                reload.authorship.as_ref(),
                            )
                            .map_err(|error| {
                                coven_database_base::SnapshotError::Body {
                                    snapshot: file.id.clone(),
                                    error: Box::new(error),
                                    staged: None,
                                }
                                .into()
                            })
                        })
                        .collect::<Result<Vec<_>, DbError>>()
                };
                let staged = prepare()?;
                let prepared = inner.clock.elapsed();
                // Reserve a reader before locking the writer: snapshot consumers
                // may be waiting for a commit before releasing their readers.
                let reader = inner.access.database.reader()?;
                let rebuilt = rebuilt.map(|(circle, marker)| {
                    coven_database_transactions::snapshots::snapshot_load::Rebuilt {
                        circle,
                        marker,
                        operation: inner.raise_operation.as_deref(),
                    }
                });
                let loaded = inner.with_files("load a snapshot", |writer, call, files| {
                    let load = |writer: &mut StoreSql, staged_in: StagedIn<'_>| {
                        inner.access.with_leased(&reader, |reader, reader_call| {
                            coven_database_base::transaction_constants::read_with_constants(
                                reader,
                                reader_call,
                                || {
                                    coven_database_transactions::snapshots::snapshot_load::load::<P>(
                                        writer,
                                        call,
                                        reader,
                                        reader_call,
                                        schema,
                                        &reload,
                                        staged,
                                        records,
                                        staged_in,
                                        prepare,
                                        files,
                                        &mut progress,
                                        rebuilding.as_ref(),
                                        inner.joining_write.as_deref(),
                                        inner.clock.now(),
                                        rebuilt.as_ref(),
                                    )
                                },
                            )
                        })
                    };
                    super::input_database::staging::reading_staged(file, writer, schema, load)
                });
                tracing::info!(
                    preparing = ?(prepared - started),
                    installing = ?(inner.clock.elapsed() - prepared),
                    "installed snapshots"
                );
                loaded
            })
        })
        .await
    }
}

/// A staging another store made: that store's connections have its records, not
/// this one's.
const STAGED_ELSEWHERE: DbError =
    DbError::Invariant { what: "a snapshot is loaded by the store that staged it" };

/// Stagings of more than one load: the writer attaches the file of one.
const STAGED_APART: DbError =
    DbError::Invariant { what: "a load reads the stagings that were begun for it" };

#[cfg(test)]
#[path = "database_snapshots_tests.rs"]
pub(crate) mod tests;
