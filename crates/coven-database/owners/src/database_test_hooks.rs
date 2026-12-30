//! What a test reaches into the database through: hooks that stall or
//! observe its work, and the connections it holds.
#![cfg(any(test, feature = "test-utils"))]

use super::*;
use crate::test_utils::StatementLog;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;

/// The removal of a snapshot staging its caller abandoned.
pub(crate) type StagingRemoval = coven_foundation::task::CompletingTask<Result<(), DbError>>;

#[doc(hidden)]
impl StoreDatabase {
    /// Keep each notice the store sends from now on for a test to inspect.
    pub fn collect_commit_notices(&self) -> sqlive::CommitSubscription {
        let notices = self.observer.subscribe();
        notices.begin();
        notices
    }

    /// Run `read`, coven's own SQL on its tables, in one committed state on
    /// an idle reader.
    pub async fn test_read_committed<R, E>(
        &self,
        read: impl FnOnce(&StoreSql) -> Result<R, E> + Send + 'static,
    ) -> Result<R, E>
    where
        R: Send + 'static,
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.read_committed(read).await
    }

    /// Run `gate` where released files' bytes are about to go, after the
    /// writer is free, so a test can stall that disk work.
    pub async fn test_gate_file_removal(&self, gate: impl Fn() + Send + Sync + 'static) {
        let gate: Arc<dyn Fn() + Send + Sync> = Arc::new(gate);
        self.call(move |inner| {
            *lock_unpoisoned(&inner.removal_gate) = Some(gate);
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    }

    /// Run `gate` once, where the next read of a file on this device only
    /// has found where its bytes are and is about to open them.
    pub async fn test_gate_local_open(&self, gate: impl FnOnce() + Send + 'static) {
        self.call(move |inner| {
            *lock_unpoisoned(&inner.access.local_open_gate) = Some(Box::new(gate));
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    }

    /// Run `hook` where each write's staged files have been flushed, before
    /// its commit; an error from it fails the flush.
    pub async fn test_on_file_flush(&self, hook: coven_foundation::files::FlushHook) {
        self.call(move |inner| {
            *lock_unpoisoned(&inner.flush_hook) = Some(hook);
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    }
}

#[doc(hidden)]
impl StoreDatabase {
    /// Tell a test waiting for it that this close finds a call holding the
    /// open store, and waits for it to end.
    pub(crate) fn tell_close_wait(&self) {
        if matches!(self.inner.try_write(), Err(std::sync::TryLockError::WouldBlock)) {
            if let Some(waits) = lock_unpoisoned(&self.writer.close_waits).take() {
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "a test that stopped listening has no use for it"
                )]
                let _ = waits.send(());
            }
        }
    }
}

#[doc(hidden)]
impl StoreDatabase {
    /// Wait until the removals of every snapshot staging abandoned so far
    /// have ended.
    pub async fn abandoned_stagings_removed(&self) {
        let removing = std::mem::take(&mut *self.writer.abandoned_stagings.lock().unwrap());
        for removal in removing {
            removal.await.unwrap().unwrap();
        }
    }

    /// Told when a close finds a call holding the open store and waits for
    /// it to end.
    pub fn observe_close_wait(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        assert!(self.writer.close_waits.lock().unwrap().replace(sender).is_none());
        receiver
    }

    /// Told when the next read waits for a free reader.
    pub fn observe_next_reader_wait(&self) -> tokio::sync::oneshot::Receiver<()> {
        let inner = self.inner.read().unwrap();
        inner.as_ref().unwrap().access.database.observe_next_reader_wait()
    }

    /// Run `run` on the writer in one transaction.
    pub fn commit_writer<T>(&self, run: impl FnOnce(&StoreSql, &StoreCall<'_>) -> T) -> T {
        self.inspect_writer(|writer, call| {
            writer.transaction(|writer| Ok::<_, DbError>(run(writer, call))).unwrap()
        })
    }

    /// Run `inspect` on the writer with the store's write schema.
    pub fn inspect_writer_schema<T>(
        &self,
        inspect: impl FnOnce(
            &mut StoreSql,
            &StoreCall<'_>,
            &coven_database_base::write_schema::WriteSchema,
        ) -> T,
    ) -> T {
        let slot = self.inner.read().unwrap();
        let access = &slot.as_ref().unwrap().access;
        access.inspect_writer(|writer, call| inspect(writer, call, &access.write_schema))
    }

    /// Run `inspect` on the writer.
    pub fn inspect_writer<T>(&self, inspect: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> T) -> T {
        let inner = self.inner.read().unwrap();
        inner.as_ref().unwrap().access.inspect_writer(inspect)
    }

    /// Run `inspect` on each reader in turn.
    pub fn inspect_readers(&self, inspect: impl Fn(&mut StoreSql, &StoreCall<'_>)) {
        let inner = self.inner.read().unwrap();
        inner.as_ref().unwrap().access.inspect_readers(inspect);
    }

    /// Every connection the store holds open, one at a time, each under its
    /// own lock: the input database's, then the store database's readers,
    /// checkpointer, planner statistics' and writer.
    pub fn inspect_connections(&self, mut inspect: impl FnMut(&StoreSql)) {
        let slot = self.inner.read().unwrap();
        let inner = slot.as_ref().unwrap();
        inner.inputs.each_connection(&mut inspect);
        inner.access.database.each_connection(&mut inspect);
    }

    /// The store's database, under the open store's lock.
    fn with_store_database<T>(&self, run: impl FnOnce(&sqlive::Database<CovenPolicy>) -> T) -> T {
        let slot = self.inner.read().unwrap();
        run(&slot.as_ref().unwrap().access.database)
    }

    /// What each checkpoint of the store's database does at its last step
    /// from now on, told while the checkpoint still holds the writer (§4).
    pub fn report_checkpoints(
        &self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<coven_database_base::WalCheckpoint> {
        self.with_store_database(|database| database.report_checkpoints())
    }

    /// Each run of the planner's statistics from now on, told once it
    /// committed (§4).
    pub fn report_statistics_runs(&self) -> tokio::sync::mpsc::UnboundedReceiver<()> {
        self.with_store_database(|database| database.report_statistics_runs())
    }
}

#[doc(hidden)]
impl StoreDatabase<ReadOnly> {
    /// Run `inspect` on each reader in turn.
    pub fn inspect_readers(&self, inspect: impl Fn(&mut StoreSql, &StoreCall<'_>)) {
        let inner = self.inner.read().unwrap();
        inner.as_ref().unwrap().inspect_readers(inspect);
    }

    pub fn inspect_writer<T>(&self, inspect: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> T) -> T {
        let inner = self.inner.read().unwrap();
        inner.as_ref().unwrap().inspect_writer(inspect)
    }
}

impl<L> DatabaseAccess<L> {
    /// Run `inspect` on the writer, as a call on it would see it.
    fn inspect_writer<T>(&self, inspect: impl FnOnce(&mut StoreSql, &StoreCall<'_>) -> T) -> T {
        self.database.host(|writer| {
            let device = writer.observes_commits().then_some(self.device);
            inspect(
                writer,
                &coven_database_base::store_call::StoreCall::new(
                    device,
                    Some(self.build),
                    &self.tests,
                ),
            )
        })
    }

    /// Run `inspect` on each reader in turn, as a call on it would see it.
    fn inspect_readers(&self, inspect: impl Fn(&mut StoreSql, &StoreCall<'_>)) {
        self.database.each_reader(|reader| {
            inspect(
                reader,
                &coven_database_base::store_call::StoreCall::new(None, None, &self.tests),
            );
        });
    }
}

#[doc(hidden)]
impl StoreDatabase {
    /// Record the statements every read context of this database runs into
    /// `log` (`query` and `query_row`, in reads and live queries' runs), as
    /// SQLite reads them with their bound values written in. Writes and
    /// migrations are not recorded. Install while the database is quiescent.
    pub async fn record_statements(&self, log: StatementLog) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.test_record_statements(log.clone());
                Ok::<_, DbError>(())
            })?;
            inner.access.database.each_reader(|reader| reader.test_record_statements(log.clone()));
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Set the most parameters one statement can bind on the writer and every
    /// reader of this database. Install while the database is quiescent: a
    /// statement the connections prepared before keeps working.
    pub async fn test_limit_bound_parameters(&self, parameters: i32) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.set_bound_parameter_limit(parameters);
                Ok::<_, DbError>(())
            })?;
            inner.access.database.each_reader(|reader| {
                reader.set_bound_parameter_limit(parameters);
            });
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Stop each app read on a reader of this database that runs past `most`
    /// steps, or with none, stop none. Install while the database is quiescent.
    pub async fn test_limit_read_steps(&self, most: Option<usize>) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.database.each_reader(|reader| reader.test_limit_read_steps(most));
            Ok::<_, DbError>(())
        })
        .await
    }

    /// Replace the planner's statistics of the store database with those of
    /// its rows now, for every connection.
    pub async fn test_replace_statistics(&self) -> Result<(), DbError> {
        self.call(|inner| inner.access.database.replace_statistics().map_err(DbError::from)).await
    }

    /// Count executed work on every connection without including counter reads.
    /// Install while the database is quiescent, before starting the measured pass.
    pub async fn test_track_work(
        &self,
        counter: crate::test_utils::WorkCounter,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                counter.track(writer);
                Ok::<_, DbError>(())
            })?;
            inner.access.database.each_reader(|reader| counter.track(reader));
            inner.access.tests.track_work(counter.clone());
            inner.inputs.test_track_work(&counter);
            Ok(())
        })
        .await
    }

    /// The plaintext bytes each section of a snapshot `id` would hold now:
    /// what the sealed object's size can't tell apart.
    pub async fn test_snapshot_section_bytes(
        &self,
        id: coven_format::admin::SnapshotFileId,
    ) -> Result<
        [u64; coven_format::snapshot::SECTIONS],
        coven_database_transactions::SnapshotWriteError<std::convert::Infallible>,
    > {
        let sections =
            std::sync::Arc::new(std::sync::Mutex::new([0; coven_format::snapshot::SECTIONS]));
        let counted = sections.clone();
        self.write_snapshot(
            id,
            None,
            |_| Ok(()),
            move |frame| {
                if let Some(section) = coven_format::snapshot::frame_section(&frame) {
                    counted.lock().expect("no test panics counting")[section] += frame.len() as u64;
                }
                Ok(())
            },
        )
        .await?;
        let bytes = *sections.lock().expect("no test panics counting");
        Ok(bytes)
    }

    /// Observe transaction completion and file cleanup on the writer thread.
    /// Install after setup; the callback may terminate a subprocess to simulate
    /// a crash without Rust destructors or SQLite connection shutdown.
    pub async fn test_on_write_checkpoint(
        &self,
        callback: impl Fn(coven_database_base::store_call::WriteCheckpoint) + Send + 'static,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                call.on_write_checkpoint(writer, callback);
                Ok(())
            })
        })
        .await
    }

    /// Panic in the next write the writer judges, before it commits, as a
    /// bug in it would: the write rolls back, and its call fails with
    /// `DbError::Bug` carrying `message` (E15).
    pub async fn test_panic_in_next_write(&self, message: &'static str) -> Result<(), DbError> {
        let armed = std::sync::atomic::AtomicBool::new(true);
        self.test_on_write_checkpoint(move |point| {
            if point == coven_database_base::store_call::WriteCheckpoint::Judged
                && armed.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                panic!("{message}");
            }
        })
        .await
    }

    /// Make every later write of how the passes end fail, as a full disk
    /// would: how the last pass ended and the last synced time. Starting
    /// writes neither, so the loop starts and its first pass fails.
    pub async fn test_fail_sync_status(&self) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                Ok(writer.batch(
                    "CREATE TEMP TRIGGER fail_sync_status
                     BEFORE UPDATE OF last_pass,last_synced ON main._coven_sync_record
                     BEGIN SELECT RAISE(ABORT,'injected sync status failure'); END;",
                )?)
            })
        })
        .await
    }

    /// Make every later write of the reset notice fail, as a full disk would.
    pub async fn test_fail_device_reset(&self) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                Ok(writer.batch(
                    "CREATE TEMP TRIGGER fail_device_reset BEFORE INSERT ON _coven_device_reset
                     BEGIN SELECT RAISE(ABORT,'injected reset notice failure'); END;",
                )?)
            })
        })
        .await
    }

    /// Make every write of the device-id-in-use record fail, as a full disk
    /// would, or let them succeed again.
    pub async fn test_fail_device_id_in_use(&self, fail: bool) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                Ok(writer.batch(if fail {
                    "CREATE TEMP TRIGGER fail_device_id_in_use BEFORE INSERT ON _coven_device_id_in_use
                     BEGIN SELECT RAISE(ABORT,'injected device id record failure'); END;"
                } else {
                    "DROP TRIGGER IF EXISTS fail_device_id_in_use;"
                })?)
            })
        })
        .await
    }

    /// Test transport: read actual queued records without reauthoring their writes.
    pub async fn test_queued_writes(
        &self,
    ) -> Result<Vec<coven_format::write::WriteRecord>, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer
                    .query("SELECT record FROM _coven_uploads ORDER BY device,number", [], |r| {
                        r.get::<_, Vec<u8>>(0)
                    })?
                    .iter()
                    .map(|bytes| {
                        coven_format::write_stream::decode_plaintext(bytes).map_err(Into::into)
                    })
                    .collect()
            })
        })
        .await
    }
}
