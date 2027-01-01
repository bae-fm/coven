//! Database operations used by synchronization, on the retained connections.

use super::{Mode, StoreDatabase};
use coven_database_base::internal_schema::retry_effect::RetryState;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::counter;
use coven_database_base::DbError;
use coven_foundation::{id_source::DeviceId, task::CarriesBug};

/// [`StoreDatabase::sendable_through`], on the caller's committed read: it
/// reads the upload queue, the raise captures and the file uploads' holds.
fn sendable_through(db: &StoreSql, device: DeviceId) -> Result<Option<u64>, DbError> {
    let newest =
        db.query_row("SELECT max(number) FROM _coven_uploads WHERE device=?1", [device], |r| {
            r.get::<_, Option<Vec<u8>>>(0)
        })?;
    let Some(newest) = newest.map(counter).transpose()? else {
        return Ok(None);
    };
    let captured = coven_database_transactions::migrations::raise_capture::captured_through(db)?;
    let held = coven_database_domains::files::file_queue::first_held(db)?.map(|first| first - 1);
    Ok(Some([captured, held].into_iter().flatten().fold(newest, u64::min)))
}

impl StoreDatabase {
    /// Transfer metadata of the current durable claim attempt.
    pub async fn claim_upload(&self) -> Result<coven_database_domains::ClaimUpload, DbError> {
        self.call(|inner| {
            inner.access.with_committed(|db, _| coven_database_domains::sending::claim::upload(db))
        })
        .await
    }
    /// A bounded range of the current attempt, used by a recorded upload.
    pub async fn claim_range(&self, offset: u64, length: usize) -> Result<Vec<u8>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                coven_database_domains::sending::claim::range(db, offset, length)
            })
        })
        .await
    }
    /// Save provider-confirmed progress before the next part is sent.
    pub async fn save_claim_upload(&self, session: Vec<u8>) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.stream_transaction(|db| {
                    coven_database_domains::sending::claim::save_upload(db, session)
                })
            })
        })
        .await
    }
    /// Fix first-attempt keys for this captured queue prefix. Previously
    /// attempted originals retain their exact format and keys.
    pub async fn prepare_uploads<E, F>(
        &self,
        through: u64,
        select: F,
    ) -> Result<coven_database_domains::PreparedUploads, E>
    where
        E: From<DbError> + From<coven_format::Error> + CarriesBug + Send + 'static,
        F: FnMut(
                &coven_format::write_stream::WriteHeaderFrame,
            ) -> Result<coven_format::sealed_write::WriteObjectPrefix, E>
            + Send
            + 'static,
    {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_domains::sending::upload::prepare_batch(
                    writer,
                    inner.access.device,
                    through,
                    select,
                )
            })
        })
        .await
    }

    /// Stream the prepared originals through one committed reader. Concurrent
    /// app commits append after the prepared prefix and remain for the next pass.
    pub async fn read_uploads<E, F>(
        &self,
        prepared: coven_database_domains::PreparedUploads,
        consume: F,
    ) -> Result<(), E>
    where
        E: From<DbError> + CarriesBug + Send + 'static,
        F: FnMut(coven_database_domains::WaitingUpload<'_>) -> Result<(), E> + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_committed(|reader, _| {
                coven_database_domains::sending::upload::read_batch(reader, prepared, consume)
            })
        })
        .await
    }

    /// Commit one complete slot, its claim number and every readable effect,
    /// on an installation of `member`.
    /// Authentication failure rolls back the slot and leaves its predecessor
    /// applied. `writers` are the devices that can still write once the slot
    /// is applied, this one among them, which the entries of past changes wait for (§16.7).
    pub async fn apply_slot<P, R, F>(
        &self,
        incoming: coven_database_transactions::IncomingSlot<
            coven_database_transactions::DownloadedWriteStream<R>,
        >,
        member: coven_foundation::id_source::MemberId,
        writers: coven_database_domains::Writers,
        authenticate: F,
    ) -> Result<coven_database_base::ApplyOutcome, DbError>
    where
        P: coven_database_base::PendingValue,
        R: std::io::Read + Send + 'static,
        F: Fn() -> Result<(), DbError> + Send + 'static,
    {
        self.call(move |inner| {
            if let coven_database_transactions::SlotContent::Admin {
                effect: Some(effect), ..
            } = &incoming.content
            {
                if let Some(store) = &effect.state.store {
                    coven_database_base::store_state::check_creation(
                        store.id,
                        inner.access.directory.id(),
                    )?;
                }
            }
            inner.access.tests.timing_apply(|| {
                let started = inner.clock.elapsed();
                inner.inputs.prepare(|inputs| {
                    let slot = incoming.slot;
                    let incoming = incoming.prepare(inputs)?;
                    let prepared = inner.clock.elapsed();
                    let reader = inner.access.database.reader()?;
                    let applied = inner.with_files("apply a slot", |writer, call, files| {
                        inner.access.with_leased(&reader, |reader, reader_call| {
                            coven_database_base::transaction_constants::read_with_constants(
                                reader,
                                reader_call,
                                || {
                                    coven_database_base::transaction_constants::schema_version(
                                        reader,
                                        reader_call,
                                    )?;
                                    coven_database_transactions::slots::sequence_apply::apply::<P>(
                                        writer,
                                        call,
                                        reader,
                                        reader_call,
                                        &inner.access.write_schema,
                                        incoming,
                                        member,
                                        &writers,
                                        files,
                                        inner.raise_operation.as_deref(),
                                        inner.joining_write.as_deref(),
                                        inner.clock.now(),
                                        authenticate,
                                    )
                                },
                            )
                        })
                    });
                    tracing::debug!(
                        slot = slot.get(),
                        preparing = ?(prepared - started),
                        applying = ?(inner.clock.elapsed() - prepared),
                        "applied slot"
                    );
                    applied
                })
            })
        })
        .await
    }
    /// Fix the keys of the oldest original before constructing its batch.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn prepare_upload<F>(
        &self,
        select: F,
    ) -> Result<Option<coven_merge::WriteId>, DbError>
    where
        F: FnOnce(
                &coven_database_base::StoreState,
                u32,
                &coven_format::write_stream::WriteHeaderFrame,
            ) -> Result<coven_format::sealed_write::WriteObjectPrefix, DbError>
            + Send
            + 'static,
    {
        self.call(move |inner| {
            inner.access.with_writer(|db, call| {
                let state = coven_database_domains::store::store_state_tables::read(db)?;
                coven_database_domains::sending::upload::prepare(db, call, &state, select)
            })
        })
        .await
    }
    /// The newest of this device's waiting writes it may send now, read in
    /// one committed state with the queue (§6.3), so a write is never sent
    /// past a hold it was queued with: none past an unpublished breaking
    /// raise's captured prefix (§18.5), and none from the first write a bound
    /// upload holds on (§17.4). `None` with no write waiting.
    pub async fn sendable_through(&self) -> Result<Option<u64>, DbError> {
        self.call(|inner| {
            let device = inner.access.device;
            inner.access.with_committed(|db, _| sendable_through(db, device))
        })
        .await
    }

    /// Original plaintext of an authenticated received or confirmed published header.
    /// This establishes header facts, not the validity of a subsequently read body.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn checked_write_header(
        &self,
        id: coven_merge::WriteId,
    ) -> Result<Option<coven_format::write_stream::WriteHeaderFrame>, DbError> {
        self.call(move |inner| {
            inner.access.with_reader(|db, _| coven_database_base::write_headers::read(db, id))
        })
        .await
    }

    /// Audiences whose counted administrative effects require replacement data.
    /// Loading their replacement rows removes the requirement atomically.
    pub async fn reloading_audiences(
        &self,
    ) -> Result<std::collections::BTreeSet<coven_merge::Audience>, DbError> {
        self.call(move |inner| {
            inner
                .access
                .with_reader(|db, _| coven_database_base::reload_gate::reloading_audiences(db))
        })
        .await
    }

    /// Every audience waiting for its rebuild (§18.3).
    pub async fn rebuilds_waiting(
        &self,
    ) -> Result<
        std::collections::BTreeMap<
            coven_merge::Audience,
            coven_database_base::reload_gate::RebuildWait,
        >,
        DbError,
    > {
        self.call(move |inner| {
            inner.access.with_reader(|db, _| coven_database_base::reload_gate::rebuilding(db))
        })
        .await
    }

    /// Every audience waiting for its rebuild, with what is kept of a failed
    /// attempt (§18.3).
    pub async fn kept_audiences(
        &self,
    ) -> Result<
        std::collections::BTreeMap<
            coven_merge::Audience,
            coven_database_base::reload_gate::KeptAudience,
        >,
        DbError,
    > {
        self.call(move |inner| {
            inner.access.with_reader(|db, _| coven_database_base::reload_gate::kept_audiences(db))
        })
        .await
    }

    /// The load or rebuild of `audience` failed, having read `attempted`:
    /// keep `record` of it and the backoff `wait`, if it has one, in one
    /// transaction (§18.3).
    pub async fn keep_back<P: coven_database_base::PendingValue>(
        &self,
        audience: coven_merge::Audience,
        attempted: Vec<u8>,
        record: P,
        wait: Option<coven_database_base::retry::RetryWait>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_base::reload_gate::keep_back(
                        db,
                        call,
                        &audience,
                        &attempted,
                        &record,
                        wait.as_ref(),
                    )
                })
            })
        })
        .await
    }

    /// The rebuilds of waiting audiences that can run now (§18.3).
    pub async fn rebuild_plans(
        &self,
    ) -> Result<Vec<coven_database_transactions::RebuildPlan>, DbError> {
        self.call(|inner| {
            let device = inner.access.device;
            let breaking = inner.open_inputs.breaking();
            inner.access.with_reader(|db, _| {
                coven_database_transactions::migrations::rebuild_wait::plans(db, device, &breaking)
            })
        })
        .await
    }

    /// The rebuild whose last step ran under this device's write `last` can't
    /// run over the rows of `audience` that landed: keep `record` of it, and
    /// don't run it again (§18.3).
    pub async fn fail_rebuild<P: coven_database_base::PendingValue>(
        &self,
        audience: coven_merge::Audience,
        last: coven_merge::WriteId,
        record: P,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_base::reload_gate::fail_rebuild(
                        db, call, &audience, last, &record,
                    )
                })
            })
        })
        .await
    }

    /// Current pending records, decoded as the sync owner's typed values.
    pub async fn pending<P: coven_database_base::PendingValue>(&self) -> Result<Vec<P>, DbError> {
        self.read_committed(coven_database_base::pending::read).await
    }

    /// Writes and files this device committed and has not uploaded, from one
    /// committed state.
    pub async fn unsent(&self) -> Result<coven_database_domains::UnsentWork, DbError> {
        self.read_committed(coven_database_domains::files::file_queue::unsent).await
    }

    /// The same pre-built unsent-work query, observing committed changes.
    pub fn subscribe_unsent<E>(
        &self,
    ) -> coven_database_base::LiveQuery<coven_database_domains::UnsentWork, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_domains::files::file_queue::unsent_read())
    }

    /// The upload queue with what its uploads' phases are computed from
    /// (§17.9): the facts the sync state reads, what holds trailing uploads,
    /// every queued file with its recorded provider session, and what is
    /// recorded about each upload, in one committed snapshot, available while
    /// disconnected (E7).
    pub async fn upload_queue_facts<P, T, E>(
        &self,
        compute: impl FnOnce(coven_database_domains::QueueFacts<P>) -> Result<T, E> + Send + 'static,
    ) -> Result<T, E>
    where
        P: coven_database_base::PendingValue + Clone,
        T: Send + 'static,
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.read_committed(move |db| {
            compute(coven_database_domains::sql::sync_facts::read_queue(db)?)
        })
        .await
    }

    /// The upload queue, its pause setting and each file's recorded provider
    /// session in one committed snapshot, available while disconnected (E7).
    pub async fn upload_queue(&self) -> Result<coven_database_domains::UploadQueueState, DbError> {
        self.read_committed(coven_database_domains::files::file_queue::state).await
    }

    /// Record whether a storage location is recorded here and its
    /// credentials held, with the location and its labels, as opening,
    /// setup, a change of credentials, a connection's new label or releasing
    /// a connection finds it (api.md E5); `finished`, for setup and for a
    /// store joining or restoring read to its end, is when it read the store
    /// to its end, which becomes the last synced time unless that is later.
    /// The provider is as sync names it, and the location as its settings
    /// text. A failure fails this handle with its cause, as losing a pending
    /// record does.
    pub async fn record_location(
        &self,
        location: coven_database_base::RecordedLocation<coven_database_base::StoredLocation>,
        finished: Option<std::time::SystemTime>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                let Some(finished) = finished else {
                    inner.facts.change_sync_run(|run| run.record_location(location));
                    return Ok(());
                };
                coven_database_domains::sql::memory_facts::change_sync_run_with(
                    writer,
                    &inner.facts,
                    |db| {
                        coven_database_base::internal_schema::sync_status::save_finished(
                            db, finished,
                        )
                    },
                    |run| {
                        run.record_location(location);
                        Ok(())
                    },
                )
            })
        })
        .await
    }

    /// The address of the kind named `route` reaches the computer that keeps
    /// the store now: `coven_sync_status` shows it, and a live query that read
    /// it runs again (§4, §20.2).
    pub fn record_route(&self, route: &'static str) {
        self.facts.change_sync_run(|run| run.record_route(route));
    }

    /// The relay told this installation `relay` last: `coven_sync_status` shows
    /// it, as it does the route (§20.2).
    pub fn record_relay(&self, relay: coven_database_base::sync_run_facts::RelayFacts) {
        self.facts.change_sync_run(|run| run.record_relay(relay));
    }

    /// This device stands so as the one that vouches at the relay:
    /// `coven_sync_status` shows it, as it does the relay (§20.2).
    pub fn record_vouch(&self, vouch: coven_database_base::sync_run_facts::VouchFacts) {
        self.facts.change_sync_run(|run| run.record_vouch(vouch));
    }

    /// What this device keeps of its vouch at the relay (§20.2).
    pub async fn relay_vouch(
        &self,
    ) -> Result<coven_database_base::relay_vouch::StoredVouch, DbError> {
        self.call(|inner| {
            inner.access.with_writer(|db, _| coven_database_base::relay_vouch::read(db))
        })
        .await
    }

    /// Keep `vouch` in the place of what was there (§20.2).
    pub async fn save_relay_vouch(
        &self,
        vouch: coven_database_base::relay_vouch::StoredVouch,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, _| {
                db.transaction(|db| coven_database_base::relay_vouch::save(db, &vouch))
            })
        })
        .await
    }

    /// Record what the running pass moved last: a slot it read that it
    /// hadn't, or one it claimed, on the writer, as every status step is.
    /// Once a halt holds, it records nothing.
    pub async fn record_moved(&self, moved: coven_database_base::PassMove) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|_, _| {
                inner.facts.change_sync_run(|run| run.record_moved(moved));
                Ok(())
            })
        })
        .await
    }

    /// Record how the last pass ended, as sync encodes it, when sync failed
    /// outside a pass's end: starting, stopping, or a local failure or panic
    /// of the loop's, in a pass or outside one; and that nothing moves. A
    /// failure fails this handle, as `record_location`'s does.
    pub async fn record_last_pass(&self, last_pass: Vec<u8>) -> Result<(), DbError> {
        self.save_sync_status(
            move |db| {
                coven_database_base::internal_schema::sync_status::save_last_pass(db, &last_pass)
            },
            coven_database_base::sync_run_facts::SyncRun::pass_ended,
        )
        .await
    }

    /// Record that a store-wide worker's panic halted sync until the store
    /// reopens, with its failure, as sync encodes it, as how the last pass
    /// ended, and that nothing moves: from here no pass records how it
    /// ended. A failure fails this handle, as `record_location`'s does.
    pub async fn record_halt(&self, last_pass: Vec<u8>) -> Result<(), DbError> {
        self.save_sync_status(
            move |db| coven_database_base::internal_schema::sync_status::save_halt(db, &last_pass),
            coven_database_base::sync_run_facts::SyncRun::halt,
        )
        .await
    }

    /// Record how the running pass ended, as sync encodes it, and that it
    /// moves no more; `finished`, for a pass that reached the end of the
    /// sequence, is when, which becomes the last synced time unless that is
    /// later. A failure fails this handle, as `record_location`'s does.
    pub async fn record_pass_end(
        &self,
        last_pass: Vec<u8>,
        finished: Option<std::time::SystemTime>,
    ) -> Result<(), DbError> {
        self.save_sync_status(
            move |db| {
                coven_database_base::internal_schema::sync_status::save_pass_end(
                    db, &last_pass, finished,
                )
            },
            coven_database_base::sync_run_facts::SyncRun::pass_ended,
        )
        .await
    }

    /// Write the sync status's facts that outlast the process with `save`,
    /// and change those of the sync this process runs with `run`, in one
    /// commit: no read sees one without the other.
    async fn save_sync_status(
        &self,
        save: impl FnOnce(&StoreSql) -> Result<(), DbError> + Send + 'static,
        run: impl FnOnce(&mut coven_database_base::sync_run_facts::SyncRun) + Send + 'static,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_domains::sql::memory_facts::change_sync_run_with(
                    writer,
                    &inner.facts,
                    save,
                    |facts| {
                        run(facts);
                        Ok(())
                    },
                )
            })
        })
        .await
    }

    /// Change what decides the person's retry, the retry columns of
    /// `_coven_sync_run`'s row, then run `then` with the state as changed,
    /// in one step on the writer: no other change to the state, and no other
    /// `then`, comes between them, so a decision `then` makes from the state
    /// is the one `coven_retry_effect` shows. `change` gets the state as the
    /// row holds it.
    pub async fn change_retry_state<T: Send + 'static>(
        &self,
        change: impl FnOnce(RetryState) -> RetryState + Send + 'static,
        then: impl FnOnce(RetryState) -> T + Send + 'static,
    ) -> Result<T, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|_, _| {
                let state = inner.facts.change_sync_run(|run| run.change_retry(change))?;
                Ok(then(state))
            })
        })
        .await
    }

    /// Record the provider cooldown's wait and change the retry state as
    /// `change_retry_state` does, in one commit, so the effect never shows a
    /// cooldown that a failed write lost.
    pub async fn record_cooldown(
        &self,
        wait: coven_database_base::RetryWait,
        change: impl FnOnce(RetryState) -> RetryState + Send + 'static,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_domains::sql::memory_facts::change_sync_run_with(
                    writer,
                    &inner.facts,
                    |db| {
                        coven_database_base::retry::save(
                            db,
                            coven_database_base::RetrySubject::Provider,
                            &wait,
                        )
                    },
                    |run| run.change_retry(change).map(drop),
                )
            })
        })
        .await
    }

    /// Record one local first unmet condition, replacing its previous reason.
    pub async fn record_pending<P: coven_database_base::PendingValue>(
        &self,
        record: P,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                if let Some(id) = record.operation() {
                    if coven_database_domains::sending::operation::find(writer, id)?.is_none() {
                        return Err(DbError::OperationChanged(id));
                    }
                }
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_base::pending::save(db, call, &record)
                })
            })
        })
        .await
    }

    /// Clear this device's observation when its subject advances. The usual
    /// case, with nothing recorded, reads without taking the writer.
    pub async fn clear_pending<S: serde::Serialize + Send + 'static>(
        &self,
        subject: S,
    ) -> Result<(), DbError> {
        self.clear_pending_checked(
            subject,
            |db, _, a0| coven_database_base::pending::recorded(db, a0),
            |_, _| Ok(()),
        )
        .await
        .map(drop)
    }

    /// Settle only the condition the consumer actually checked, using the
    /// subject's indexed lookup and the same pending transaction as deletion.
    pub(crate) async fn clear_checked<P: coven_database_base::PendingValue>(
        &self,
        subject: P::Subject,
        checked: impl Fn(&P) -> bool + Send + 'static,
    ) -> Result<(), DbError>
    where
        P::Subject: Send + 'static,
    {
        self.clear_pending_checked(
            subject,
            move |db, _, subject| {
                Ok(coven_database_base::pending::find::<P>(db, subject)?
                    .is_some_and(|record| checked(&record)))
            },
            |_, _| Ok(()),
        )
        .await
        .map(drop)
    }

    /// Settle only the condition the consumer actually checked, as
    /// `clear_checked` does, ending the wait of `object`'s queued upload
    /// with it.
    pub(crate) async fn clear_pending_if<P: coven_database_base::PendingValue>(
        &self,
        object: (coven_foundation::id_source::DeviceId, coven_foundation::id_source::ObjectId),
        subject: P::Subject,
        checked: impl Fn(&P) -> bool + Send + 'static,
    ) -> Result<Option<coven_database_base::RetrySubject>, DbError>
    where
        P::Subject: Send + 'static,
    {
        self.clear_pending_checked(
            subject,
            move |db, _, subject| {
                Ok(coven_database_base::pending::find::<P>(db, subject)?
                    .is_some_and(|record| checked(&record)))
            },
            move |db, _| {
                let retry =
                    coven_database_domains::files::file_queue::upload_id(db, object.0, object.1)?
                        .map(coven_database_base::RetrySubject::Upload);
                if let Some(retry) = retry {
                    coven_database_base::retry::clear(db, retry)?;
                }
                Ok(retry)
            },
        )
        .await
        .map(Option::flatten)
    }

    async fn clear_pending_checked<S, F, T>(
        &self,
        subject: S,
        checked: F,
        settled: impl FnOnce(&StoreSql, &StoreCall<'_>) -> Result<T, DbError> + Send + 'static,
    ) -> Result<Option<T>, DbError>
    where
        S: serde::Serialize + Send + 'static,
        T: Send + 'static,
        F: Fn(&StoreSql, &StoreCall<'_>, &S) -> Result<bool, DbError> + Send + 'static,
    {
        self.call(move |inner| {
            let should_clear = inner.access.with_reader(|db, call| checked(db, call, &subject))?;
            if !should_clear {
                return Ok(None);
            }
            inner.access.with_writer(|writer, call| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    // Another writer may have replaced this condition since
                    // the committed read; deletion checks that current record.
                    if checked(db, call, &subject)? {
                        coven_database_base::pending::clear(db, &subject)?;
                        return settled(db, call).map(Some);
                    }
                    Ok(None)
                })
            })
        })
        .await
    }

    /// Replace this device's observations of one completed scan atomically:
    /// its records matching `scanned` become exactly `records`, so a subject
    /// that now checks, or is no longer listed, loses its record in the same
    /// transaction. An unchanged set writes nothing.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn replace_local_pending<P: coven_database_base::PendingValue>(
        &self,
        scanned: impl Fn(&P) -> bool + Send + 'static,
        records: Vec<P>,
    ) -> Result<(), DbError> {
        use std::collections::BTreeSet;
        self.call(move |inner| {
            let mut identities = BTreeSet::new();
            for record in &records {
                if record.operation().is_some()
                    || !scanned(record)
                    || !identities.insert(record.subject())
                {
                    return Err(DbError::Invariant {
                        what: "a scan replaces distinct records it covers",
                    });
                }
            }
            let encode = |r: &P| serde_json::to_vec(r).map_err(DbError::StateEncoding);
            let next = records.iter().map(encode).collect::<Result<BTreeSet<_>, _>>()?;
            // The usual unchanged scan reads its class without taking the writer.
            let unchanged = inner.access.with_reader(|reader, _| {
                let current = coven_database_base::pending::read::<P>(reader)?
                    .into_iter()
                    .filter(|r| scanned(r))
                    .map(|r| encode(&r))
                    .collect::<Result<BTreeSet<_>, _>>()?;
                Ok::<_, DbError>(current == next)
            })?;
            if unchanged {
                return Ok(());
            }
            inner.access.with_writer(|writer, call| {
                let previous: Vec<_> = coven_database_base::pending::read::<P>(writer)?
                    .into_iter()
                    .filter(|r| scanned(r))
                    .collect();
                if previous.iter().map(encode).collect::<Result<BTreeSet<_>, _>>()? == next {
                    return Ok(());
                }
                coven_database_base::pending::state_transaction(writer, |db| {
                    for record in &previous {
                        if !identities.contains(record.subject()) {
                            coven_database_base::pending::clear(db, record.subject())?;
                        }
                    }
                    for record in &records {
                        coven_database_base::pending::save(db, call, record)?;
                    }
                    Ok(())
                })
            })
        })
        .await
    }

    /// Apply the persisted condition's retry policy to this installed version.
    pub async fn pending_can_retry<P: coven_database_base::PendingValue>(
        &self,
        subject: P::Subject,
    ) -> Result<bool, DbError>
    where
        P::Subject: Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                coven_database_base::pending::retry::<P>(writer, call, &subject)
            })
        })
        .await
    }

    /// Make every pending record one `build` recorded, as a store opened by
    /// another build of coven finds the records an earlier one wrote (§19.1).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn set_pending_build(
        &self,
        build: coven_database_base::BuildId,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_base::pending::set_build(db, build)
                })
            })
        })
        .await
    }

    /// Read the oldest waiting plaintext.
    /// The callback runs in a committed reader transaction; its result is `None`
    /// when the queue is empty.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn read_oldest_upload<F, R, E>(
        &self,
        consume: F,
    ) -> Result<Option<R>, coven_database_domains::UploadReadError<E>>
    where
        F: FnOnce(coven_database_domains::UploadPlaintext<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: CarriesBug + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_reader(|reader, call| {
                coven_database_base::transaction_constants::read_with_constants(
                    reader,
                    call,
                    || coven_database_domains::sending::upload::read(reader, consume),
                )
            })
        })
        .await
    }

    /// The oldest waiting write and the keys its first attempt fixed, if
    /// any; `None` when the queue is empty.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn oldest_upload_keys(
        &self,
    ) -> Result<
        Option<(coven_merge::WriteId, Option<coven_format::sealed_write::WriteObjectPrefix>)>,
        DbError,
    > {
        self.call(move |inner| {
            inner.access.with_reader(|reader, call| {
                coven_database_base::transaction_constants::read_with_constants(
                    reader,
                    call,
                    || coven_database_domains::sending::upload::oldest_keys(reader),
                )
            })
        })
        .await
    }

    /// The same state, live (E4), for a test waiting for passes to change
    /// it, such as to apply a raise.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn subscribe_store_state(
        &self,
    ) -> coven_database_base::LiveQuery<coven_database_base::StoreState, DbError> {
        self.subscribe(coven_database_domains::store::store_state_tables::state_read())
    }

    /// The store prefix whose complete effects have committed.
    pub async fn applied_slot(&self) -> Result<u64, DbError> {
        self.call(|inner| {
            #[cfg(any(test, feature = "test-utils"))]
            if inner
                .applied_slot_failures
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |left| left.checked_sub(1),
                )
                .is_ok()
            {
                return Err(DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(
                    sqlive::rusqlite::ffi::Error::new(sqlive::rusqlite::ffi::SQLITE_IOERR),
                    Some("injected applied slot read failure".into()),
                )));
            }
            inner.access.with_committed(|db, _| coven_database_base::sequence::applied(db))
        })
        .await
    }

    /// Take every change that took a record off this device's bytes as
    /// past every reset that could undo it (§17.11), then run an empty
    /// write, after which the bytes no record needs go.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn test_past_every_reset(&self) {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(coven_database_domains::merge::reset_bytes::past_every_reset)
            })
        })
        .await
        .expect("an open store settles its kept bytes");
        self.write(|_| Ok::<_, DbError>(())).await.expect("an empty write commits");
    }

    /// Fail the next `count` `applied_slot` reads with a disk error.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn fail_applied_slots(&self, count: usize) {
        self.call(move |inner| {
            inner.applied_slot_failures.store(count, std::sync::atomic::Ordering::SeqCst);
            Ok::<_, DbError>(())
        })
        .await
        .expect("an open store arms its applied slot failures");
    }
}

#[path = "database_device.rs"]
pub(super) mod device;

impl<M: Mode> StoreDatabase<M> {
    /// Membership and audience state of the committed sequence prefix.
    pub async fn store_state(&self) -> Result<coven_database_base::StoreState, DbError> {
        self.call(|open| {
            M::access(open)
                .with_committed(|db, _| coven_database_domains::store::store_state_tables::read(db))
        })
        .await
    }
}

#[cfg(test)]
#[path = "database_sync_tests.rs"]
pub(crate) mod tests;
