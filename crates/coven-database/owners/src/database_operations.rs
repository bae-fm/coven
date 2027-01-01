//! Operation transactions, borrowing the database owner's connections.

use super::StoreDatabase;
use coven_database_base::write_failure::{hosted, Hosted};
use coven_database_base::{DbError, OperationId};
use coven_database_domains::{NewOperation, OperationRecord, OperationUpdate};
use coven_foundation::id_source::DeviceId;
use std::collections::BTreeSet;

impl StoreDatabase {
    /// Read every unfinished operation, including permanently failed ones.
    pub async fn operations(&self) -> Result<Vec<OperationRecord>, DbError> {
        self.call(move |inner| {
            inner
                .access
                .with_committed(|db, _| coven_database_domains::sending::operation::read(db))
        })
        .await
    }

    /// Read one committed journal row without loading unrelated operation data.
    /// Absence means the operation has finished or never existed.
    pub async fn operation(&self, id: OperationId) -> Result<Option<OperationRecord>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|writer, _| {
                coven_database_domains::sending::operation::find(writer, id)
            })
        })
        .await
    }

    /// The journal's rows of `kind`, oldest first, in one committed state.
    pub async fn operations_of_kind(&self, kind: &str) -> Result<Vec<OperationRecord>, DbError> {
        let kind = kind.to_owned();
        self.read_committed(move |db| {
            coven_database_domains::sending::operation::of_kind(db, &kind)
        })
        .await
    }

    /// The same rows, live: a status that follows one operation reads them
    /// (E4).
    pub fn subscribe_operations_of_kind<E>(
        &self,
        kind: &str,
    ) -> coven_database_base::LiveQuery<Vec<OperationRecord>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_domains::sending::operation::of_kind_read(kind.to_owned()))
    }

    /// Read the earliest unfinished row of a sync-owned kind, including failures.
    pub async fn first_operation(&self, kind: &str) -> Result<Option<OperationRecord>, DbError> {
        let kind = kind.to_owned();
        self.call(move |inner| {
            inner.access.with_committed(|writer, _| {
                coven_database_domains::sending::operation::first(writer, &kind)
            })
        })
        .await
    }

    /// Commit the operation before its first step.
    pub async fn start_operation(&self, operation: NewOperation) -> Result<OperationId, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::insert(db, &operation)
                })
            })
        })
        .await
    }

    /// Commit an operation a call of the app's starts, before its first
    /// step, listed in `coven_operations` as `kind` names it from this
    /// commit until a write acknowledges its outcome (§11.4, §11.6).
    pub async fn start_listed_operation(
        &self,
        operation: NewOperation,
        kind: String,
    ) -> Result<OperationId, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::insert_for_app(
                        db, &operation, &kind,
                    )
                })
            })
        })
        .await
    }

    /// Commit a new operation and a step of another that names it, in one
    /// transaction: `update` builds the step from the new operation's id. A
    /// parent that journals a child this way never loses track of it, nor
    /// starts a second one, whenever it stops.
    pub async fn start_operation_advancing<
        E: coven_database_base::WriteFailure + Send + 'static,
    >(
        &self,
        operation: NewOperation,
        update: impl FnOnce(OperationId) -> Result<OperationUpdate, E> + Send + 'static,
    ) -> Result<OperationId, E> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer
                    .transaction(|db| {
                        hosted(|| {
                            let id =
                                coven_database_domains::sending::operation::insert(db, &operation)?;
                            coven_database_domains::sending::operation::advance(db, &update(id)?)?;
                            Ok(id)
                        })
                    })
                    .map_err(Hosted::into_inner)
            })
        })
        .await
    }

    /// Reserve the path number of a snapshot attempt or a floor body about to
    /// be prepared: the next of this device's sequence, never reused, which
    /// §19.3 compares with its stored snapshots.
    pub async fn reserve_snapshot_number(&self) -> Result<std::num::NonZeroU64, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(coven_database_domains::sending::operation::reserve_snapshot)
            })
        })
        .await
    }

    /// Commit a local step's state after an idempotent storage effect.
    pub async fn advance_operation(&self, update: OperationUpdate) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)
                })
            })
        })
        .await
    }

    /// Commit the step that journals a captured body, the file `name` of
    /// `size` bytes, and count the file among the store's own files, in one
    /// transaction (§17.8): the count starts as the journal takes the file.
    pub async fn advance_operation_counting_capture(
        &self,
        update: OperationUpdate,
        name: String,
        size: u64,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    crate::database::library_bytes::count_capture(db, &name, size)
                })
            })
        })
        .await
    }

    /// Read the journal's rows of `kind` and commit the transitions `step`
    /// makes from them, in one transaction on the writer: no other write
    /// comes between the read and the transitions. `step` also returns what
    /// it concluded from the rows. A failure fails this handle with its
    /// cause, as losing a pending record does: the rows would go on showing
    /// the app a state their owner has left.
    pub async fn advance_operations<T: Send + 'static>(
        &self,
        kind: &str,
        step: impl FnOnce(&[OperationRecord]) -> Result<(Vec<OperationUpdate>, T), DbError>
            + Send
            + 'static,
    ) -> Result<T, DbError> {
        let kind = kind.to_owned();
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    let (updates, concluded) =
                        step(&coven_database_domains::sending::operation::of_kind(db, &kind)?)?;
                    for update in &updates {
                        coven_database_domains::sending::operation::advance(db, update)?;
                    }
                    Ok(concluded)
                })
            })
        })
        .await
    }

    /// Read the journal's rows of `kind`, then commit the transitions and
    /// endings `step` makes from them, in one transaction on the writer, as
    /// `advance_operations` does. An ending removes the row with its pending
    /// record and retry wait.
    pub async fn settle_operations<T: Send + 'static>(
        &self,
        kind: &str,
        step: impl FnOnce(
                &[OperationRecord],
            ) -> Result<(Vec<OperationUpdate>, Vec<OperationId>, T), DbError>
            + Send
            + 'static,
    ) -> Result<T, DbError> {
        let kind = kind.to_owned();
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    let (updates, finished, concluded) =
                        step(&coven_database_domains::sending::operation::of_kind(db, &kind)?)?;
                    for update in &updates {
                        coven_database_domains::sending::operation::advance(db, update)?;
                    }
                    for id in finished {
                        if coven_database_domains::sending::operation::finish(db, id)? != 1 {
                            return Err(DbError::OperationChanged(id));
                        }
                    }
                    Ok(concluded)
                })
            })
        })
        .await
    }

    /// Advance an operation one step and record the deletion it leaves owed,
    /// in one transaction: an ended pairing's marker, which goes once a
    /// request can no longer reach its path (§13.2).
    pub async fn advance_operation_with_removal(
        &self,
        update: OperationUpdate,
        removal: coven_database_base::ObjectRemoval,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    coven_database_base::object_removals::record(db, &removal)
                })
            })
        })
        .await
    }

    /// Record member pairs this installation holds, or is about to keep in
    /// custody, before custody keeps them: applying a binding of its member
    /// to a pair not recorded stops it for good (§12.3).
    pub async fn hold_member_keys(
        &self,
        keys: Vec<coven_crypto::MemberPublicKeys>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::hold_keys(db, &keys)
                })
            })
        })
        .await
    }

    /// Read the pending condition associated with a journal row.
    pub async fn operation_pending<P: coven_database_base::PendingValue>(
        &self,
        id: OperationId,
    ) -> Result<Option<P>, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|db, _| coven_database_base::pending::operation(db, id))
        })
        .await
    }

    /// Clear a condition for an explicit retry; completed steps stay recorded.
    #[cfg(test)]
    pub async fn retry_operation(&self, id: OperationId) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| coven_database_base::pending::clear_operation(db, id))
            })
        })
        .await
    }

    /// Commit completed work and its first remaining condition in one transaction.
    #[cfg(test)]
    pub async fn advance_operation_pending<P: coven_database_base::PendingValue>(
        &self,
        update: OperationUpdate,
        pending: P,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                if pending.operation() != Some(update.id) {
                    return Err(DbError::Invariant {
                        what: "an operation's condition names its journal row",
                    });
                }
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &update)?;
                    coven_database_base::pending::save(db, call, &pending)
                })
            })
        })
        .await
    }

    /// Retire a finished operation with its outcome, in the outcome type of
    /// its kind, which `coven_operations` lists for an operation the app's
    /// write journaled, in the same transaction: an outcome nobody awaits is
    /// never lost (§11.4). `None` for a kind `coven_operations` never lists.
    /// An operation that has ended already fails with `OperationChanged`.
    pub async fn finish_operation_with_outcome(
        &self,
        id: OperationId,
        outcome: Option<coven_database_base::ListedOutcome>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::finish_with_outcome(
                        db,
                        id,
                        outcome.as_ref(),
                    )
                })
            })
        })
        .await
    }

    /// Retire an ended invite in one commit with the operations it started
    /// that are still journaled, its `children`, and with the deletion it
    /// leaves owed: its marker's, once that has passed (§13.2). An `outcome`
    /// the invite ends with, with its `kind` as `coven_operations` lists it,
    /// is listed there until the app acknowledges it. An invite, or a child,
    /// that has ended already fails with `OperationChanged`.
    pub async fn finish_operation_with_removal(
        &self,
        id: OperationId,
        children: Vec<OperationId>,
        removal: coven_database_base::ObjectRemoval,
        outcome: Option<(String, coven_database_base::InviteOutcome)>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    // The invite's outcome is listed in `coven_operations`
                    // until the app acknowledges it, the journal row's end
                    // requiring it written first.
                    if let Some((kind, outcome)) = &outcome {
                        coven_database_domains::sending::operation::list_outcome(
                            db, id, kind, outcome,
                        )?;
                    }
                    for id in children.iter().copied().chain([id]) {
                        if coven_database_domains::sending::operation::finish(db, id)? != 1 {
                            return Err(DbError::OperationChanged(id));
                        }
                    }
                    coven_database_base::object_removals::record(db, &removal)
                })
            })
        })
        .await
    }

    /// End an operation another started in the transaction that advances
    /// its parent past it: the parent's step and the child's end commit
    /// together, so no restart finds one without the other. The child's
    /// `outcome`, for one `coven_operations` lists, is written as
    /// `finish_operation_with_outcome` writes it. A parent that has moved on
    /// since, or a child already ended, fails with `OperationChanged`.
    pub async fn finish_operation_advancing(
        &self,
        child: OperationId,
        outcome: Option<coven_database_base::ListedOutcome>,
        parent: OperationUpdate,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::advance(db, &parent)?;
                    coven_database_domains::sending::operation::finish_with_outcome(
                        db,
                        child,
                        outcome.as_ref(),
                    )
                })
            })
        })
        .await
    }

    /// End every operation the app's writes journaled that still runs, and
    /// every invite this device made, as the transaction applying a stop for
    /// good does, for a stop no slot applies: history shows another copy of
    /// this installation using its device id (§19.3). A failure fails this
    /// handle with its cause: they would otherwise run, listed, forever.
    pub async fn end_for_good(&self, stop: coven_database_base::DeviceStop) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_domains::sending::operation::end_for_good(db, stop)
                })
            })
        })
        .await
    }

    /// `end_for_good` for history showing another copy of this installation
    /// using its device id at `slot`, which also records the stop in the
    /// same transaction, so a reset can tell this copy from a damaged
    /// database (§19.3). The record stays until a reset or deletion.
    pub async fn end_for_copy(&self, slot: coven_merge::Slot) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_domains::sending::operation::end_for_copy(db, slot)
                })
            })
        })
        .await
    }

    /// `end_for_good` for a stop that the computer that keeps the store told
    /// this device, which also records the stop in the same transaction
    /// (§14.1). The device keeps its rows and its applied slot.
    pub async fn end_for_told(&self, told: coven_database_base::ToldStop) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                coven_database_base::pending::state_transaction(writer, |db| {
                    coven_database_domains::sending::operation::end_for_told(db, told)
                })
            })
        })
        .await
    }

    /// The stop that the computer that keeps the store told this device, if
    /// it told one.
    pub async fn told_stop(&self) -> Result<Option<coven_database_base::ToldStop>, DbError> {
        self.read_committed(coven_database_base::device_reset::read_told).await
    }

    /// Stop at this device's own removal, or its member's, which a reload
    /// found in history past the slots this device applied: install `state`,
    /// what the device keeps at the removal, over the device's own rows, and
    /// end what its app journaled, as the transaction applying the removal's
    /// slot does. The device keeps its copy and its applied slot (§14.1,
    /// §16.5).
    pub async fn stop_at_removal(
        &self,
        state: coven_database_base::StoreState,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            let reader = inner.access.database.reader()?;
            inner.with_files("stop at the device's removal", |writer, call, files| {
                inner.access.with_leased(&reader, |reader, reader_call| {
                    coven_database_base::transaction_constants::read_with_constants(
                        reader,
                        reader_call,
                        || {
                            coven_database_base::transaction_constants::schema_version(
                                reader,
                                reader_call,
                            )?;
                            coven_database_transactions::slots::own_removal::stop(
                                writer,
                                call,
                                reader,
                                reader_call,
                                &inner.access.write_schema,
                                &state,
                                files,
                            )
                        },
                    )
                })
            })
        })
        .await
    }

    /// How this installation stopped for good, if it did: its device removed
    /// or replaced, its member removed, or its member bound to a pair it
    /// doesn't hold, as the applied state says or as the computer that keeps
    /// the store told it (§14.1). `None` while the applied state doesn't name
    /// its device and nobody told it. A restore ending without its store
    /// reads it for the facts (§13.1).
    pub async fn device_stop(&self) -> Result<Option<coven_database_base::DeviceStop>, DbError> {
        self.call(|inner| {
            inner
                .access
                .with_committed(|db, _| coven_database_domains::sending::operation::stopped(db))
        })
        .await
    }

    /// The paths of objects whose time to go has passed by `now`, in seconds
    /// since the Unix epoch.
    pub async fn due_object_removals(&self, now: u64) -> Result<Vec<String>, DbError> {
        let now = i64::try_from(now).unwrap_or(i64::MAX);
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                Ok(db.query(
                    "SELECT path FROM _coven_object_removals WHERE after<=?1 ORDER BY after",
                    [now],
                    |r| r.get(0),
                )?)
            })
        })
        .await
    }

    /// The object at `path` is gone from storage.
    pub async fn object_removed(&self, path: String) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| coven_database_base::object_removals::removed(db, &path))
            })
        })
        .await
    }

    /// The devices gone for good whose join requests this device ended
    /// (§13.2).
    pub async fn requests_ended(&self) -> Result<BTreeSet<DeviceId>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                Ok(db.query("SELECT device FROM _coven_requests_ended", [], |r| {
                    r.get::<_, DeviceId>(0)
                })?)
            })
        })
        .await
        .map(|devices| devices.into_iter().collect())
    }

    /// This device ended `device`'s join requests: its gone marker is in
    /// storage, and nothing else was under its requests when listed (§13.2).
    pub async fn record_requests_ended(&self, device: DeviceId) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    Ok(db
                        .execute("INSERT INTO _coven_requests_ended(device) VALUES(?1)", [device])
                        .map(drop)?)
                })
            })
        })
        .await
    }

    /// The devices gone for good whose storage this device cleared once
    /// (§16.6, §17.10).
    pub async fn gone_storage_cleared(&self) -> Result<BTreeSet<DeviceId>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                Ok(db.query("SELECT device FROM _coven_gone_storage_cleared", [], |r| {
                    r.get::<_, DeviceId>(0)
                })?)
            })
        })
        .await
        .map(|devices| devices.into_iter().collect())
    }

    /// This device ended the uploads `device` left, listed its snapshot
    /// folders and deleted every body there that no announcement names
    /// (§16.6, §17.10). Recording it again, after clearing repeated because
    /// its operation hadn't finished, changes nothing.
    pub async fn record_gone_storage_cleared(&self, device: DeviceId) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    Ok(db.execute(
                        "INSERT INTO _coven_gone_storage_cleared(device) VALUES(?1) ON CONFLICT DO NOTHING",
                        [device],
                    )
                    .map(drop)?)
                })
            })
        })
        .await
    }

    /// Retire a finished operation. The caller must publish every reserved entry
    /// before discarding; removing this row cannot retire the publication queue.
    pub async fn finish_operation(&self, id: OperationId) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.transaction(|db| {
                    coven_database_domains::sending::operation::finish(db, id).map(drop)
                })
            })
        })
        .await
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "database_operations_tests.rs"]
pub(crate) mod tests;
