//! The calls that claim a sequence slot, transfer the claimed object and
//! settle the claim.

use super::StoreDatabase;
use coven_database_base::DbError;
use coven_foundation::task::CarriesBug;

impl StoreDatabase {
    /// Claim numbers and complete-slot digests recorded by every consumed slot, including refusals.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn last_claims(&self) -> Result<Vec<coven_format::snapshot::LastClaim>, DbError> {
        self.call(|inner| {
            inner.access.with_committed(|db, _| coven_database_base::sequence::claims(db))
        })
        .await
    }

    /// Original administrative, copy and announcement evidence retained by snapshots.
    pub async fn original_slots(&self) -> Result<Vec<coven_format::floor::OriginalSlot>, DbError> {
        self.call(|inner| {
            inner.access.with_committed(|db, _| {
                Ok(db.query(
                    "SELECT slot,record FROM _coven_slot_records ORDER BY slot",
                    [],
                    |row| {
                        Ok(coven_format::floor::OriginalSlot {
                            slot: coven_database_base::write_encoding::slot_counter(row.get(0)?)?,
                            object: row.get(1)?,
                        })
                    },
                )?)
            })
        })
        .await
    }

    /// The original object of the kept slot `slot`, one of
    /// [`Self::original_slots`].
    pub async fn original_slot(&self, slot: coven_merge::Slot) -> Result<Vec<u8>, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                db.query(
                    "SELECT record FROM _coven_slot_records WHERE slot=?1",
                    [slot.get().to_be_bytes()],
                    |row| row.get(0),
                )?
                .pop()
                .ok_or(DbError::DamagedDatabase)
            })
        })
        .await
    }

    /// Greatest locally reserved claim number, including finished journals.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn claim_counter(&self) -> Result<u64, DbError> {
        self.call(|inner| {
            inner.access.with_committed(|db, _| {
                coven_database_domains::sending::claim::reserved(db, inner.access.device)
            })
        })
        .await
    }

    /// Whether this copy journaled these complete bytes at this exact slot.
    pub async fn attempted_slot(
        &self,
        number: u64,
        path: coven_format::path::ObjectPath,
        digest: [u8; 32],
    ) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                coven_database_domains::sending::claim::attempted_digest(db, number, &path, &digest)
            })
        })
        .await
    }

    /// The active claim and every durable attempted path. `claim_range`
    /// reads the current attempt's exact bytes.
    pub async fn current_claim(&self) -> Result<Option<coven_database_domains::Claim>, DbError> {
        self.call(|inner| {
            inner.access.with_committed(|db, _| coven_database_domains::sending::claim::current(db))
        })
        .await
    }

    /// Seal and stage outside the application writer, then atomically reserve
    /// the claim number and retain its complete attempted bytes.
    /// Returning the attempt proves the journal transaction has committed.
    pub async fn begin_claim<F, R, E>(
        &self,
        work: coven_database_domains::ClaimWork,
        seal: F,
    ) -> Result<coven_database_domains::Claim, E>
    where
        F: FnOnce(u64) -> Result<coven_database_domains::ClaimAttempt<R>, E> + Send + 'static,
        R: std::io::Read + Send + 'static,
        E: From<DbError> + CarriesBug + Send + 'static,
    {
        self.call(move |inner| {
            let number = inner
                .access
                .with_committed(|db, _| {
                    coven_database_domains::sending::claim::reserved(db, inner.access.device)
                })?
                .checked_add(1)
                .ok_or(DbError::ClaimNumberExhausted)?;
            let attempt = seal(number)?;
            Ok(inner.inputs.prepare_claim(attempt, |prepared| {
                inner.access.with_writer(|writer, _| {
                    writer.stream_transaction(|db| {
                        coven_database_domains::sending::claim::begin(
                            db,
                            inner.access.device,
                            work,
                            number,
                            prepared,
                        )
                    })
                })
            })?)
        })
        .await
    }

    /// Stream the current attempt's exact ciphertext from one committed reader.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn read_current_attempt<T, E, F>(&self, consume: F) -> Result<T, E>
    where
        T: Send + 'static,
        E: From<DbError> + CarriesBug + Send + 'static,
        F: FnOnce(coven_database_domains::ClaimBytes<'_>) -> Result<T, E> + Send + 'static,
    {
        self.call(move |inner| {
            inner.access.with_reader(|db, call| {
                coven_database_base::transaction_constants::read_with_constants(db, call, || {
                    coven_database_domains::sending::claim::read_attempt(db, consume)
                })
            })
        })
        .await
    }

    /// Retain a new envelope only after the prior attempt was proved not landed.
    pub async fn retry_claim<R: std::io::Read + Send + 'static>(
        &self,
        attempt: coven_database_domains::ClaimAttempt<R>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.inputs.prepare_claim(attempt, |prepared| {
                inner.access.with_writer(|writer, _| {
                    writer.stream_transaction(|db| {
                        coven_database_domains::sending::claim::retry(db, prepared)
                    })
                })
            })
        })
        .await
    }

    /// Settle from checked kept bytes or the floor's authenticated snapshot.
    pub async fn settle_claim(
        &self,
        read: coven_database_domains::ClaimRead,
    ) -> Result<coven_database_domains::ClaimSettlement, DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.stream_transaction(|db| {
                    coven_database_domains::sending::claim::settle(db, read)
                })
            })
        })
        .await
    }

    /// Finish a settled claim and its optional operation transition atomically.
    pub async fn finish_claim(
        &self,
        operation: Option<coven_database_domains::OperationUpdate>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, _| {
                writer.stream_transaction(|db| {
                    coven_database_domains::sending::claim::finish(db)?;
                    if let Some(update) = operation {
                        coven_database_domains::sending::operation::advance(db, &update)?;
                    }
                    Ok(())
                })
            })
        })
        .await
    }

    /// Whether the open claim attempted this path. Finished journals are deleted.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn attempted_claim(
        &self,
        path: coven_format::path::ObjectPath,
    ) -> Result<bool, DbError> {
        self.call(move |inner| {
            inner.access.with_committed(|db, _| {
                coven_database_domains::sending::claim::attempted(db, &path)
            })
        })
        .await
    }
}
