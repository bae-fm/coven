//! A pin prepared before the write that commits it (§17.8): each file's
//! whole cache copy written, synced and checked under a name reserved in
//! this store, or a checked whole copy already kept. Preparing pins
//! nothing; the write's `pin` step does, for every file at once.

use super::{CacheReservation, FileDatabase};
use coven_database_base::DbError;
use coven_database_domains::FileRef;
use coven_database_domains::PreparedPin;
use coven_foundation::locks::read_unpoisoned;

impl FileDatabase {
    /// A pin of `copies`, whole files written, synced and checked, and of
    /// `kept`, files already kept whole. The copies' names stay reserved
    /// until a write commits the pin or it is dropped.
    pub fn prepared_pin(
        &self,
        copies: Vec<CacheReservation>,
        kept: Vec<FileRef>,
    ) -> Result<PreparedPin, DbError> {
        let reserved = {
            let slot = read_unpoisoned(&self.database.inner);
            slot.as_ref().ok_or(DbError::StoreClosed)?.staging.clone()
        };
        let copies = copies
            .into_iter()
            .map(|mut reservation| {
                // The name stays reserved, now for the prepared pin, which
                // holds nothing close or a reopen waits for.
                let _writing = reservation.writing.take();
                (reservation.file.clone(), reservation.name.clone())
            })
            .collect();
        Ok(PreparedPin::new(reserved, copies, kept))
    }

    /// Commit a prepared pin in a write of its own, as an app's write does
    /// with its `pin` step, for tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn commit_pin(&self, prepared: PreparedPin) -> Result<(), DbError> {
        self.database.write(move |sql| sql.pin(prepared)).await
    }

    /// Whether a checked whole copy of this stored file is kept here, pinned.
    pub async fn kept(&self, file: &FileRef) -> Result<bool, DbError> {
        let file = file.clone();
        self.read(move |db, _| coven_database_domains::files::cache_records::kept(db, &file)).await
    }
}
