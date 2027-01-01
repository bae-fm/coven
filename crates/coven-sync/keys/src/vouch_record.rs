//! Where an open store keeps and shows its phone's vouch for the computer that
//! keeps it (§20.2).

use crate::keys_facet::introduction::unsaid;
use coven_database::{
    since_epoch, stored_time, DbError, Round, StoreDatabase, StoredVouch, VouchFacts,
};
use coven_foundation::column_names::UnknownName;
use coven_storage::{PhoneId, SavedVouch, StorageError, VouchLimit, VouchRecord, VouchStatus};
use coven_sync_base::RetryWaits;
use std::sync::Arc;
use std::time::SystemTime;

/// The record of an open store.
pub struct StoreVouch {
    database: StoreDatabase,
    waits: Arc<RetryWaits>,
}

impl StoreVouch {
    /// The record in `database`, of the store whose waits are `waits`.
    pub fn new(database: StoreDatabase, waits: Arc<RetryWaits>) -> Self {
        Self { database, waits }
    }
}

/// `time` as the store's rows have it. The relay's times end with the year 9999,
/// and a clock's are after the epoch.
fn stored(time: SystemTime) -> i64 {
    since_epoch(time, Round::Up).expect("the time is in the columns' range")
}

fn read(row: StoredVouch) -> Result<SavedVouch, DbError> {
    let held = row.held.map(|(limit, until)| {
        let limit: VouchLimit =
            limit.parse().map_err(|_unknown: UnknownName| DbError::DamagedDatabase)?;
        Ok::<_, DbError>((limit, stored_time(until)?))
    });
    Ok(SavedVouch {
        phone: row.phone.map(PhoneId),
        until: row.ends.map(stored_time).transpose()?,
        held: held.transpose()?,
    })
}

#[async_trait::async_trait]
impl VouchRecord for StoreVouch {
    async fn saved(&self) -> Result<SavedVouch, StorageError> {
        let row = self.database.relay_vouch().await;
        row.and_then(read).map_err(|error| unsaid(error.into()))
    }

    async fn save(&self, saved: SavedVouch) -> Result<(), StorageError> {
        let row = StoredVouch {
            phone: saved.phone.map(|phone| phone.0),
            ends: saved.until.map(stored),
            held: saved.held.map(|(limit, until)| (limit.name().to_owned(), stored(until))),
        };
        self.database.save_relay_vouch(row).await.map_err(|error| unsaid(error.into()))
    }

    fn retries(&self) -> u64 {
        self.waits.retries()
    }

    fn networks(&self) -> u64 {
        self.waits.networks()
    }

    fn show(&self, status: VouchStatus) {
        self.database.record_vouch(VouchFacts {
            standing: status.vouch.name(),
            until: status.until.map(stored),
            next: status.next.map(stored),
        });
    }
}

#[cfg(test)]
#[path = "vouch_record_tests.rs"]
mod tests;
