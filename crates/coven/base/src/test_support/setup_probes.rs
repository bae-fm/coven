//! What a setup left in the store's database, custody and storage.

use super::StoreFixture;
use coven_database::test_utils::{Followed, LiveSql};
use coven_database::{DbError, OperationId, StorageSetupOutcome};
use coven_storage::{ObjectPath, ObjectPrefix, Storage};
use std::num::NonZeroU64;

impl StoreFixture {
    /// The setups `coven_operations` lists, with their outcomes.
    pub async fn setups(&self) -> Vec<(OperationId, Option<StorageSetupOutcome>)> {
        self.database
            .read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT operation,outcome FROM coven_operations \
                     WHERE kind='StorageSetup' ORDER BY operation",
                    [],
                    |row| Ok((OperationId(row.get(0)?), row.get(1)?)),
                )?)
            })
            .await
            .unwrap()
    }

    /// The one setup listed, once it has ended.
    pub async fn ended_setup(&self) -> StorageSetupOutcome {
        let listed = self.setups().await;
        assert_eq!(listed.len(), 1, "one setup is listed: {listed:?}");
        let outcome = LiveSql::new(
            "SELECT outcome FROM coven_operations WHERE operation=?1",
            &[&listed[0].0 .0],
            |row| row.get::<_, Option<StorageSetupOutcome>>(0),
        )
        .one();
        Followed::<_, DbError>::new(self.database.subscribe(outcome))
            .wait_for(Option::is_some)
            .await
            .expect("the setup has ended")
    }

    /// Whether a setup's own credentials are still kept beside the committed
    /// ones.
    pub fn candidate_kept(&self) -> bool {
        self.store_keychain().setup_credentials().unwrap().is_some()
    }

    /// The path of the store's slot `number`.
    pub fn slot_path(&self, number: u64) -> ObjectPath {
        ObjectPath::slot(self.id(), NonZeroU64::new(number).expect("slots start at 1"))
    }

    /// Whether slot 1, which creates the store, is in storage.
    pub async fn created(&self) -> bool {
        self.storage().status(&self.slot_path(1)).await.unwrap().is_some()
    }

    /// The slot numbers storage holds for the store.
    pub async fn stored_slots(&self) -> Vec<u64> {
        let objects = self.storage().list(&ObjectPrefix::all(self.id())).await.unwrap();
        objects
            .iter()
            .filter_map(|object| object.path.slot_number())
            .map(|slot| slot.get())
            .collect()
    }
}
