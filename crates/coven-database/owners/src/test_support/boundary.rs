//! Stores that open at a breaking schema version, and the boundaries a test
//! installs in them as an applied raise or reset would.

use crate::test_support::{notes, TestStore, NOTES};
use crate::StoreDatabase;
use coven_database_base::{Boundary, DbError, StoreVersion};
use coven_database_transactions::BoundaryCoverage;
use coven_format::admin::{SnapshotFileId, StoreChange};
use coven_foundation::id_source::DeviceId;
use coven_merge::slot;
use coven_merge::{Audience, Slot};

/// Breaking version 2 explicitly drops late old writes: an index preserves the notes table,
/// while a table drop exercises frozen losses without the old app schema.
pub async fn version_two(store: &TestStore, notes_table: bool) -> StoreDatabase {
    let (tables, change) = if notes_table {
        (notes(), "CREATE INDEX notes_title ON notes(title)")
    } else {
        (Vec::new(), "DROP TABLE notes")
    };
    store
        .builder(
            tables.clone(),
            vec![
                coven_database_transactions::Migration::addition(1, "notes", NOTES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "change",
                    change,
                    coven_database_base::OldWrites::Drop,
                    tables.clone(),
                ),
            ],
        )
        .open()
        .await
        .unwrap()
}

impl StoreDatabase {
    pub async fn check_boundary_fixture(&self, boundary: Boundary) -> Result<Slot, DbError> {
        let entry = boundary.entry();
        let change = match &boundary {
            Boundary::SchemaChange(v) => {
                StoreChange::RaiseSchema { version: v.number, announcement: v.entry }
            }
            Boundary::Reset { entry, .. } => StoreChange::Reset { announcement: *entry },
        };
        let mut state = self.store_state().await.unwrap();
        boundary.apply(&mut state);
        self.admin_fixture(change, state, Some(boundary)).await?;
        Ok(entry)
    }
    pub async fn schema_fixture(
        &self,
        audience: Audience,
        version: u32,
    ) -> Result<Boundary, DbError> {
        if let Some(v) =
            self.store_state().await.unwrap().schema.get(&audience).filter(|v| v.number == version)
        {
            return Ok(Boundary::SchemaChange(v.clone()));
        }
        let slot = slot(self.applied_slot().await? + 1);
        Ok(Boundary::SchemaChange(StoreVersion {
            number: version,
            snapshot: SnapshotFileId { audience, device: DeviceId(98), number: slot.get() },
            entry: slot,
        }))
    }
    pub async fn install_schema_fixture(
        &self,
        audience: Audience,
        version: u32,
        included: u64,
    ) -> Result<bool, DbError> {
        let boundary = self.schema_fixture(audience.clone(), version).await?;
        let entry = self.check_boundary_fixture(boundary).await?;
        self.coverage_fixture(entry, audience, included)
    }
    /// Record that `audience` waits for its rebuild under a marker queued
    /// now, as applying a slot that makes it readable below the app's version
    /// does (§18.3).
    pub fn rebuild_wait_fixture<P: coven_database_base::PendingValue>(
        &self,
        audience: Audience,
        now: std::time::SystemTime,
    ) -> Result<(), DbError> {
        self.inspect_writer_schema(|db, call, schema| {
            db.transaction(|db| {
                coven_database_transactions::migrations::rebuild_wait::begin::<P>(
                    db,
                    call,
                    schema,
                    now,
                    &[coven_database_transactions::migrations::rebuild_wait::Below {
                        audience,
                        newly_readable: true,
                    }],
                )
            })
        })
    }
    pub fn coverage_fixture(
        &self,
        entry: Slot,
        audience: Audience,
        included: u64,
    ) -> Result<bool, DbError> {
        self.inspect_writer(|db, _| {
            db.transaction(|db| {
                let boundary = coven_database_transactions::slots::write_boundary::selected(db)?
                    .into_iter()
                    .find(|b| b.entry() == entry)
                    .unwrap();
                let changed = coven_database_transactions::slots::write_boundary::record_coverage(
                    db,
                    &BoundaryCoverage { boundary, included },
                )?;
                coven_database_base::reload_gate::clear_reload(db, &audience)?;
                Ok(changed)
            })
        })
    }
    /// Cover the consumed prefix with a raise. Later older-schema writes
    /// are excluded only if they cross a breaking step with an explicit drop choice.
    pub async fn exclude_later_writes(&self, version: u32) {
        self.install_schema_fixture(Audience::Store, version, self.applied_slot().await.unwrap())
            .await
            .unwrap();
    }
    pub async fn install_reset_fixture(
        &self,
        entry: Slot,
        audience: Audience,
        included: u64,
    ) -> Result<bool, DbError> {
        self.check_boundary_fixture(Boundary::Reset {
            entry,
            snapshot: SnapshotFileId {
                audience: audience.clone(),
                device: DeviceId(99),
                number: entry.get(),
            },
        })
        .await?;
        self.coverage_fixture(entry, audience, included)
    }
}
