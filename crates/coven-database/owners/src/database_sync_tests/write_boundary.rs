use crate::test_support::records;
use crate::test_support::TestStore;
use crate::write::tests::{count, notes, sql, NOTES};
use coven_database_base::{Boundary, DbError, StoreVersion};
use coven_database_transactions::BoundaryCoverage;
use coven_format::admin::{SnapshotId, StoreChange};
use coven_foundation::id_source::DeviceId;
use coven_merge::slot;
use coven_merge::{Audience, Slot};

/// Breaking version 2 explicitly drops late old writes: an index preserves the notes table,
/// while a table drop exercises frozen losses without the old app schema.
pub(crate) async fn version_two(store: &TestStore, notes_table: bool) -> crate::StoreDatabase {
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

impl crate::StoreDatabase {
    pub(crate) async fn check_boundary_fixture(&self, boundary: Boundary) -> Result<Slot, DbError> {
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
    pub(crate) async fn schema_fixture(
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
            snapshot: SnapshotId { audience, device: DeviceId(98), number: slot.get() },
            entry: slot,
        }))
    }
    pub(crate) async fn install_schema_fixture(
        &self,
        audience: Audience,
        version: u32,
        included: u64,
    ) -> Result<bool, DbError> {
        let boundary = self.schema_fixture(audience.clone(), version).await?;
        let entry = self.check_boundary_fixture(boundary).await?;
        self.coverage_fixture(entry, audience, included)
    }
    fn coverage_fixture(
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
    pub(crate) async fn exclude_later_writes(&self, version: u32) {
        self.install_schema_fixture(Audience::Store, version, self.applied_slot().await.unwrap())
            .await
            .unwrap();
    }
    pub(crate) async fn install_reset_fixture(
        &self,
        entry: Slot,
        audience: Audience,
        included: u64,
    ) -> Result<bool, DbError> {
        self.check_boundary_fixture(Boundary::Reset {
            entry,
            snapshot: SnapshotId {
                audience: audience.clone(),
                device: DeviceId(99),
                number: entry.get(),
            },
        })
        .await?;
        self.coverage_fixture(entry, audience, included)
    }
}

#[tokio::test]
async fn coverage_survives_restart_and_rejects_replacement() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    assert!(db.install_reset_fixture(slot(1), Audience::Store, 0).await.unwrap());
    assert!(!db.coverage_fixture(slot(1), Audience::Store, 0).unwrap());
    assert!(db.coverage_fixture(slot(1), Audience::Store, 1).is_err());
    db.close().await.unwrap();
    let db = store.schema(notes(), NOTES).await.unwrap();
    let boundaries = db
        .inspect_writer(|db, _| coven_database_transactions::slots::write_boundary::WriteBoundary::load(db))
        .unwrap();
    assert_eq!(boundaries.len(), 1);
    assert_eq!(
        boundaries[0].rule,
        coven_database_transactions::slots::write_boundary::BoundaryRule::Reset(slot(1))
    );
    assert_eq!(boundaries[0].included, 0);
    db.close().await.unwrap();
}

#[tokio::test]
async fn schema_boundaries_are_independent_for_each_audience() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    let record = records(&db).remove(0);
    let circle = Audience::Circle(coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(1)));
    let boundary = coven_database_transactions::slots::write_boundary::WriteBoundary {
        audience: circle.clone(),
        rule: coven_database_transactions::slots::write_boundary::BoundaryRule::Raise(2),
        included: 0,
    };
    assert!(boundary.excludes(&record.header, &Audience::Store, None).is_none());
    assert_eq!(
        boundary.excludes(&record.header, &circle, None),
        Some(coven_format::snapshot_rows::ChangeVerdict::Excluded(2))
    );
    assert!(db.install_schema_fixture(circle, 2, 0).await.unwrap());
    assert!(db.install_schema_fixture(Audience::Store, 2, 0).await.unwrap());
    assert_eq!(count(&db, "_coven_boundaries"), 2);
    db.close().await.unwrap();
}

#[tokio::test]
async fn reset_uses_the_authored_prefix_and_precedes_schema_exclusion() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    let mut header = records(&db).remove(0).header;
    let reset = coven_database_transactions::slots::write_boundary::WriteBoundary {
        audience: Audience::Store,
        rule: coven_database_transactions::slots::write_boundary::BoundaryRule::Reset(slot(5)),
        included: 3,
    };
    let raise = coven_database_transactions::slots::write_boundary::WriteBoundary {
        audience: Audience::Store,
        rule: coven_database_transactions::slots::write_boundary::BoundaryRule::Raise(2),
        included: 3,
    };
    let boundaries = [raise, reset];
    assert_eq!(
        coven_database_transactions::slots::write_boundary::WriteBoundary::part_verdict(
            &boundaries,
            &header,
            &Audience::Store,
            Some(slot(3))
        ),
        None
    );
    assert_eq!(
        coven_database_transactions::slots::write_boundary::WriteBoundary::part_verdict(
            &boundaries,
            &header,
            &Audience::Store,
            Some(slot(6))
        ),
        Some(coven_format::snapshot_rows::ChangeVerdict::Ignored(slot(5)))
    );
    header.read_through = 5;
    assert_eq!(
        coven_database_transactions::slots::write_boundary::WriteBoundary::part_verdict(
            &boundaries,
            &header,
            &Audience::Store,
            Some(slot(6))
        ),
        Some(coven_format::snapshot_rows::ChangeVerdict::Excluded(2))
    );
    db.close().await.unwrap();
}

/// A reset ignores Ben's write 1, which never read it. His write 2 did read
/// the reset, so it is judged; it edits the note write 1 created, a source the
/// reset ignored. Received after a raise with a converter, it is a lost value
/// naming that source, and the callback never sees the change (§18.6, §9.5).
#[tokio::test]
async fn a_change_built_on_a_reset_ignored_part_is_a_data_dependency_loss() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let (ben_store, receiver_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let ben = ben_store.schema(notes(), NOTES).await.unwrap();
    sql(&ben, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    sql(&ben, "UPDATE notes SET title='edited'").await.unwrap();
    let mut writes = records(&ben);

    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    let receiver = receiver_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "notes", NOTES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "index",
                    "CREATE INDEX notes_title ON notes(title)",
                    coven_database_base::OldWrites::Convert(std::sync::Arc::new(move |_| {
                        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    })),
                    notes(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    receiver.exclude_later_writes(2).await;
    let reset = slot(receiver.applied_slot().await.unwrap() + 1);
    assert!(receiver.install_reset_fixture(reset, Audience::Store, 1).await.unwrap());
    writes[1].header.read_through = reset.get();
    for write in &writes {
        receiver.receive(write.clone().into()).await.unwrap();
    }
    assert_eq!(count(&receiver, "notes"), 0);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let losses = receiver.lost_values().await.unwrap();
    assert!(
        matches!(&losses[..], [loss] if matches!(&loss.replaced_by,
            coven_database_base::Replacement::DataDependency { write, sources }
                if *write == writes[1].header.position
                    && sources.iter().all(|source| source.write == writes[0].header.position))),
        "{losses:?}"
    );
    receiver.close().await.unwrap();
    ben.close().await.unwrap();
}
