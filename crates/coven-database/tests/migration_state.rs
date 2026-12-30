//! What a migration keeps of the store's rows and their writes: circle rows,
//! late edits to deleted rows, attempted and untried records, and the setters of each
//! cell.

use coven_database::test_support::migrations::{
    circle_id, migration_insert, migration_tables, setters, MIGRATION_SCHEMA,
};
use coven_database::test_support::{count, records, TestStore};
use coven_database::StoreDatabase;
use coven_format::value::Value as Scalar;
use coven_format::write::WriteRecord;
use coven_merge::{Audience, ColumnValue, ForeignKey, Operation, Parent, RowId};
use std::collections::BTreeMap;

fn generations(db: &StoreDatabase, row: &RowId) -> Vec<(u64, coven_merge::WriteId)> {
    db.inspect_writer_schema(|db, call, schema| {
        let store = coven_database_domains::merge::merge_store::MergeStore::from_schema(
            db,
            call,
            &schema.schema,
        );
        Ok::<_, coven_database_base::DbError>(
            store.row(row)?.state.generations().iter().map(|(g, w)| (*g, *w)).collect(),
        )
    })
    .unwrap()
}

fn row_of(write: &WriteRecord) -> RowId {
    write.parts[0].rows[0].row.clone()
}

fn migrated(store: &TestStore, converter: bool) -> coven_database::DatabaseBuilder {
    let old_writes = if converter {
        coven_database_base::OldWrites::Convert(std::sync::Arc::new(|_| Ok(())))
    } else {
        coven_database_base::OldWrites::Drop
    };
    let index = coven_database_transactions::Migration::breaking(
        2,
        "index",
        "CREATE INDEX rows_a ON rows(a)",
        old_writes,
        migration_tables(),
    );
    store.builder(
        migration_tables(),
        vec![coven_database_transactions::Migration::addition(1, "rows", MIGRATION_SCHEMA), index],
    )
}

#[tokio::test]
async fn deleted_circle_rows_are_included_in_migration_removals() {
    use coven_database_base::Replacement;
    let parent = migration_insert(0, 0, Audience::Circle(circle_id()));
    let mut child = migration_insert(1, 1, Audience::Circle(circle_id()));
    let Operation::Insert(columns) = &mut child.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.insert(
        "parent".into(),
        ColumnValue {
            value: coven_format::key::decode_key(&row_of(&parent).key).unwrap().remove(0),
            parents: BTreeMap::from([(
                ForeignKey::new(["parent"], "rows", ["id"]),
                Parent { row: row_of(&parent), generation: 1 },
            )]),
        },
    );
    child.header.read_through = 1;
    let mut first = migration_insert(2, 2, Audience::Store);
    let mut second = migration_insert(3, 3, Audience::Store);
    for write in [&mut first, &mut second] {
        let Operation::Insert(columns) = &mut write.parts[0].rows[0].change.operation else {
            unreachable!()
        };
        columns.get_mut("b").unwrap().value = Scalar::Text("same".into());
    }
    let store = TestStore::new();
    let db = store.schema(migration_tables(), MIGRATION_SCHEMA).await.unwrap();
    for write in [&parent, &child, &first, &second] {
        assert_eq!(
            db.receive(write.clone().into()).await.unwrap(),
            coven_database_base::ApplyOutcome::Applied
        );
    }
    coven_database::test_support::delete_circle(&db, circle_id()).await.unwrap();
    assert_eq!(count(&db, "rows"), 1);
    let hidden = db.lost_values().await.unwrap();
    assert_eq!(hidden.len(), 3);
    db.close().await.unwrap();
    let db = migrated(&store, false).open().await.unwrap();
    let marker = records(&db).last().unwrap().header.position;
    for write in [&parent, &child] {
        assert_eq!(generations(&db, &row_of(write)), [(1, write.header.position), (2, marker)]);
    }
    assert_eq!(generations(&db, &row_of(&second)), [(1, second.header.position), (2, marker)]);
    let losses = db.lost_values().await.unwrap();
    assert_eq!(losses.len(), 3, "{losses:#?}");
    let frozen: Vec<_> = losses
        .iter()
        .filter(|l| matches!(l.replaced_by, Replacement::SchemaChange { version: 2 }))
        .collect();
    assert_eq!(frozen.len(), 3);
    db.close().await.unwrap();
}

/// A converted late edit loses to the migration's counted delete. Loading the
/// same prefix keeps its generations, original evidence and frozen values.
#[tokio::test]
async fn late_edits_to_a_migration_deleted_row_lose_to_its_delete() {
    use coven_database::test_support::sql;
    let ids = coven_foundation::id_source::SequentialIds::new();
    let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
    let ana = stores[0].schema(migration_tables(), MIGRATION_SCHEMA).await.unwrap();
    let carol = stores[1].schema(migration_tables(), MIGRATION_SCHEMA).await.unwrap();
    let target = stores[2].schema(migration_tables(), MIGRATION_SCHEMA).await.unwrap();
    sql(&ana,"INSERT INTO rows(id,audience,a,b) VALUES('00000000-0000-4000-8000-000000000001','store',1,'x')").await.unwrap();
    sql(&carol,"INSERT INTO rows(id,audience,a,b) VALUES('00000000-0000-4000-8000-000000000002','store',1,'x')").await.unwrap();
    let created = records(&carol)[0].clone();
    sql(&carol, "UPDATE rows SET a=5").await.unwrap();
    let edit = records(&carol)[1].clone();
    for write in [records(&ana)[0].clone(), created.clone()] {
        target.receive(write.into()).await.unwrap();
    }
    target.close().await.unwrap();
    let target = migrated(&stores[2], true).open().await.unwrap();
    target.exclude_later_writes(2).await;
    let marker = records(&target).last().unwrap().header.position;
    let fresh = migrated(&stores[3], true).open().await.unwrap();
    for write in records(&fresh) {
        target.receive(write.into()).await.unwrap();
    }
    coven_database::test_support::snapshots::assert_raised_losses(&target, &fresh).await;
    for db in [&target, &fresh] {
        db.receive(edit.clone().into()).await.unwrap();
        assert_eq!(generations(db, &row_of(&created)), [(1, created.header.position), (2, marker)]);
        let losses = db.lost_values().await.unwrap();
        assert!(losses
            .iter()
            .any(|loss| loss.replaced_by == coven_database_base::Replacement::Write(marker)
                && setters(loss) == vec![("a".into(), edit.header.position)]));
        assert!(losses.iter().any(|loss| loss.replaced_by
            == coven_database_base::Replacement::SchemaChange { version: 2 }));
    }
    assert_eq!(target.lost_values().await.unwrap(), fresh.lost_values().await.unwrap());
    for db in [ana, carol, target, fresh] {
        db.close().await.unwrap();
    }
}

mod queued {
    //! A local breaking migration leaves every queued original record as it
    //! was authored (§18.5); only the local state and its marker change.
    use coven_database::{
        test_support::records,
        test_support::TestStore,
        test_support::{notes, sql, NOTES},
        *,
    };
    use coven_format::{value::Value as WireValue, write::WriteDisposition};
    use coven_merge::{Operation, RowId, RowState};
    use std::sync::Arc;

    fn queued_bytes(db: &StoreDatabase) -> Vec<Vec<u8>> {
        db.inspect_writer(|db, _| {
            db.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| r.get(0)).unwrap()
        })
    }
    fn initial() -> Migration {
        Migration::addition(1, "notes", NOTES)
    }
    fn state(db: &StoreDatabase, row: &RowId) -> RowState<WireValue> {
        db.inspect_writer_schema(|db, call, schema| {
            let app = coven_database_base::write_rows::AppView::after(db, schema);
            coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app)
                .row(row)
                .unwrap()
                .state
        })
    }

    #[tokio::test]
    async fn an_attempted_and_an_untried_record_keep_their_local_setters() {
        let store = TestStore::new();
        let db = store.schema(notes(), NOTES).await.unwrap();
        sql(&db, "INSERT INTO notes VALUES('42','one','body')").await.unwrap();
        coven_database::test_support::upload::attempt(&db, 255).await.unwrap();
        sql(&db, "UPDATE notes SET title='two'").await.unwrap();
        let original = queued_bytes(&db);
        let writes = records(&db);
        db.close().await.unwrap();
        let db = store
            .builder(
                notes(),
                vec![
                    initial(),
                    Migration::breaking(
                        2,
                        "rename",
                        "ALTER TABLE notes RENAME COLUMN title TO name",
                        coven_database_base::OldWrites::Drop,
                        notes(),
                    ),
                ],
            )
            .open()
            .await
            .unwrap();
        assert_eq!(queued_bytes(&db)[..2], original[..]);
        let current = state(&db, &writes[1].parts[0].rows[0].row);
        assert_eq!(current.cells()["name"].write, writes[1].header.position);
        assert_eq!(current.cells()["body"].write, writes[0].header.position);
        assert!(!current.cells().contains_key("title"));
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn another_applied_winner_keeps_its_cell_through_the_migration() {
        let ids = coven_foundation::id_source::SequentialIds::new();
        let store = TestStore::with_ids(&ids);
        let peer_store = TestStore::with_ids(&ids);
        let db = store.schema(notes(), NOTES).await.unwrap();
        let peer = peer_store.schema(notes(), NOTES).await.unwrap();
        sql(&db, "INSERT INTO notes VALUES('42','one','body')").await.unwrap();
        db.receive(records(&db)[0].clone().into()).await.unwrap();
        peer.receive(records(&db).remove(0).into()).await.unwrap();
        sql(&peer, "UPDATE notes SET title='other device'").await.unwrap();
        let record = records(&peer).remove(0);
        let remote = record.header.position.device;
        db.receive(record.into()).await.unwrap();
        peer.close().await.unwrap();
        db.close().await.unwrap();
        let db = store
            .builder(
                notes(),
                vec![
                    initial(),
                    Migration::breaking(
                        2,
                        "rename",
                        "ALTER TABLE notes RENAME COLUMN title TO name",
                        coven_database_base::OldWrites::Drop,
                        notes(),
                    ),
                ],
            )
            .open()
            .await
            .unwrap();
        let row = &records(&db)[0].parts[0].rows[0].row;
        let current = state(&db, row);
        assert_eq!(current.cells()["name"].write.device, remote);
        assert_eq!(current.cells()["name"].value.value, WireValue::Text("other device".into()));
        assert!(current.lost().is_empty());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_column_used_only_by_attempted_writes_can_be_dropped() {
        let store = TestStore::new();
        let db = store.schema(notes(), NOTES).await.unwrap();
        sql(&db, "INSERT INTO notes VALUES('42','one','body')").await.unwrap();
        coven_database::test_support::upload::attempt(&db, 1).await.unwrap();
        sql(&db, "UPDATE notes SET title='two'").await.unwrap();
        db.close().await.unwrap();
        let db = store
            .builder(
                notes(),
                vec![
                    initial(),
                    Migration::breaking(
                        2,
                        "drop body",
                        "ALTER TABLE notes DROP COLUMN body",
                        coven_database_base::OldWrites::Drop,
                        notes(),
                    ),
                ],
            )
            .open()
            .await
            .unwrap();
        let actual = records(&db);
        let current = state(&db, &actual[1].parts[0].rows[0].row);
        assert!(!current.cells().contains_key("body"));
        assert_eq!(current.cells()["title"].write, actual[1].header.position);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_late_new_schema_title_competes_with_the_title_setter_and_leaves_the_slug() {
        use coven_format::write::{WriteHeader, WritePart, WriteRecord};
        use coven_foundation::{clock::FixedClock, id_source::DeviceId};
        use coven_merge::{Audience, Change, ColumnValue, Timestamp, WriteId};
        use std::{
            collections::BTreeMap,
            time::{Duration, UNIX_EPOCH},
        };
        let store = TestStore::new();
        let db = store.schema(notes(), NOTES).await.unwrap();
        sql(&db, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
        sql(&db, "UPDATE notes SET title='new title'").await.unwrap();
        let original = records(&db);
        let old_stamp = original[1].header.timestamp.milliseconds();
        db.close().await.unwrap();
        let db = store.builder(notes(),vec![initial(),Migration::breaking(2, "slug", "ALTER TABLE notes RENAME COLUMN title TO name; ALTER TABLE notes ADD COLUMN slug TEXT; UPDATE notes SET slug=replace(name,' ','-')", coven_database_base::OldWrites::Convert(std::sync::Arc::new(|r| { r.rename_column("title","name"); Ok(()) })), notes())]).clock(Arc::new(FixedClock::new(UNIX_EPOCH+Duration::from_millis(old_stamp+1000)))).open().await.unwrap();
        let late = WriteId { device: DeviceId(999), number: 1 };
        let row = original[0].parts[0].rows[0].row.clone();
        let record = WriteRecord {
            header: WriteHeader {
                position: late,
                timestamp: Timestamp::new(old_stamp + 1, 0, late.device).unwrap(),
                read_through: 1,
                schema_version: 2,
                disposition: WriteDisposition::Apply,
            },
            parts: vec![WritePart {
                executions: Vec::new(),
                dismissals: Vec::new(),
                audience: Audience::Store,
                rows: vec![coven_format::write::RowChange {
                    creator: None,
                    execution: Default::default(),
                    row: row.clone(),
                    change: Change {
                        generation: 1,
                        operation: Operation::Update(
                            [(
                                "name".into(),
                                ColumnValue {
                                    value: WireValue::Text("late title".into()),
                                    parents: BTreeMap::new(),
                                },
                            )]
                            .into(),
                        ),
                    },
                    old: BTreeMap::new(),
                    sources: coven_format::write_sources::WriteSources {
                        generation: Some(coven_format::write_sources::ChangeId {
                            write: original[0].header.position,
                            row: row.clone(),
                        }),
                        setters: [(
                            "name".into(),
                            coven_format::write_sources::CellSource {
                                change: coven_format::write_sources::ChangeId {
                                    write: original[0].header.position,
                                    row: row.clone(),
                                },
                                column: "title".into(),
                            },
                        )]
                        .into(),
                    },
                }],
            }],
        };
        for write in records(&db) {
            db.receive(write.into()).await.unwrap();
        }
        assert_eq!(db.receive(record.into()).await.unwrap(), ApplyOutcome::Applied);
        let current = state(&db, &row);
        assert_eq!(current.cells()["name"].write, late);
        assert_eq!(current.cells()["name"].value.value, WireValue::Text("late title".into()));
        assert_eq!(current.cells()["slug"].value.value, WireValue::Text("new-title".into()));
        assert_eq!(current.cells()["slug"].write, records(&db)[2].header.position);
        db.close().await.unwrap();
    }
}
