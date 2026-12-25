//! The values a write records for each column and how a store reads them back.
use coven_database::test_support::records;
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, sql};
use coven_database::StoreDatabase;
use coven_database_base::DbError;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::value::Value;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use tokio::sync::OnceCell;

async fn open(store: &TestStore, seconds: u64) -> StoreDatabase {
    store.builder(tables(), vec![coven_database_transactions::Migration::addition_with(1, "references", move |sql| {
        sql.execute_batch("CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL)")?;
        Ok(())
    })]).clock(std::sync::Arc::new(coven_foundation::clock::FixedClock::new(std::time::UNIX_EPOCH+std::time::Duration::from_secs(seconds)))).open().await.unwrap()
}

fn tables() -> Vec<SyncedTable> {
    ["parents", "children"]
        .into_iter()
        .map(|name| SyncedTable::new(name, RowIdentity::SharedKey))
        .collect()
}

async fn reference(db: &StoreDatabase, lost: bool) -> Option<String> {
    if lost {
        return db
            .lost_values()
            .await
            .unwrap()
            .into_iter()
            .find_map(|loss| match loss.lost {
                coven_database_base::Lost::Cell(cell) if cell.column == "parent" => {
                    Some(match cell.value {
                        coven_database_base::types::Value::Null => None,
                        coven_database_base::types::Value::Text(text) => Some(text),
                        other => panic!("unexpected reference {other:?}"),
                    })
                }
                _ => None,
            })
            .expect("lost reference");
    }
    db.read(|sql| Ok::<_, DbError>(sql.query_row("SELECT parent FROM children", [], |r| r.get(0))?))
        .await
        .unwrap()
}

#[tokio::test]
async fn restored_parents_restore_live_references_while_losses_keep_written_values() {
    for (lost, assigned) in [(false, false), (true, false), (false, true)] {
        let ids = SequentialIds::new();
        let a_store = TestStore::with_ids(&ids);
        let b_store = TestStore::with_ids(&ids);
        let a = open(&a_store, 1).await;
        let b = open(&b_store, 2).await;
        sql(&a, "INSERT INTO parents VALUES('parent'),('Inbox')").await.unwrap();
        b.receive(records(&a).remove(0).into()).await.unwrap();
        sql(&b, "INSERT INTO children VALUES('child','parent')").await.unwrap();
        if lost {
            let c_store = TestStore::with_ids(&ids);
            let c = open(&c_store, 3).await;
            c.receive(records(&a).remove(0).into()).await.unwrap();
            sql(&c, "INSERT INTO children VALUES('child','Inbox')").await.unwrap();
            b.receive(records(&c).remove(0).into()).await.unwrap();
            c.close().await.unwrap();
        }
        // Save only the parent's input metadata for the reset fixture. The
        // production recompute below owns all changes to the child.
        let parent = coven_database::test_support::store_row("parents", "parent");
        let cells = b.inspect_writer(|db, _| db.query("SELECT c.column_id,c.row_id,c.write_id FROM _coven_cells c JOIN _coven_rows r ON r.id=c.row_id WHERE r.table_name='parents' AND r.key=?1", [&parent.key], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?))).unwrap());
        sql(&a, "DELETE FROM parents WHERE id='parent'").await.unwrap();
        b.receive(records(&a).remove(1).into()).await.unwrap();
        assert_eq!(reference(&b, lost).await, if lost { Some("parent".into()) } else { None });
        b.inspect_writer_schema(|db, call, schema| {
            let app = coven_database_base::write_rows::AppView::after(db, schema);
            let merge = coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
            let child = coven_database::test_support::store_row("children", "child");
            let state = merge.row(&child).unwrap().state;
            let written = if lost {
                &state.lost().iter().find(|(key, _)| key.column == "parent").unwrap().1.value
            } else {
                &state.cells()["parent"].value
            };
            assert_eq!(written.value, Value::Text("parent".into()));
            assert_eq!(written.parents.values().next().unwrap().generation, 1);
        });
        if assigned {
            // As in SQLite, assigning NULL to a cell that already reads NULL
            // changes nothing: no write, and the link as written stays.
            let queued = records(&b).len();
            sql(&b, "UPDATE children SET parent=NULL").await.unwrap();
            assert_eq!(
                records(&b).len(),
                queued,
                "an explicit NULL over a shown NULL records nothing"
            );
        }
        b.close().await.unwrap();
        let b = open(&b_store, 2).await;
        b.inspect_writer_schema(|db, call, schema| {
            db.transaction(|db| {
                let cells: Vec<_> =
                    cells.iter().map(|(column, _, write)| (*column, *write)).collect();
                coven_database_domains::merge::write_commit::restore_first_generation(
                    db, &parent, &cells,
                )?;
                coven_database_domains::apply::removal::applying(db, |db| {
                    db.execute("INSERT INTO parents VALUES('parent')", [])?;
                    Ok(())
                })?;
                let app = coven_database_base::write_rows::AppView::after(db, schema);
                let store =
                    coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
                coven_database_domains::apply::write_apply::WriteApply::new(
                    db,
                    call,
                    schema,
                    &store,
                    &app,
                    &app,
                    &Default::default(),
                )
                .apply(None, [parent].into())
            })
            .unwrap();
        });
        assert_eq!(
            reference(&b, lost).await,
            Some("parent".into()),
            "lost={lost}, assigned={assigned}"
        );
        assert_eq!(coven_database::test_support::count(&b, "_coven_written_values"), 0);
        for db in [a, b] {
            db.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn migrations_freeze_deleted_rows_and_preserve_surviving_written_references() {
    let clock = |seconds| {
        std::sync::Arc::new(coven_foundation::clock::FixedClock::new(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds),
        ))
    };
    let initial = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL,guard TEXT REFERENCES parents(id) ON DELETE CASCADE)";
    let migrations = |rename| {
        let sql = initial;
        let mut migrations = vec![coven_database_transactions::Migration::addition_with(
            1,
            "references",
            move |db| {
                db.execute_batch(sql)?;
                Ok(())
            },
        )];
        if rename {
            migrations.push(coven_database_transactions::Migration::breaking(
                2,
                "rename",
                "ALTER TABLE children RENAME COLUMN parent TO root",
                coven_database_base::OldWrites::Drop,
                tables(),
            ));
        }
        migrations
    };
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.builder(tables(), migrations(false)).clock(clock(1)).open().await.unwrap();
    let b = b_store.builder(tables(), migrations(false)).clock(clock(2)).open().await.unwrap();
    let c_store = TestStore::with_ids(&ids);
    let c = c_store.builder(tables(), migrations(false)).clock(clock(3)).open().await.unwrap();
    sql(&a, "INSERT INTO parents VALUES('parent'),('Inbox'),('Archive')").await.unwrap();
    c.receive(records(&a).remove(0).into()).await.unwrap();
    b.receive(records(&a).remove(0).into()).await.unwrap();
    sql(&a, "INSERT INTO children VALUES('removed','parent','parent'),('live','parent','Inbox')")
        .await
        .unwrap();
    b.receive(records(&a).remove(1).into()).await.unwrap();
    // Concurrent assignments leave a cell loss on the row that CASCADE removes.
    sql(&a, "UPDATE children SET parent='Inbox' WHERE id='removed'").await.unwrap();
    sql(&b, "UPDATE children SET parent='Archive' WHERE id='removed'").await.unwrap();
    for write in records(&a) {
        a.receive(write.into()).await.unwrap();
    }
    a.receive(records(&b).remove(0).into()).await.unwrap();
    sql(&c, "DELETE FROM parents WHERE id='parent'").await.unwrap();
    a.receive(records(&c).remove(0).into()).await.unwrap();
    c.close().await.unwrap();
    let losses = a.lost_values().await.unwrap();
    let row = losses
        .iter()
        .find_map(|loss| match &loss.lost {
            coven_database_base::Lost::Row(cells) => Some(cells),
            _ => None,
        })
        .expect("removed child");
    assert_eq!(
        row.iter().find(|cell| cell.column == "parent").unwrap().value,
        coven_database_base::types::Value::Text("Archive".into())
    );
    let snapshot_store = TestStore::with_ids(&ids);
    let snapshot_target = snapshot_store.builder(tables(), migrations(false)).open().await.unwrap();
    coven_database::test_support::snapshots::assert_loaded_losses(&a, &snapshot_target).await;
    snapshot_target.close().await.unwrap();
    a.close().await.unwrap();
    let a = a_store.builder(tables(), migrations(true)).open().await.unwrap();
    // The removed child is deleted at its generation: one frozen loss keeps its
    // old names and written values. The migration write had read the
    // concurrent cell, so its delete acknowledges that loss (§18.7).
    let retained = a.lost_values().await.unwrap();
    let removed = losses
        .iter()
        .find(|l| matches!(l.replaced_by, coven_database_base::Replacement::Rules(_)))
        .unwrap();
    assert_eq!(retained.len(), 1, "the migration delete read the cell loss");
    assert_eq!(
        retained[0].replaced_by,
        coven_database_base::Replacement::SchemaChange { version: 2 }
    );
    assert_eq!(
        (&retained[0].table, &retained[0].key, &retained[0].lost),
        (&removed.table, &removed.key, &removed.lost)
    );
    assert!(matches!(
        retained[0].target,
        coven_database_base::lost::LossTarget::Acknowledgements(_)
    ));
    a.inspect_writer_schema(|db, call, schema| {
        db.for_each::<_, coven_database_base::DbError>(
            "SELECT replacement_kind,value FROM _coven_lost WHERE frozen=1",
            [],
            |r| {
                let bytes = r.get::<_, Vec<u8>>(1)?;
                if r.get::<_, String>(0)? != "write" {
                    for value in
                        coven_format::merge_fields::decode_columns(&bytes).unwrap().values()
                    {
                        assert!(value.parents.is_empty(), "frozen row values are plain");
                    }
                } else {
                    assert!(
                        coven_format::merge_fields::decode_column_value(&bytes)
                            .unwrap()
                            .parents
                            .is_empty(),
                        "frozen cell values are plain"
                    );
                }
                Ok(())
            },
        )
        .unwrap();
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let merge = coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
        let live = coven_database::test_support::store_row("children", "live");
        assert_eq!(
            merge.row(&live).unwrap().state.cells()["root"].value.value,
            Value::Text("parent".into())
        );
    });
    let snapshot_target = snapshot_store.builder(tables(), migrations(true)).open().await.unwrap();
    for write in records(&snapshot_target) {
        a.receive(write.into()).await.unwrap();
    }
    coven_database::test_support::snapshots::assert_loaded_losses(&a, &snapshot_target).await;
    snapshot_target.close().await.unwrap();
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn dropping_a_lost_reference_keeps_its_written_value_as_plain_data() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let c_store = TestStore::with_ids(&ids);
    let a = open(&a_store, 1).await;
    let b = open(&b_store, 2).await;
    let c = open(&c_store, 3).await;
    sql(&a, "INSERT INTO parents VALUES('parent'),('Inbox')").await.unwrap();
    for target in [&b, &c] {
        target.receive(records(&a).remove(0).into()).await.unwrap();
    }
    sql(&b, "INSERT INTO children VALUES('child','parent')").await.unwrap();
    sql(&c, "INSERT INTO children VALUES('child','Inbox')").await.unwrap();
    b.receive(records(&c).remove(0).into()).await.unwrap();
    sql(&c, "DELETE FROM children").await.unwrap();
    b.receive(records(&c).remove(1).into()).await.unwrap();
    sql(&a, "DELETE FROM parents WHERE id='parent'").await.unwrap();
    b.receive(records(&a).remove(1).into()).await.unwrap();
    assert_eq!(reference(&b, true).await, Some("parent".into()));
    b.close().await.unwrap();
    let b = b_store.builder(tables(), vec![
        coven_database_transactions::Migration::addition_with(1, "references", move |db| {
            db.execute_batch("CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL)")?; Ok(())
        }),
        coven_database_transactions::Migration::breaking(2, "drop reference", "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY,parent TEXT); INSERT INTO rebuilt SELECT * FROM children; DROP TABLE children; ALTER TABLE rebuilt RENAME TO children", coven_database_base::OldWrites::Drop, tables()),
    ]).open().await.unwrap();
    assert_eq!(reference(&b, true).await, Some("parent".into()));
    b.inspect_writer(|db, _| {
        let bytes: Vec<u8> = db.query_row("SELECT l.value FROM _coven_lost l JOIN _coven_columns c ON c.id=l.column_id WHERE c.column_name='parent'", [], |r| r.get(0)).unwrap();
        let lost = coven_format::merge_fields::decode_column_value(&bytes).unwrap();
        assert!(lost.parents.is_empty());
        assert_eq!(lost.value, Value::Text("parent".into()));
    });
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// §8.1: a generated column has no cell. It can display a value no write
/// set, computed from a NULL-substituted reference or from inputs other writes
/// merged in, but no write carries it, so it is never lost and never kept as
/// written: in every arrival order it shows what SQLite computes from the
/// merged inputs, and only its inputs' losses are recorded.
const GENERATED_SCHEMA: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL,a TEXT,b TEXT,label TEXT AS (coalesce(parent,'none')),joined TEXT AS (a||b))";

/// Each case: its name, three concurrent writes stamped in this order, the
/// generated column, what it shows once all three apply, and the stored
/// column whose value they lose.
type GeneratedCase = (&'static str, [&'static str; 3], &'static str, &'static str, &'static str);

const GENERATED_CASES: [GeneratedCase; 2] = [
    (
        // Ben deletes p without having read Ana's reference to it; on a
        // device that applies his delete before Dan's write, label shows
        // 'none', which no write set.
        "reference",
        [
            "UPDATE children SET parent='p'",
            "DELETE FROM parents WHERE id='p'",
            "UPDATE children SET parent='q'",
        ],
        "label",
        "q",
        "parent",
    ),
    (
        // Ana and Ben set different inputs; once both apply, joined shows
        // 'AB', which no write set, until Dan's write replaces both.
        "inputs",
        [
            "UPDATE children SET a='A'",
            "UPDATE children SET b='B'",
            "UPDATE children SET a='D',b='D'",
        ],
        "joined",
        "DD",
        "a",
    ),
];

/// The arrival orders of a case's three writes.
const ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];

async fn open_generated(store: &TestStore, seconds: u64) -> StoreDatabase {
    store
        .builder(
            tables(),
            vec![coven_database_transactions::Migration::addition_with(
                1,
                "generated",
                move |sql| {
                    sql.execute_batch(GENERATED_SCHEMA)?;
                    Ok(())
                },
            )],
        )
        .clock(std::sync::Arc::new(coven_foundation::clock::FixedClock::new(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds),
        )))
        .open()
        .await
        .unwrap()
}

/// The case's initial write and its three concurrent writes, each made by an
/// author that had only the initial write.
struct GeneratedWrites {
    initial: WriteRecord,
    writes: Vec<WriteRecord>,
}

impl GeneratedWrites {
    /// The devices that make a case's writes: the initial write's author and
    /// one for each concurrent write.
    const AUTHORS: usize = 4;

    /// The writes of `case`, which each test process makes once.
    async fn of(case: usize) -> &'static Self {
        static MADE: [OnceCell<GeneratedWrites>; GENERATED_CASES.len()] =
            [const { OnceCell::const_new() }; GENERATED_CASES.len()];
        MADE[case].get_or_init(|| Self::make(case)).await
    }

    async fn make(case: usize) -> Self {
        let ids = SequentialIds::new();
        let stores: [TestStore; Self::AUTHORS] = std::array::from_fn(|_| TestStore::with_ids(&ids));
        let [origin_store, authors @ ..] = &stores;
        let origin = open_generated(origin_store, 1).await;
        sql(
            &origin,
            "INSERT INTO parents VALUES('o'),('p'),('q'); INSERT INTO children(id,parent,a,b) VALUES('c','o','x','y')",
        )
        .await
        .unwrap();
        let initial = records(&origin).remove(0);
        let mut writes = Vec::new();
        for (index, (store, statement)) in authors.iter().zip(GENERATED_CASES[case].1).enumerate() {
            let author = open_generated(store, 2 + index as u64).await;
            author.receive(initial.clone().into()).await.unwrap();
            sql(&author, statement).await.unwrap();
            writes.push(records(&author).remove(0));
            author.close().await.unwrap();
        }
        origin.close().await.unwrap();
        Self { initial, writes }
    }

    /// Ids for the stores that receive the writes, past their authors'.
    fn receivers() -> SequentialIds {
        let ids = SequentialIds::new();
        for _ in 0..Self::AUTHORS {
            TestStore::with_ids(&ids);
        }
        ids
    }
}

/// A device's losses as a sorted listing, its data and its count of lost rows.
type GeneratedOutcome =
    (Vec<String>, (Vec<coven_merge::RowState<Value>>, Vec<coven_format::loss::Loss>), i64);

/// What a device holds after the case's writes arrive in `order`: its losses
/// as a sorted listing, its data and its count of lost rows. A device never
/// loses the generated column, shows what SQLite computes from the merged
/// inputs, and keeps no written value.
async fn generated_outcome(case: usize, order: [usize; 3]) -> GeneratedOutcome {
    let GeneratedWrites { initial, writes } = GeneratedWrites::of(case).await;
    let (name, _, column, shown, input) = GENERATED_CASES[case];
    let store = TestStore::with_ids(&GeneratedWrites::receivers());
    let receiver = open_generated(&store, 10).await;
    receiver.receive(initial.clone().into()).await.unwrap();
    for index in order {
        receiver.receive(writes[index].clone().into()).await.unwrap();
    }
    let losses = receiver.lost_values().await.unwrap();
    let lost = |name: &str| {
        losses
            .iter()
            .any(|loss| matches!(&loss.lost, coven_database_base::Lost::Cell(cell) if cell.column == name))
    };
    assert!(!lost(column), "{name} {order:?}");
    assert!(lost(input), "{name} {order:?}");
    let displayed: String = receiver.inspect_writer(|db, _| {
        db.query_row(&format!("SELECT {column} FROM children"), [], |r| r.get(0)).unwrap()
    });
    assert_eq!(displayed, shown, "{name} {order:?}");
    assert_eq!(count(&receiver, "_coven_written_values"), 0, "{name} {order:?}");
    // The listing's order follows local column ids; compare as a set.
    let mut listed: Vec<_> = losses.iter().map(|loss| format!("{loss:?}")).collect();
    listed.sort();
    let outcome = (
        listed,
        coven_database::test_support::data(&receiver, Audience::Store),
        count(&receiver, "_coven_lost"),
    );
    receiver.close().await.unwrap();
    outcome
}

/// A device that receives the writes in `order` holds what one that receives
/// them in the first order holds.
async fn generated_columns_are_never_lost_or_kept_as_written_in(case: usize, order: usize) {
    static FIRST: [OnceCell<GeneratedOutcome>; GENERATED_CASES.len()] =
        [const { OnceCell::const_new() }; GENERATED_CASES.len()];
    let first = FIRST[case].get_or_init(|| generated_outcome(case, ORDERS[0])).await;
    if order != 0 {
        let later = generated_outcome(case, ORDERS[order]).await;
        assert_eq!(&later, first, "{} {:?}", GENERATED_CASES[case].0, ORDERS[order]);
    }
}

/// A snapshot taken while the generated column shows a value no write set
/// carries no generated column, and the loaded copy shows and loses the same.
async fn a_snapshot_of_a_generated_column_loads_the_same(case: usize) {
    let GeneratedWrites { initial, writes } = GeneratedWrites::of(case).await;
    let ids = GeneratedWrites::receivers();
    let source_store = TestStore::with_ids(&ids);
    let source = open_generated(&source_store, 10).await;
    let target_store = TestStore::with_ids(&ids);
    let target = open_generated(&target_store, 10).await;
    for write in [initial, &writes[0], &writes[1]] {
        source.receive(write.clone().into()).await.unwrap();
    }
    coven_database::test_support::snapshots::assert_loaded_losses(&source, &target).await;
    for db in [&source, &target] {
        db.receive(writes[2].clone().into()).await.unwrap();
    }
    coven_database::test_support::snapshots::assert_loaded_losses(&source, &target).await;
    for db in [source, target] {
        db.close().await.unwrap();
    }
}

// One test for each case and arrival order, and one for each case's
// snapshot, so they run in parallel.
coven_foundation::test_cases! {
    tokio::test;
    generated_columns_are_never_lost_or_kept_as_written_in;
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_012(0, 0);
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_021(0, 1);
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_102(0, 2);
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_120(0, 3);
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_201(0, 4);
    a_generated_column_from_a_reference_is_never_lost_or_kept_as_written_in_order_210(0, 5);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_012(1, 0);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_021(1, 1);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_102(1, 2);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_120(1, 3);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_201(1, 4);
    a_generated_column_from_a_inputs_is_never_lost_or_kept_as_written_in_order_210(1, 5);
}

#[tokio::test]
async fn a_snapshot_of_a_generated_column_from_a_reference_loads_the_same() {
    a_snapshot_of_a_generated_column_loads_the_same(0).await;
}

#[tokio::test]
async fn a_snapshot_of_a_generated_column_from_inputs_loads_the_same() {
    a_snapshot_of_a_generated_column_loads_the_same(1).await;
}
