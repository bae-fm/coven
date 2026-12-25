//! Composite reference columns keep one authored tuple through concurrent writes, snapshots and refusals.
use coven_database::test_support;
use coven_database::test_support::records;
use coven_database::test_support::sql;
use coven_database::test_support::MadeStores;
use coven_database::test_support::TestStore;
use coven_database::StoreDatabase;
use coven_database_base::DbError;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::value::Value;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use coven_merge::Operation;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Cursor,
};

const SCHEMA: &str = "CREATE TABLE parents(a TEXT NOT NULL,b INT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,a TEXT,b INT,FOREIGN KEY(a,b) REFERENCES parents(a,b))";
fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("parents", RowIdentity::SharedKey).key_columns(["a", "b"]),
        SyncedTable::new("children", RowIdentity::SharedKey),
    ]
}

async fn history(null: bool, hybrid_parent: bool) -> Vec<WriteRecord> {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = sa.schema(tables(), SCHEMA).await.unwrap();
    let b = sb.schema(tables(), SCHEMA).await.unwrap();
    sql(&a, if null { "INSERT INTO children VALUES('child',NULL,NULL)" } else if hybrid_parent {
        "INSERT INTO parents VALUES('A',3),('B',3),('A',5),('B',5); INSERT INTO children VALUES('child','A',3)"
    } else {
        "INSERT INTO parents VALUES('A',3),('B',3),('A',5); INSERT INTO children VALUES('child','A',3)"
    }).await.unwrap();
    let initial = records(&a).remove(0);
    b.receive(initial.clone().into()).await.unwrap();
    sql(&a, "UPDATE children SET a='B'").await.unwrap();
    sql(&b, "UPDATE children SET b=5").await.unwrap();
    let result = vec![initial, records(&a).pop().unwrap(), records(&b).pop().unwrap()];
    a.close().await.unwrap();
    b.close().await.unwrap();
    result
}

coven_foundation::test_cases! {
    tokio::test;
    compare;
    concurrent_changes_to_a_reference_keep_one_authored_tuple(false, false, false);
    concurrent_changes_whose_mixed_tuple_names_a_parent_keep_one_authored_tuple(false, false, true);
    concurrent_changes_to_a_null_reference_keep_one_authored_tuple(false, true, false);
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN"]
async fn composite_reference_differential_of_a_reference() {
    compare(true, false, false).await;
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN"]
async fn composite_reference_differential_of_a_mixed_tuple_naming_a_parent() {
    compare(true, false, true).await;
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN"]
async fn composite_reference_differential_of_a_null_reference() {
    compare(true, true, false).await;
}

async fn compare(lean: bool, null: bool, hybrid_parent: bool) {
    let original = history(null, hybrid_parent).await;
    for winner in [1, 2] {
        let mut writes = original.clone();
        let base = writes[0].header.timestamp.milliseconds();
        for (i, write) in writes.iter_mut().enumerate().skip(1) {
            write.header.timestamp = coven_merge::Timestamp::new(
                base + if i == winner { 2 } else { 1 },
                0,
                write.header.position.device,
            )
            .unwrap();
        }
        let expected = if winner == 1 {
            (Some("B".to_owned()), if null { None } else { Some(3) })
        } else {
            (if null { None } else { Some("A".to_owned()) }, Some(5))
        };
        let mut states = Vec::new();
        for order in [[0, 1, 2], [0, 2, 1]] {
            let fixture = TestStore::new();
            let db = fixture.schema(tables(), SCHEMA).await.unwrap();
            for i in order {
                db.receive(writes[i].clone().into()).await.unwrap();
            }
            let tuple = db.inspect_writer(|db, _| {
                db.query_row("SELECT a,b FROM children", [], |r| {
                    Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<i64>>(1)?))
                })
                .unwrap()
            });
            assert_eq!(tuple, expected);
            let child = &writes[1].parts[0].rows[0].row;
            db.inspect_writer_schema(|writer, call, schema| {
                let app = coven_database_base::write_rows::AppView::after(writer, schema);
                let store =
                    coven_database_domains::merge::merge_store::MergeStore::new(writer, call, &app);
                let state = store.row(child).unwrap().state;
                for column in ["a", "b"] {
                    assert_eq!(state.cells()[column].write, writes[winner].header.position);
                }
                assert_eq!(state.cells()["a"].value.parents, state.cells()["b"].value.parents);
                assert_eq!(state.cells()["a"].value.parents.is_empty(), null);
                if !null {
                    let parent = state.cells()["a"].value.parents.values().next().unwrap();
                    assert_eq!(
                        coven_format::key::decode_key(&parent.row.key).unwrap(),
                        [
                            Value::Text(expected.0.clone().unwrap()),
                            Value::Integer(expected.1.unwrap())
                        ]
                    );
                }
                assert_eq!(state.lost().len(), 2);
            });
            if lean {
                compare_lean(&writes, &order, &db);
            }
            states.push(test_support::data(&db, Audience::Store));
            db.close().await.unwrap();
        }
        assert_eq!(states[0], states[1]);
    }
}

fn compare_lean(writes: &[WriteRecord], order: &[usize], db: &StoreDatabase) {
    use serde_json::json;
    let columns = ["id", "a", "b"];
    let rows: Vec<_> = writes
        .iter()
        .flat_map(|w| &w.parts)
        .flat_map(|p| &p.rows)
        .map(|r| r.row.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let id = |write| writes.iter().position(|w| w.header.position == write).unwrap();
    let row_id = |row: &coven_merge::RowId| rows.iter().position(|r| r == row).unwrap();
    let column_id = |column: &str| columns.iter().position(|c| *c == column).unwrap();
    let input_writes: Vec<_> = writes
        .iter()
        .enumerate()
        .map(|(i, w)| {
            let changes: Vec<_> = w
                .parts
                .iter()
                .flat_map(|p| &p.rows)
                .map(|row| {
                    let (kind, values) = match &row.change.operation {
                        Operation::Insert(c) => (0, c),
                        Operation::Update(c) => (1, c),
                        _ => panic!("setter"),
                    };
                    json!({"row": row_id(&row.row),"gen": row.change.generation,"kind": kind,
                "cols": values.keys().map(|c| column_id(c)).collect::<Vec<_>>()})
                })
                .collect();
            json!({"id": i, "ts": test_support::lean::stamp(w.header.timestamp).to_string(),
            "past": if i == 0 { vec![] } else { vec![0] }, "changes": changes})
        })
        .collect();
    let states = db.inspect_writer_schema(|writer, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(writer, schema);
        let store = coven_database_domains::merge::merge_store::MergeStore::new(writer, call, &app);
        rows.iter().map(|r| store.row(r).unwrap().state).collect::<Vec<_>>()
    });
    let input_rows: Vec<_> = states.iter().enumerate().map(|(i,state)| {
        // Each composite key supplies one reference, independent of its column count.
        let references: BTreeMap<_,_> = state.cells().values().flat_map(|c| &c.value.parents).collect();
        let references: Vec<_> = references.values().map(|p| json!({"parent": row_id(&p.row),
            "stale": states[row_id(&p.row)].generation() != p.generation})).collect();
        json!({"id":i,"present":state.present(),"refs":references,"check":false,"deleted":false,"claims":[],"rank":i})
    }).collect();
    let input =
        json!({"mode":"boolean","writes":input_writes,"order":order,"columns":3,"rows":input_rows});
    let runner = std::env::var_os("COVEN_MERGE_LEAN").expect("built mergeRunner");
    let actual = test_support::lean::run_lean(&runner, &input);
    let expected: Vec<_> = states
        .iter()
        .enumerate()
        .map(|(i, state)| {
            let mut cells: Vec<_> =
                state.cells().iter().map(|(c, v)| [column_id(c), id(v.write)]).collect();
            cells.sort();
            let mut lost: Vec<_> = state
                .lost()
                .iter()
                .map(|(k, v)| {
                    [column_id(&k.column), id(k.write), v.incarnation as usize, id(v.replaced_by)]
                })
                .collect();
            lost.sort();
            json!({"id":i,"gen":state.generation(),
            "gw":state.generations().iter().map(|(g,w)| [*g,id(*w) as u64]).collect::<Vec<_>>(),
            "cells":cells,"lost":lost,"removed":false,"rules":[]})
        })
        .collect();
    assert_eq!(actual, json!(expected));
}

/// How a forged update of a composite reference breaks its tuple.
#[derive(Clone, Copy, Debug)]
enum Broken {
    MissingColumn,
    ColumnsDisagreeOnTheParent,
    NoColumnNamesTheParent,
    NullNamesAParent,
}

/// The writes of one history of the reference, and a receiver holding the
/// first of them.
async fn received_first_write(null: bool) -> (TestStore, StoreDatabase, Vec<WriteRecord>) {
    static REFERENCE: MadeStores<1, Vec<WriteRecord>> = MadeStores::new();
    static NULL_REFERENCE: MadeStores<1, Vec<WriteRecord>> = MadeStores::new();
    let made = if null { &NULL_REFERENCE } else { &REFERENCE };
    let ([store], writes) = made
        .copy(&SequentialIds::new(), async |[receiver]| {
            let writes = history(null, false).await;
            let db = receiver.schema(tables(), SCHEMA).await.unwrap();
            db.receive(writes[0].clone().into()).await.unwrap();
            ([db], writes)
        })
        .await;
    let db = store.schema(tables(), SCHEMA).await.unwrap();
    (store, db, writes)
}

async fn a_broken_composite_reference_is_refused(null: bool, broken: Broken) {
    let (_store, db, writes) = received_first_write(null).await;
    let before = test_support::contents(&db);
    let mut write = writes[1].clone();
    let change = &mut write.parts[0].rows[0];
    let Operation::Update(columns) = &mut change.change.operation else { panic!("update") };
    let parent = coven_merge::Parent {
        row: coven_merge::RowId {
            table: "parents".into(),
            key: coven_format::key::encode_key(&[Value::Text("B".into()), Value::Integer(3)])
                .unwrap(),
            audience: Audience::Store,
        },
        generation: 1,
    };
    match broken {
        Broken::MissingColumn => {
            columns.remove("b");
            change.sources.setters.remove("b");
        }
        Broken::ColumnsDisagreeOnTheParent => {
            columns.get_mut("b").unwrap().parents.clear();
            if null {
                columns.get_mut("a").unwrap().parents = BTreeMap::from([(
                    coven_merge::ForeignKey::new(["a", "b"], "parents", ["a", "b"]),
                    parent.clone(),
                )]);
            }
        }
        Broken::NoColumnNamesTheParent => {
            columns.values_mut().for_each(|c| c.parents.clear());
            if null {
                columns.get_mut("b").unwrap().value = Value::Integer(3);
            }
        }
        Broken::NullNamesAParent => {
            columns.get_mut("b").unwrap().value = Value::Null;
            for value in columns.values_mut() {
                value.parents.insert(
                    coven_merge::ForeignKey::new(["a", "b"], "parents", ["a", "b"]),
                    parent.clone(),
                );
            }
        }
    }
    let result = db.receive(write.into()).await;
    assert!(matches!(result, Err(DbError::Snapshot(_))), "{result:?}");
    assert_eq!(test_support::contents(&db), before);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_broken_composite_reference_is_refused;
    a_composite_reference_missing_a_column_is_refused(false, Broken::MissingColumn);
    a_composite_reference_whose_columns_disagree_on_its_parent_is_refused(false, Broken::ColumnsDisagreeOnTheParent);
    a_composite_reference_naming_no_parent_is_refused(false, Broken::NoColumnNamesTheParent);
    a_composite_reference_with_a_null_naming_a_parent_is_refused(false, Broken::NullNamesAParent);
    a_change_to_a_null_composite_reference_missing_a_column_is_refused(true, Broken::MissingColumn);
    a_change_to_a_null_composite_reference_whose_columns_disagree_on_its_parent_is_refused(true, Broken::ColumnsDisagreeOnTheParent);
    a_change_to_a_null_composite_reference_naming_no_parent_is_refused(true, Broken::NoColumnNamesTheParent);
    a_change_to_a_null_composite_reference_with_a_null_naming_a_parent_is_refused(true, Broken::NullNamesAParent);
}

#[tokio::test]
async fn overlapping_composite_references_capture_the_connected_columns() {
    let fixture = TestStore::new();
    let schema = "CREATE TABLE parents(a TEXT NOT NULL,b INT NOT NULL,PRIMARY KEY(a,b)); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,a TEXT,b INT,c TEXT,FOREIGN KEY(a,b) REFERENCES parents(a,b),FOREIGN KEY(c,b) REFERENCES parents(a,b))";
    let db = fixture.schema(tables(), schema).await.unwrap();
    sql(
        &db,
        "INSERT INTO parents VALUES('A',3),('B',3); INSERT INTO children VALUES('child','A',3,'A')",
    )
    .await
    .unwrap();
    sql(&db, "UPDATE children SET a='B'").await.unwrap();
    let write = records(&db).pop().unwrap();
    let change = &write.parts[0].rows[0];
    let Operation::Update(columns) = &change.change.operation else { panic!("update") };
    assert_eq!(columns.keys().map(String::as_str).collect::<Vec<_>>(), ["a", "b", "c"]);
    assert!(change.old.is_empty());
    assert_eq!(columns["b"].parents.len(), 2);
    db.close().await.unwrap();
}

#[tokio::test]
async fn snapshots_require_one_setter_for_a_composite_reference() {
    use coven_database::test_support::snapshots::{decode, frames, id, load_one};
    use coven_format::snapshot::{SnapshotEncoder, SnapshotRecord};
    let sa = TestStore::new();
    let sb = TestStore::new();
    let a = sa.schema(tables(), SCHEMA).await.unwrap();
    let b = sb.schema(tables(), SCHEMA).await.unwrap();
    sql(&a, "INSERT INTO children VALUES('child',NULL,NULL)").await.unwrap();
    sql(&a, "UPDATE children SET a='A'").await.unwrap();
    let writes = records(&a);
    let oracle = coven_merge::History::new(
        writes.iter().map(|record| test_support::lean::merge_write(record, &writes)),
    )
    .unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    let (header, mut rows) = decode(&snapshot);
    for row in &mut rows {
        if let SnapshotRecord::Merge(merged) = row {
            let state = &merged.state;
            let mut cells = state.cells().clone();
            cells.get_mut("b").unwrap().write = writes[0].header.position;
            merged.state = coven_merge::RowState::from_parts(
                state.row().clone(),
                state.generations().clone(),
                cells,
                state.lost().clone(),
                &oracle,
            )
            .unwrap();
        }
    }
    let (mut encoder, mut bytes) = SnapshotEncoder::start(header).unwrap();
    for row in rows {
        bytes.extend(encoder.record(row).unwrap());
    }
    bytes.extend(encoder.finish().unwrap());
    let before = test_support::contents(&b);
    let result = load_one(&b, id(Audience::Store), snapshot.prefix, Cursor::new(bytes)).await;
    assert!(matches!(result, Err(DbError::Snapshot(_))), "{result:?}");
    assert_eq!(test_support::contents(&b), before);
    test_support::snapshots::assert_loaded_losses(&a, &b).await;
    a.close().await.unwrap();
    b.close().await.unwrap();
}
