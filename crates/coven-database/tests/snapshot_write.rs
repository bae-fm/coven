//! Writing a snapshot of a store's rows, history and losses, and loading it elsewhere.
use coven_database::test_support;
use coven_database::test_support::boundary::version_two;
use coven_database::test_support::records;
use coven_database::test_support::snapshots::*;
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, notes, sql, NOTES};
use coven_database::test_utils::TestAuthorship;
use coven_database::StoreDatabase;
use coven_database_base::{DbError, SnapshotError};
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::snapshots::snapshot_write::*;
use coven_format::sealed_snapshot::SnapshotObjectPrefix;
use coven_format::sequence::Purpose;
use coven_format::snapshot::section;
use coven_format::snapshot::SnapshotRecord;
use coven_format::value::Value;
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::id_source::{CircleId, SequentialIds};
use coven_merge::Audience;
use coven_merge::Timestamp;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn a_snapshot_round_trips_rows_history_and_excluded_changes() {
    let ids = SequentialIds::new();
    let source_store = TestStore::with_ids(&ids);
    let receiver_store = TestStore::with_ids(&ids);
    let source = source_store.schema(notes(), NOTES).await.unwrap();
    let receiver = version_two(&receiver_store, true).await;
    sql(
        &source,
        "INSERT INTO notes VALUES('n','first','body'); INSERT INTO local_rows VALUES('private')",
    )
    .await
    .unwrap();
    sql(&source, "UPDATE notes SET title='second'").await.unwrap();
    sql(&source, "DELETE FROM notes").await.unwrap();
    sql(&source, "INSERT INTO notes VALUES('n','third','again')").await.unwrap();
    let writes = records(&source);
    for write in &writes {
        receiver.receive(write.clone().into()).await.unwrap();
    }
    sql(&source, "UPDATE notes SET title='excluded'").await.unwrap();
    let excluded = records(&source).pop().unwrap();
    receiver.exclude_later_writes(2).await;
    receiver.receive(excluded.clone().into()).await.unwrap();
    let (header, snapshot) = decode(&frames(&receiver, Audience::Store).await);
    assert_eq!(header.schema_version, 2);
    assert_eq!(header.covers, 7);
    // The migration marker has no changes; five original changes retain
    // verdicts, each of its own write, so each follows its part's record.
    assert_eq!(&header.counts[..5], &[6, 3, 1, 1, 10]);
    let verdicts: Vec<_> = snapshot
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Authored(coven_format::snapshot_rows::AuthoredRecord::Change(
                authored,
            )) => Some(authored.verdict.clone()),
            _ => None,
        })
        .collect();
    use coven_format::snapshot_rows::ChangeVerdict;
    assert_eq!(
        verdicts,
        [
            ChangeVerdict::Applied,
            ChangeVerdict::Applied,
            ChangeVerdict::Applied,
            ChangeVerdict::Applied,
            ChangeVerdict::Excluded(2),
        ]
    );
    let merged = snapshot
        .iter()
        .find_map(|record| match record {
            SnapshotRecord::Merge(row) => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(merged.state.row().table, "notes");
    assert_eq!(merged.state.cells()["title"].value.value, Value::Text("third".into()));
    assert_eq!(merged.state.generations().len(), 3);
    assert_eq!(merged.state.cells()["title"].write, writes[3].header.position);
    let lost = snapshot
        .iter()
        .find_map(|record| match record {
            SnapshotRecord::Loss(loss) => Some(loss),
            _ => None,
        })
        .unwrap();
    assert_eq!(lost.row, excluded.parts[0].rows[0].row);
    let coven_format::loss::LossValues::Row(cells) = &lost.values else { panic!("row loss") };
    assert_eq!(cells["title"].write, excluded.header.position);
    assert_eq!(cells["title"].value.value, Value::Text("excluded".into()));
    assert_eq!(count(&source, "_coven_uploads"), 5);
    // The receiver queues only its own migration marker.
    assert_eq!(count(&receiver, "_coven_uploads"), 1);
    let target_store = TestStore::with_ids(&ids);
    let target = version_two(&target_store, true).await;
    consume_marker(&receiver, &target).await;
    assert_raised_losses(&receiver, &target).await;
    target.close().await.unwrap();
    source.close().await.unwrap();
    receiver.close().await.unwrap();
}

/// How many times `needle` is in `bytes`.
fn occurrences(bytes: &[u8], needle: &[u8]) -> usize {
    bytes.windows(needle.len()).filter(|window| *window == needle).count()
}

/// A row's values are its merge row's: the kept record of the change that
/// wrote a value that is no reference holds only its digest, and nothing else
/// in the snapshot holds it again (D7.1, D7.3).
#[tokio::test]
async fn a_snapshot_holds_a_rows_value_in_its_merge_row_alone() {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    sql(&database, "INSERT INTO notes VALUES('note','a title no other record holds','')")
        .await
        .unwrap();
    let snapshot = frames(&database, Audience::Store).await.concat();
    assert_eq!(occurrences(&snapshot, b"a title no other record holds"), 1);
    database.close().await.unwrap();
}

#[tokio::test]
async fn a_snapshot_leaves_out_this_devices_unsent_writes() {
    let ids = SequentialIds::new();
    let sender_store = TestStore::with_ids(&ids);
    let device_store = TestStore::with_ids(&ids);
    let sender = sender_store.schema(notes(), NOTES).await.unwrap();
    let device = device_store.schema(notes(), NOTES).await.unwrap();
    sql(&sender, "INSERT INTO notes VALUES('applied','from the sender','')").await.unwrap();
    for record in records(&sender) {
        device.receive(record.into()).await.unwrap();
    }
    sql(&device, "INSERT INTO notes VALUES('unsent','written here','')").await.unwrap();
    assert_eq!(count(&device, "_coven_uploads"), 1);
    let (header, snapshot) = decode(&capture(&device, id(Audience::Store)).await);
    assert_eq!(header.covers, 1);
    let rows: Vec<_> = snapshot
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Merge(row) => Some(row.state.cells()["title"].value.value.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(rows, [Value::Text("from the sender".into())]);
    let writes: Vec<_> = snapshot
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Write(write) => Some(write.id),
            _ => None,
        })
        .collect();
    assert_eq!(writes, [records(&sender)[0].header.position]);
    sender.close().await.unwrap();
    device.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_frames_keep_one_committed_state_while_the_writer_commits() {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    sql(&database, "INSERT INTO notes VALUES('n','before','body')").await.unwrap();
    let before = decode(&frames(&database, Audience::Store).await);
    let (started, observed) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let output = Arc::new(Mutex::new(Vec::new()));
    let produced = output.clone();
    let metadata = Arc::new(Mutex::new(None));
    let metadata_output = metadata.clone();
    let clone = database.clone();
    let snapshot = tokio::spawn(async move {
        clone
            .write_snapshot(
                id(Audience::Store),
                move |header| {
                    *metadata_output.lock().unwrap() = Some(prefix(header));
                    started.send(()).unwrap();
                    wait.recv_timeout(HANG_GUARD).unwrap();
                    Ok(())
                },
                move |frame| {
                    produced.lock().unwrap().push(frame);
                    Ok::<_, std::convert::Infallible>(())
                },
            )
            .await
            .unwrap();
    });
    tokio::time::timeout(HANG_GUARD, observed).await.unwrap().unwrap();
    tokio::time::timeout(
        HANG_GUARD,
        sql(
            &database,
            "UPDATE notes SET title='after'; INSERT INTO notes VALUES('other','new','')",
        ),
    )
    .await
    .unwrap()
    .unwrap();
    release.send(()).unwrap();
    snapshot.await.unwrap();
    let during = decode(&SnapshotFrames {
        prefix: metadata.lock().unwrap().take().unwrap(),
        frames: output.lock().unwrap().clone(),
    });
    assert_eq!(during, before);
    let after = decode(&frames(&database, Audience::Store).await);
    assert_ne!(after, before);
    assert_eq!(after.0.counts[section::MERGE], 2);
    database.close().await.unwrap();
}

#[tokio::test]
async fn circle_snapshot_has_only_its_rows_and_reference_metadata() {
    let store = TestStore::new();
    let database = store.schema(vec![
        SyncedTable::new("roots", RowIdentity::SharedKey),
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
    ], "CREATE TABLE roots(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,root TEXT REFERENCES roots(id)); CREATE INDEX note_root ON notes(root)").await.unwrap();
    for circle in ["00000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-00000000000b"] {
        store.join_circle(&database, CircleId(uuid::Uuid::parse_str(circle).unwrap()));
    }
    sql(&database, "INSERT INTO roots VALUES('root'); INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','00000000-0000-4000-8000-00000000000a','root'),('00000000-0000-4000-8000-000000000002','00000000-0000-4000-8000-00000000000b','root')").await.unwrap();
    let circle = Audience::Circle(CircleId(
        uuid::Uuid::parse_str("00000000-0000-4000-8000-00000000000a").unwrap(),
    ));
    let (header, snapshot) = decode(&frames(&database, circle.clone()).await);
    assert_eq!(header.counts[section::MERGE], 1);
    for record in snapshot {
        match record {
            SnapshotRecord::Merge(row) => {
                assert_eq!(row.state.row().audience, circle);
                assert_eq!(row.state.row().table, "notes");
                assert_eq!(
                    row.state.cells()["root"].value.parents.values().next().unwrap().row.audience,
                    Audience::Store
                );
            }
            SnapshotRecord::Column(column) => assert_eq!(column.table, "notes"),
            SnapshotRecord::Write(_) | SnapshotRecord::Claim(_) => {}
            SnapshotRecord::Authored(coven_format::snapshot_rows::AuthoredRecord::Part(_)) => {}
            SnapshotRecord::Authored(coven_format::snapshot_rows::AuthoredRecord::Change(
                authored,
            )) => assert_eq!(authored.record.row().audience, circle),
            SnapshotRecord::Creation(creation) => assert_eq!(creation.row.audience, circle),
            other => panic!("unexpected record {other:?}"),
        }
    }
    database.close().await.unwrap();
}

/// A consumer's own refusal, which carries no bug.
#[derive(Debug, PartialEq)]
struct Refused(&'static str);

impl coven_foundation::task::CarriesBug for Refused {
    fn bug(&self) -> Option<&coven_foundation::task::Bug> {
        None
    }
}

#[tokio::test]
async fn output_errors_and_panics_release_the_reader_transaction() {
    let store = TestStore::new();
    let database = store.schema(notes(), NOTES).await.unwrap();
    let refused_prefix = database
        .write_snapshot(
            id(Audience::Store),
            |_| Err(Refused("prefix refused")),
            |_| -> Result<(), Refused> { panic!("no frames after prefix failure") },
        )
        .await;
    assert!(matches!(refused_prefix, Err(SnapshotWriteError::Output(Refused("prefix refused")))));
    let result = database
        .write_snapshot(id(Audience::Store), |_| Ok(()), |_| Err(Refused("consumer refused")))
        .await;
    assert!(matches!(result, Err(SnapshotWriteError::Output(Refused("consumer refused")))));
    let panicked = database
        .write_snapshot(
            id(Audience::Store),
            |_| Ok(()),
            |_| -> Result<(), Refused> { panic!("consumer panic") },
        )
        .await;
    assert!(
        matches!(&panicked, Err(SnapshotWriteError::Database(DbError::Bug(bug))) if bug.message == "consumer panic"),
        "{panicked:?}"
    );
    sql(&database, "INSERT INTO notes VALUES('n','still open','')").await.unwrap();
    assert_eq!(decode(&frames(&database, Audience::Store).await).0.counts[section::MERGE], 1);
    database.close().await.unwrap();
}

#[tokio::test]
async fn a_migration_deletes_removed_rows_and_snapshots_their_losses() {
    const UNIQUE_NOTES: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL UNIQUE,body TEXT NOT NULL DEFAULT '')";
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let c_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), UNIQUE_NOTES).await.unwrap();
    let b = b_store.schema(notes(), UNIQUE_NOTES).await.unwrap();
    let c = c_store.schema(notes(), UNIQUE_NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('a','same','winner')").await.unwrap();
    a.receive(records(&a)[0].clone().into()).await.unwrap();
    sql(&b, "INSERT INTO notes VALUES('b','same','removed')").await.unwrap();
    let inserted = records(&b)[0].clone();
    sql(&c, "INSERT INTO notes VALUES('b','same','removed')").await.unwrap();
    sql(&b, "UPDATE notes SET body='b edit'").await.unwrap();
    sql(&c, "UPDATE notes SET body='c edit'").await.unwrap();
    for write in [inserted, records(&c)[0].clone(), records(&b)[1].clone(), records(&c)[1].clone()]
    {
        a.receive(write.into()).await.unwrap();
    }
    let losses = a.lost_values().await.unwrap();
    assert!(losses
        .iter()
        .any(|loss| matches!(loss.replaced_by, coven_database_base::Replacement::Write(_))));
    assert_eq!(
        losses
            .iter()
            .filter(|loss| matches!(loss.replaced_by, coven_database_base::Replacement::Rules(_)))
            .count(),
        1
    );
    a.close().await.unwrap();
    let a = a_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "unique notes", UNIQUE_NOTES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "rename body",
                    "ALTER TABLE notes RENAME COLUMN body TO content",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    // The migration deletes the losing row at its generation: its removed-row
    // loss becomes one frozen loss with the old names. The migration write had
    // read the concurrent cell, so its delete acknowledges that loss (§18.7).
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
    let (header, snapshot) = decode(&frames(&a, Audience::Store).await);
    assert_eq!(header.schema_version, 2);
    assert_eq!(header.counts[section::MERGE], 2, "the deleted row keeps its merge record");
    assert_eq!(header.counts[section::LOSS], 1);
    let retained: Vec<_> = snapshot
        .into_iter()
        .filter_map(|record| match record {
            SnapshotRecord::Loss(loss) => Some(loss),
            _ => None,
        })
        .collect();
    assert_eq!(retained.len(), 1);
    assert_eq!(
        coven_format::key::decode_key(&retained[0].row.key).unwrap(),
        [Value::Text("b".into())]
    );
    assert!(
        matches!(&retained[0].values, coven_format::loss::LossValues::Row(cells) if cells.contains_key("body") && !cells.contains_key("content"))
    );
    // Retired history also survives a new incarnation with the same identity.
    sql(&a, "INSERT INTO notes VALUES('b','different','new incarnation')").await.unwrap();
    let d_store = TestStore::with_ids(&ids);
    let d = d_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "unique notes", UNIQUE_NOTES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "rename body",
                    "ALTER TABLE notes RENAME COLUMN body TO content",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    // The empty device also authored its schema migration. Compare snapshots
    // only after both devices have consumed the same writes.
    for write in records(&d) {
        a.receive(write.into()).await.unwrap();
    }
    for _ in 0..2 {
        assert_raised_losses(&a, &d).await;
    }
    let cells: Vec<_> = a
        .lost_values()
        .await
        .unwrap()
        .into_iter()
        .filter(|loss| matches!(loss.lost, coven_database_base::Lost::Cell(_)))
        .collect();
    a.dismiss_lost_values(&cells).await.unwrap();
    assert_raised_losses(&a, &d).await;
    assert_eq!(decode(&frames(&d, Audience::Store).await).0.counts[section::LOSS], 1);
    a.dismiss_lost_values(&a.lost_values().await.unwrap()).await.unwrap();
    assert_raised_losses(&a, &d).await;
    assert_eq!(decode(&frames(&d, Audience::Store).await).0.counts[section::LOSS], 0);
    assert_eq!(count(&d, "notes"), 2);
    for database in [a, b, c, d] {
        database.close().await.unwrap();
    }
}

#[tokio::test]
async fn snapshots_keep_the_written_reference_when_the_app_reads_null() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let migrations = || {
        vec![coven_database_transactions::Migration::addition_with(1, "references", move |sql| {
            sql.execute_batch("CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL)")?;
            Ok(())
        })]
    };
    let tables = || {
        ["parents", "children"]
            .into_iter()
            .map(|name| SyncedTable::new(name, RowIdentity::SharedKey))
            .collect()
    };
    let a = a_store.builder(tables(), migrations()).open().await.unwrap();
    let b = b_store.builder(tables(), migrations()).open().await.unwrap();
    sql(&a, "INSERT INTO parents VALUES('parent')").await.unwrap();
    b.receive(records(&a).remove(0).into()).await.unwrap();
    sql(&b, "INSERT INTO children VALUES('child','parent')").await.unwrap();
    sql(&a, "DELETE FROM parents WHERE id='parent'").await.unwrap();
    b.receive(records(&a).remove(1).into()).await.unwrap();
    let displayed: Option<String> = b
        .read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT parent FROM children", [], |r| r.get(0))?)
        })
        .await
        .unwrap();
    assert_eq!(displayed, None);
    let (_, snapshot) = decode(&frames(&b, Audience::Store).await);
    let mut references = Vec::new();
    for record in snapshot {
        match record {
            SnapshotRecord::Merge(row) if row.state.row().table == "children" => {
                references.push(row.state.cells()["parent"].value.clone())
            }
            _ => {}
        }
    }
    assert_eq!(references.len(), 1);
    for written in references {
        assert_eq!(written.value, Value::Text("parent".into()));
        assert_eq!(written.parents.values().next().unwrap().generation, 1);
    }
    for database in [a, b] {
        database.close().await.unwrap();
    }
}

/// Compare snapshots after both devices have consumed the target's marker.
async fn consume_marker(source: &StoreDatabase, target: &StoreDatabase) {
    for write in records(target) {
        source.receive(write.into()).await.unwrap();
    }
}

async fn an_excluded_snapshot_keeps_only_undismissed_cells_and_rows(
    operation: &str,
    lost_dismissal: bool,
) {
    use coven_format::dismissal::Dismissal;
    let ids = SequentialIds::new();
    let source_store = TestStore::with_ids(&ids);
    let receiver_store = TestStore::with_ids(&ids);
    let source = source_store.schema(notes(), NOTES).await.unwrap();
    let receiver = version_two(&receiver_store, operation != "insert").await;
    sql(&source, "INSERT INTO notes VALUES('a','excluded','body'),('b','excluded too','body')")
        .await
        .unwrap();
    if operation != "insert" {
        receiver.receive(records(&source)[0].clone().into()).await.unwrap();
        sql(
            &source,
            if operation == "update" {
                "UPDATE notes SET title='changed',body='changed body'"
            } else {
                "DELETE FROM notes"
            },
        )
        .await
        .unwrap();
    }
    let excluded = records(&source).pop().unwrap();
    receiver.exclude_later_writes(2).await;
    receiver.receive(excluded.clone().into()).await.unwrap();
    sql(&source, "INSERT INTO notes VALUES('next','later','')").await.unwrap();
    let mut dismissal = records(&source).pop().unwrap();
    dismissal.parts[0].rows.clear();
    dismissal.parts[0].dismissals = vec![Dismissal {
        row: excluded.parts[0].rows[0].row.clone(),
        target: coven_format::dismissal::DismissalTarget::Cell("title".into()),
        write: excluded.header.position,
    }];
    // An old-schema dismissal is excluded too; a migrated one applies.
    if !lost_dismissal {
        dismissal.header.schema_version = 2;
    }
    receiver.receive(dismissal.into()).await.unwrap();
    let (header, snapshot) = decode(&frames(&receiver, Audience::Store).await);
    assert_eq!(header.counts[section::LOSS], 2);
    let rows: Vec<_> = snapshot
        .into_iter()
        .filter_map(|r| match r {
            SnapshotRecord::Loss(loss) => Some(loss),
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 2);
    let coven_format::loss::LossValues::Row(cells) = &rows[0].values else { panic!("row loss") };
    assert_eq!(
        cells.keys().map(String::as_str).collect::<Vec<_>>(),
        if operation == "update" { vec!["body"] } else { vec!["body", "id"] }
    );
    assert!(cells.values().all(|cell| cell.write == excluded.header.position));
    assert_eq!(rows[1].row, excluded.parts[0].rows[1].row);
    let target_store = TestStore::with_ids(&ids);
    let target = version_two(&target_store, operation != "insert").await;
    consume_marker(&receiver, &target).await;
    assert_raised_losses(&receiver, &target).await;
    receiver.dismiss_lost_values(&receiver.lost_values().await.unwrap()).await.unwrap();
    let (header, snapshot) = decode(&frames(&receiver, Audience::Store).await);
    assert_eq!(header.counts[section::LOSS], 0);
    assert!(!snapshot.iter().any(|record| matches!(record, SnapshotRecord::Loss(_))));
    assert_raised_losses(&receiver, &target).await;
    target.close().await.unwrap();
    source.close().await.unwrap();
    receiver.close().await.unwrap();
}

// One test for each operation of the excluded write and for whether the
// dismissal is of the old schema, so they run in parallel.
coven_foundation::test_cases! {
    tokio::test;
    an_excluded_snapshot_keeps_only_undismissed_cells_and_rows;
    excluded_snapshots_of_an_insert_with_a_migrated_dismissal_keep_only_undismissed_cells_and_rows("insert", false);
    excluded_snapshots_of_an_insert_with_an_old_schema_dismissal_keep_only_undismissed_cells_and_rows("insert", true);
    excluded_snapshots_of_an_update_with_a_migrated_dismissal_keep_only_undismissed_cells_and_rows("update", false);
    excluded_snapshots_of_an_update_with_an_old_schema_dismissal_keep_only_undismissed_cells_and_rows("update", true);
    excluded_snapshots_of_an_delete_with_a_migrated_dismissal_keep_only_undismissed_cells_and_rows("delete", false);
    excluded_snapshots_of_an_delete_with_an_old_schema_dismissal_keep_only_undismissed_cells_and_rows("delete", true);
}

#[tokio::test]
async fn excluded_deletions_without_old_values_keep_distinct_write_identities() {
    use coven_format::loss::{LossCause, LossValues};
    let ids = SequentialIds::new();
    let source_store = TestStore::with_ids(&ids);
    let receiver_store = TestStore::with_ids(&ids);
    let target_store = TestStore::with_ids(&ids);
    let source = source_store.schema(notes(), NOTES).await.unwrap();
    let receiver = version_two(&receiver_store, true).await;
    let target = version_two(&target_store, true).await;
    sql(&source, "INSERT INTO notes VALUES('n','value','body')").await.unwrap();
    receiver.receive(records(&source)[0].clone().into()).await.unwrap();
    sql(&source, "DELETE FROM notes").await.unwrap();
    let mut deletion = records(&source).pop().unwrap();
    deletion.parts[0].rows[0].old.clear();
    receiver.exclude_later_writes(2).await;
    receiver.receive(deletion.clone().into()).await.unwrap();
    let first = deletion.header.position;
    // Excluded writes do not run merge: another deletion at the same generation
    // remains a distinct loss even when neither carries an old cell value.
    deletion.header.position.number += 1;
    deletion.header.timestamp = Timestamp::new(
        deletion.header.timestamp.milliseconds() + 1,
        0,
        deletion.header.position.device,
    )
    .unwrap();
    receiver.receive(deletion.clone().into()).await.unwrap();
    let (header, snapshot) = decode(&frames(&receiver, Audience::Store).await);
    assert_eq!(header.counts[section::LOSS], 2);
    let writes: Vec<_> = snapshot
        .into_iter()
        .filter_map(|record| match record {
            SnapshotRecord::Loss(loss) => {
                assert_eq!(loss.values, LossValues::Row(BTreeMap::new()));
                let LossCause::Excluded { write, .. } = loss.cause else { panic!("excluded loss") };
                Some(write)
            }
            _ => None,
        })
        .collect();
    assert_eq!(writes, [first, deletion.header.position]);
    consume_marker(&receiver, &target).await;
    assert_raised_losses(&receiver, &target).await;
    for database in [source, receiver, target] {
        database.close().await.unwrap();
    }
}

/// The tracks of album x's releases.
const ALBUM_X: &str =
    "SELECT t.title FROM tracks t JOIN releases r ON t.release = r.id WHERE r.album = 'x' ORDER BY t.id";

const SYNCED_MUSIC: &str =
    "CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, album TEXT, year INTEGER);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, release TEXT, position INTEGER, title TEXT)";

/// sqlive judges another device's snapshot, loaded while a joined query is
/// open, as it judges a write: by lookups in the loading transaction. A changed
/// track of album y leaves the query alone; a changed track of album x, a
/// track moved onto album x's release, and a release moved onto album x
/// each run it again, and the run reads what a one-shot read does.
#[tokio::test]
async fn a_loaded_snapshot_reruns_a_joined_query_by_the_rows_it_changes() {
    use coven_merge::Audience;
    let ids = coven_foundation::id_source::SequentialIds::new();
    let tables = || {
        vec![
            coven_database_base::SyncedTable::new(
                "releases",
                coven_database_base::RowIdentity::SharedKey,
            ),
            coven_database_base::SyncedTable::new(
                "tracks",
                coven_database_base::RowIdentity::SharedKey,
            ),
        ]
    };
    let (laptop, phone) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let ana = laptop.schema(tables(), SYNCED_MUSIC).await.unwrap();
    let ben = phone.schema(tables(), SYNCED_MUSIC).await.unwrap();
    let mut query: coven_database_base::LiveQuery<_, DbError> =
        ben.subscribe(coven_database::test_utils::LiveSql::of(ALBUM_X, |r| r.get::<_, String>(0)));
    assert!(test_support::next(&mut query).await.is_empty());
    for (change, reruns) in [
        ("INSERT INTO releases VALUES ('r1','x',2001),('r2','y',2002); INSERT INTO tracks VALUES ('t1','r1',1,'one'),('t2','r2',1,'two'),('t3','r2',2,'three')", true),
        ("UPDATE tracks SET title = 'deux' WHERE id = 't2'", false),
        ("UPDATE tracks SET title = 'uno' WHERE id = 't1'", true),
        ("UPDATE tracks SET release = 'r1' WHERE id = 't2'", true),
        ("UPDATE tracks SET title = 'trois' WHERE id = 't3'", false),
        ("UPDATE releases SET album = 'x' WHERE id = 'r2'", true),
    ] {
        test_support::sql(&ana, change).await.unwrap();
        let snapshot = frames(&ana, Audience::Store).await;
        load_one(
            &ben,
            id(Audience::Store),
            snapshot.prefix.clone(),
            std::io::Cursor::new(snapshot.concat()),
        )
        .await
        .unwrap();
        if reruns {
            let rows = test_support::next(&mut query).await;
            let fresh = ben
                .read(|sql| Ok::<_, DbError>(sql.query(ALBUM_X, [], |r| r.get::<_, String>(0))?))
                .await
                .unwrap();
            assert_eq!(rows, fresh, "after {change}");
        } else {
            assert!(!query.is_marked_for_rerun(), "after {change}");
        }
    }
    let rows = ben
        .read(|sql| Ok::<_, DbError>(sql.query(ALBUM_X, [], |r| r.get::<_, String>(0))?))
        .await
        .unwrap();
    assert_eq!(rows, ["uno", "deux", "trois"]);
    drop(query);
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
}

/// A device that migrated the store and hasn't raised it holds stops that no
/// slot has given. A snapshot with one is refused unless a raise names it
/// (§18.5).
#[tokio::test]
async fn a_stop_that_waits_for_a_raise_is_refused_outside_the_raises_snapshot() {
    let ids = SequentialIds::new();
    let (store, other) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let source = store.schema(notes(), NOTES).await.unwrap();
    sql(&source, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    source.close().await.unwrap();
    let migrated = version_two(&store, false).await;
    let snapshot = frames(&migrated, Audience::Store).await;
    let target = version_two(&other, false).await;
    let (expected, prefix, input) = snapshot.input();
    let refused = load_one(&target, expected, prefix, input).await;
    assert!(
        matches!(
            refused,
            Err(DbError::Snapshot(SnapshotError::Inconsistent(
                "a snapshot no raise made has a stop with no slot"
            )))
        ),
        "{refused:?}"
    );
    load_raised(&target, &snapshot).await;
    for database in [migrated, target] {
        database.close().await.unwrap();
    }
}

/// Reading the files that a snapshot names accepts a stop that waits for a
/// raise when the snapshot is a raise's, before the raise lands, and refuses it
/// in any other published snapshot.
async fn file_reading_accepts_a_waiting_stop(purpose: Purpose, accepted: bool) {
    let ids = SequentialIds::new();
    let (store, other) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let source = store.schema(notes(), NOTES).await.unwrap();
    sql(&source, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    source.close().await.unwrap();
    let migrated = version_two(&store, false).await;
    let snapshot = frames(&migrated, Audience::Store).await;
    let target = version_two(&other, false).await;
    let (expected, prefix, input) = snapshot.input();
    let prefix = SnapshotObjectPrefix { purpose, ..prefix };
    let read = validate_one(&target, expected, prefix, input, Arc::new(TestAuthorship)).await;
    if accepted {
        assert!(read.unwrap().is_empty());
    } else {
        let Err(DbError::Snapshot(SnapshotError::Body { error, .. })) = read else {
            panic!("{read:?}");
        };
        assert!(
            matches!(
                *error,
                DbError::Snapshot(SnapshotError::Inconsistent(
                    "a snapshot no raise made has a stop with no slot"
                ))
            ),
            "{error:?}"
        );
    }
    for database in [migrated, target] {
        database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    file_reading_accepts_a_waiting_stop;
    the_files_of_a_raises_snapshot_are_read_before_the_raise_lands(Purpose::Raise(2), true);
    the_files_of_an_ordinary_snapshot_with_a_waiting_stop_are_not_read(Purpose::Ordinary, false);
    the_files_of_a_resets_snapshot_with_a_waiting_stop_are_not_read(Purpose::Reset, false);
}
