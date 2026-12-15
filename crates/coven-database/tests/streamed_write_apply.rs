//! A streamed write applies atomically, refuses what its schema and authenticator refuse, and keeps the writer usable.
use coven_database::test_support;
use coven_database::test_support::downloads::*;
use coven_database::test_support::records;
use coven_database::test_support::snapshots::stream;
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, sql, NOTES};
use coven_database_base::download::*;
use coven_database_base::DbError;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::write::WritePart;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::CircleId;
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use coven_merge::{ColumnValue, Operation};
use std::collections::BTreeMap;

async fn rejects_schema_violation(
    record: WriteRecord,
    tables: Vec<SyncedTable>,
    schema: &'static str,
) {
    let mut accepted = Vec::new();
    for streamed in [false, true] {
        let store = TestStore::new();
        let db = store.schema(tables.clone(), schema).await.unwrap();
        let before = test_support::data(&db, Audience::Store);
        let result = if streamed {
            db.receive_stream(stream(&record), || Ok(())).await
        } else {
            db.receive(record.clone().into()).await
        };
        match result {
            Ok(outcome) => accepted.push((streamed, outcome)),
            Err(DbError::Snapshot(_)) => {
                assert_eq!(count(&db, "_coven_writes"), 0);
                assert_eq!(db.applied_slot().await.unwrap(), 0);
                assert_eq!(count(&db, "_coven_rows"), 0);
                assert_eq!(test_support::data(&db, Audience::Store), before);
            }
            Err(error) => panic!("expected schema validation failure: {error:?}"),
        }
        db.close().await.unwrap();
    }
    assert!(accepted.is_empty(), "invalid writes accepted (streamed, outcome): {accepted:?}");
}
#[tokio::test]
async fn downloads_refuse_non_uuid_independent_keys() {
    let store = TestStore::new();
    let source = open(&store).await;
    sql(&source, "INSERT INTO notes VALUES('not-a-uuid','title','body')").await.unwrap();
    let record = records(&source).pop().unwrap();
    source.close().await.unwrap();
    rejects_schema_violation(
        record,
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid)],
        NOTES,
    )
    .await;
}
#[tokio::test]
async fn downloads_refuse_a_descendant_in_another_audience_than_its_parent() {
    let store = TestStore::new();
    let source = circle_db(&store).await;
    sql(&source, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store','title'); INSERT INTO children VALUES('00000000-0000-4000-8000-000000000002','00000000-0000-4000-8000-000000000001')").await.unwrap();
    let mut record = records(&source).pop().unwrap();
    let index = record.parts[0].rows.iter().position(|row| row.row.table == "children").unwrap();
    let mut child = record.parts[0].rows.remove(index);
    let audience = Audience::Circle(CircleId(uuid::Uuid::from_u128(10)));
    child.row.audience = audience.clone();
    record.parts.push(WritePart {
        audience,
        rows: vec![child],
        executions: Vec::new(),
        dismissals: Vec::new(),
    });
    source.close().await.unwrap();
    rejects_schema_violation(record, circle_tables(), CIRCLE_SCHEMA).await;
}
/// A received insert supplies its audience cell, and a descendant's its
/// reference cell; one lacking either is refused with nothing applied,
/// plain and streamed. An update may leave both out (§15.1).
#[tokio::test]
async fn a_received_insert_without_its_audience_or_reference_cell_is_refused_and_an_update_may_leave_them_out(
) {
    let store = TestStore::new();
    let source = circle_db(&store).await;
    sql(&source, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store','title'); INSERT INTO children VALUES('00000000-0000-4000-8000-000000000002','00000000-0000-4000-8000-000000000001')").await.unwrap();
    sql(&source, "UPDATE notes SET title='changed'").await.unwrap();
    let writes = records(&source);
    source.close().await.unwrap();
    for (table, column) in [("notes", "audience"), ("children", "note")] {
        let mut record = writes[0].clone();
        let row = record.parts[0].rows.iter_mut().find(|row| row.row.table == table).unwrap();
        let Operation::Insert(columns) = &mut row.change.operation else { panic!("an insert") };
        assert!(columns.remove(column).is_some(), "{table} supplies {column}");
        row.sources.setters.remove(column);
        rejects_schema_violation(record, circle_tables(), CIRCLE_SCHEMA).await;
    }
    let Operation::Update(columns) = &writes[1].parts[0].rows[0].change.operation else {
        panic!("an update")
    };
    assert!(!columns.contains_key("audience") && !columns.contains_key("note"));
    for streamed in [false, true] {
        let receiver = TestStore::new();
        let db = receiver.schema(circle_tables(), CIRCLE_SCHEMA).await.unwrap();
        db.receive(writes[0].clone().into()).await.unwrap();
        if streamed {
            db.receive_stream(stream(&writes[1]), || Ok(())).await.unwrap();
        } else {
            db.receive(writes[1].clone().into()).await.unwrap();
        }
        assert_eq!(count(&db, "notes"), 1);
        assert_eq!(count(&db, "children"), 1);
        db.close().await.unwrap();
    }
}
#[tokio::test]
async fn streamed_retarget_is_one_write_including_local_trigger_effects() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let schema="CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE CASCADE); CREATE INDEX links_parent ON links(parent); CREATE TABLE audit(id INTEGER PRIMARY KEY, value TEXT); CREATE TRIGGER edited AFTER UPDATE ON links BEGIN INSERT INTO audit VALUES(NULL,'update'); END";
    let a = sa.schema(references(), schema).await.unwrap();
    let b = sb.schema(references(), schema).await.unwrap();
    sql(&a, "INSERT INTO parents VALUES('old'); INSERT INTO links VALUES('link','old')")
        .await
        .unwrap();
    b.receive_stream(stream(&records(&a)[0]), || Ok(())).await.unwrap();
    sql(&a,"INSERT INTO parents VALUES('new'); UPDATE links SET parent='new'; DELETE FROM parents WHERE id='old'").await.unwrap();
    b.receive_stream(stream(&records(&a)[1]), || Ok(())).await.unwrap();
    assert_eq!(count(&b, "links"), 1);
    assert_eq!(count(&b, "audit"), 1);
    assert_eq!(test_support::data(&a, Audience::Store), test_support::data(&b, Audience::Store));
}

#[tokio::test]
async fn authentication_failure_rolls_back_rows_slot_losses_and_observation() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = open(&sb).await;
    let mut observed: coven_database_base::LiveQuery<_, DbError> =
        b.subscribe(coven_database::test_utils::LiveSql::of("SELECT title FROM notes", |r| {
            r.get::<_, String>(0)
        }));
    assert!(observed.next_inline().await.expect("the live query answers").unwrap().is_empty());
    sql(&a, "INSERT INTO notes VALUES('one','first',''),('two','second','')").await.unwrap();
    let record = records(&a).remove(0);
    let before = test_support::data(&b, Audience::Store);
    assert!(b
        .receive_stream(stream(&record), || Err(
            coven_database_base::SnapshotError::Unauthorized.into()
        ))
        .await
        .is_err());
    assert_eq!(count(&b, "notes"), 0);
    assert_eq!(count(&b, "_coven_writes"), 0);
    assert_eq!(b.applied_slot().await.unwrap(), 0);
    assert_eq!(test_support::data(&b, Audience::Store), before);
    // A commit marks the queries it changes as it commits; the rolled-back
    // receive marked none.
    assert!(!observed.is_marked_for_rerun());
    b.receive_stream(stream(&record), || Ok(())).await.unwrap();
    assert_eq!(
        observed.next_inline().await.expect("the live query answers").unwrap(),
        ["first", "second"]
    );
}

#[tokio::test]
async fn streamed_excluded_rows_use_the_common_snapshot_loss_section() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = test_support::boundary::version_two(&sb, true).await;
    b.exclude_later_writes(2).await;
    sql(&a, "INSERT INTO notes VALUES('one','first',''),('two','second','')").await.unwrap();
    let record = records(&a).remove(0);
    b.receive_stream(stream(&record), || Ok(())).await.unwrap();
    assert_eq!(count(&b, "notes"), 0);
    assert_eq!(count(&b, "_coven_lost"), 2);
    let snapshot = test_support::snapshots::frames(&b, Audience::Store).await;
    let (header, records) = test_support::snapshots::decode(&snapshot);
    assert_eq!(header.counts[coven_format::snapshot::section::LOSS], 2);
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, coven_format::snapshot::SnapshotRecord::Loss(_)))
            .count(),
        2
    );
}

#[tokio::test]
async fn a_write_may_observe_an_earlier_prefix_than_the_latest_slot() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let sc = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = open(&sb).await;
    let c = open(&sc).await;
    sql(&a, "INSERT INTO notes VALUES('a','first','')").await.unwrap();
    let wa = records(&a).remove(0);
    b.receive(wa.clone().into()).await.unwrap();
    a.receive(wa.clone().into()).await.unwrap();
    c.receive(wa.into()).await.unwrap();
    sql(&b, "INSERT INTO notes VALUES('b','second','')").await.unwrap();
    let wb = records(&b).remove(0);
    c.receive(wb.clone().into()).await.unwrap();
    sql(&c, "INSERT INTO notes VALUES('c','third','')").await.unwrap();
    let mut wc = records(&c).remove(0);
    wc.header.read_through = 1;
    a.receive(wb.into()).await.unwrap();
    assert_eq!(a.receive_stream(stream(&wc), || Ok(())).await.unwrap(), ApplyOutcome::Applied);
    assert_eq!(count(&a, "notes"), 3);
}

#[tokio::test]
async fn unknown_tables_and_columns_are_rejected_without_panicking() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = open(&sb).await;
    sql(&a, "INSERT INTO notes VALUES('one','title','body')").await.unwrap();
    let record = records(&a).remove(0);
    for table in [false, true] {
        let mut invalid = record.clone();
        let row = &mut invalid.parts[0].rows[0];
        if table {
            row.row.table = "absent".into();
        } else {
            let Operation::Insert(columns) = &mut row.change.operation else { panic!("insert") };
            columns.insert(
                "absent".into(),
                ColumnValue {
                    value: coven_format::value::Value::Text("bad".into()),
                    parents: BTreeMap::new(),
                },
            );
        }
        assert!(b.receive_stream(stream(&invalid), || Ok(())).await.is_err());
        assert_eq!(count(&b, "notes"), 0);
    }
}

#[tokio::test]
async fn an_unread_slot_prevents_a_later_slot_from_committing() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = open(&sb).await;
    sql(&a, "INSERT INTO notes VALUES('one','first','')").await.unwrap();
    test_support::delete_circle(&b, CircleId(uuid::Uuid::from_u128(8))).await.unwrap();
    let record = records(&a).remove(0);
    assert!(matches!(
        b.apply_slot::<test_support::pending::Record, _, _>(
            coven_database_transactions::IncomingSlot {
                digest: [0x31; 32],
                slot: coven_merge::slot(3),
                header: coven_format::sequence::SlotHeader {
                    device: record.header.position.device,
                    claim: 1,
                    author: test_support::member(1),
                    after: 2
                },
                content: coven_database_transactions::SlotContent::Writes {
                    size: 1,
                    writes: vec![stream(&record)]
                },
            },
            coven_database::test_utils::idle_writers(),
            || Ok(())
        )
        .await,
        Err(DbError::SequenceGap { .. })
    ));
    assert_eq!(count(&b, "notes"), 0);
}

#[tokio::test]
async fn a_panicking_authenticator_rolls_back_without_poisoning_the_writer() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let a = open(&sa).await;
    let b = open(&sb).await;
    sql(&a, "INSERT INTO notes VALUES('one','first','')").await.unwrap();
    let record = records(&a).remove(0);
    let input = stream(&record);
    let panicked = b.receive_stream(input, || panic!("authenticator panicked")).await;
    assert!(
        matches!(&panicked, Err(DbError::Bug(bug)) if bug.message == "authenticator panicked"),
        "{panicked:?}"
    );
    assert_eq!(count(&b, "notes"), 0);
    b.receive_stream(stream(&record), || Ok(())).await.unwrap();
    assert_eq!(count(&b, "notes"), 1);
}

#[tokio::test]
async fn retargeting_a_reference_replaces_its_retained_pre_null_value() {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let sc = TestStore::with_ids(&ids);
    let a = reference_db(&sa).await;
    let b = reference_db(&sb).await;
    let c = reference_db(&sc).await;
    sql(&a, "INSERT INTO parents VALUES('old'),('new')").await.unwrap();
    for db in [&b, &c] {
        db.receive(records(&a)[0].clone().into()).await.unwrap();
    }
    sql(&b, "INSERT INTO links VALUES('link','old')").await.unwrap();
    b.receive(records(&b)[0].clone().into()).await.unwrap();
    c.receive(records(&b)[0].clone().into()).await.unwrap();
    // This author has never received the child, so its real delete has no child change.
    sql(&a, "DELETE FROM parents WHERE id='old'").await.unwrap();
    for db in [&b, &c] {
        db.receive_stream(stream(&records(&a)[1]), || Ok(())).await.unwrap();
        assert_eq!(count(db, "_coven_written_values"), 1);
    }
    sql(&c, "UPDATE links SET parent='new'").await.unwrap();
    b.receive_stream(stream(&records(&c)[0]), || Ok(())).await.unwrap();
    assert_eq!(test_support::data(&b, Audience::Store), test_support::data(&c, Audience::Store));
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_constraint_refused_at_commit_reports_itself_and_keeps_the_handle_usable() {
    let ids = SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let schema = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,body TEXT); CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE guard(id INTEGER PRIMARY KEY, parent TEXT REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER guarded AFTER INSERT ON notes WHEN coven_applying() BEGIN INSERT INTO guard VALUES(NULL,'absent'); END";
    let tables = || vec![SyncedTable::new("notes", RowIdentity::SharedKey)];
    let a = a_store.schema(tables(), schema).await.unwrap();
    let b = b_store.schema(tables(), schema).await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('note','title','body')").await.unwrap();
    let write = records(&a).pop().unwrap();
    let mut observed: coven_database_base::LiveQuery<_, DbError> =
        b.subscribe(coven_database::test_utils::LiveSql::of("SELECT title FROM notes", |r| {
            r.get::<_, String>(0)
        }));
    assert!(observed.next_inline().await.expect("the live query answers").unwrap().is_empty());
    for streamed in [false, true] {
        let before = test_support::contents(&b);
        let error = if streamed {
            b.receive_stream(stream(&write), || Ok(())).await
        } else {
            b.receive(write.clone().into()).await
        }
        .unwrap_err();
        assert!(
            matches!(&error, DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(e, _)) if e.extended_code == sqlive::rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY),
            "{error:?}"
        );
        assert_eq!(test_support::contents(&b), before);
    }
    sql(&b, "INSERT INTO parents VALUES('absent')").await.unwrap();
    b.receive(write.into()).await.unwrap();
    assert_eq!(count(&b, "notes"), 1);
    assert_eq!(observed.next_inline().await.expect("the live query answers").unwrap(), ["title"]);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
