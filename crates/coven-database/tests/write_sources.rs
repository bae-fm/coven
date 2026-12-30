//! The sources each cell of a write names, and how a store judges them.
use coven_database::test_support::records;
use coven_database::test_support::MadeStores;
use coven_database::test_support::TestStore;
use coven_database::test_support::{notes, sql, NOTES};
use coven_database_base::sqlite::StoreSql;

use coven_database_base::store_call::StoreCall;

use coven_database_base::judgement::ChangeVerdict;
use coven_database_base::ApplyOutcome;
use coven_database_base::DbError;
use coven_database_domains::history::write_sources::*;
use coven_database_domains::merge::merge_store::MergeStore;
use coven_format::write::WriteRecord;
use coven_format::write::{PartRecord, WriteDisposition, WriteHeader};
use coven_format::write_sources::ChangeId;
use coven_merge::{Operation, RowId, WriteId};
use serde_json::json;
use std::collections::BTreeSet;

/// Whether the change `id` names counts for a write that read nothing yet.
fn counts(db: &StoreSql, call: &StoreCall<'_>, id: &ChangeId) -> bool {
    let reader = WriteHeader {
        position: WriteId { device: coven_foundation::id_source::DeviceId(u64::MAX), number: 1 },
        timestamp: coven_merge::Timestamp::new(
            1 << 40,
            0,
            coven_foundation::id_source::DeviceId(u64::MAX),
        )
        .unwrap(),
        read_through: 0,
        schema_version: 1,
        disposition: WriteDisposition::Apply,
    };
    coven_database_domains::history::past_changes::standing::counts(db, call, &reader, id).unwrap()
}

#[tokio::test]
async fn captures_each_actual_setter_and_keeps_empty_delete_sources() {
    let author_store = TestStore::new();
    let db = author_store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','first','body')").await.unwrap();
    sql(&db, "UPDATE notes SET title='second'").await.unwrap();
    sql(&db, "UPDATE notes SET title='third',body='new'").await.unwrap();
    sql(&db, "DELETE FROM notes").await.unwrap();
    let records = records(&db);
    let first = &records[0];
    for record in &records {
        let row = &record.parts[0].rows[0].row;
        assert_eq!(verdict(&db, record.header.position, row), ChangeVerdict::Applied);
    }
    assert!(first.parts[0].rows[0].sources.changes().next().is_none());
    let third = &records[2].parts[0].rows[0];
    assert_eq!(third.sources.generation.as_ref().unwrap().write, first.header.position);
    assert_eq!(third.sources.setters["body"].change.write, first.header.position);
    assert_eq!(third.sources.setters["title"].change.write, records[1].header.position);
    let delete = &records[3].parts[0].rows[0];
    assert_eq!(delete.sources.setters.len(), 3);
    let receiver_store = TestStore::new();
    let receiver = receiver_store.schema(notes(), NOTES).await.unwrap();
    for record in &records[..3] {
        assert_eq!(receiver.receive(record.clone().into()).await.unwrap(), ApplyOutcome::Applied);
    }
    let mut deletion = records[3].clone();
    deletion.parts[0].rows[0].old.clear();
    assert_eq!(receiver.receive(deletion.clone().into()).await.unwrap(), ApplyOutcome::Applied);
    // The delete supplies the row's generation, so a later insert can name it.
    receiver.inspect_writer(|db, call| {
        let row = deletion.parts[0].rows[0].row.clone();
        assert!(counts(db, call, &ChangeId { write: deletion.header.position, row }));
    });
    receiver.close().await.unwrap();
    db.close().await.unwrap();
}

async fn clocked(store: &TestStore, milliseconds: u64) -> coven_database::StoreDatabase {
    store
        .builder(notes(), vec![coven_database_transactions::Migration::addition(1, "notes", NOTES)])
        .clock(std::sync::Arc::new(coven_foundation::clock::FixedClock::new(
            std::time::UNIX_EPOCH + std::time::Duration::from_millis(milliseconds),
        )))
        .open()
        .await
        .unwrap()
}

#[tokio::test]
async fn author_source_survives_a_different_canonical_generation_winner() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let c_store = TestStore::with_ids(&ids);
    let a = clocked(&a_store, 1).await;
    let b = clocked(&b_store, 2).await;
    let c = clocked(&c_store, 3).await;
    for db in [&a, &b] {
        sql(db, "INSERT INTO notes VALUES('n','equal','equal')").await.unwrap();
    }
    sql(&b, "UPDATE notes SET title='replacement'").await.unwrap();
    let early = records(&a).remove(0);
    let later = records(&b);
    for record in [&early, &later[0], &later[1]] {
        assert_eq!(c.receive(record.clone().into()).await.unwrap(), ApplyOutcome::Applied);
    }
    let source = later[1].parts[0].rows[0].sources.generation.as_ref().unwrap();
    assert_eq!(source.write, later[0].header.position);
    c.inspect_writer_schema(|db, call, schema| {
        let app = coven_database_base::write_rows::AppView::after(db, schema);
        let state = MergeStore::new(db, call, &app).row(&source.row).unwrap().state;
        assert_eq!(state.generations()[&1], early.header.position);
        assert_eq!(state.cells()["title"].write, later[1].header.position);
        // The later insert supplies no generation and sets no title any more,
        // and still counts: its body stands.
        assert!(counts(db, call, source));
    });
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn equal_scalars_keep_distinct_setters() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','equal','equal')").await.unwrap();
    sql(&db, "UPDATE notes SET title='different'").await.unwrap();
    sql(&db, "UPDATE notes SET title='equal'").await.unwrap();
    sql(&db, "UPDATE notes SET title='next',body='next'").await.unwrap();
    let history = records(&db);
    let row = &history[3].parts[0].rows[0];
    // The update replaced two equal values, and carries neither.
    assert!(row.old.is_empty());
    assert_eq!(row.sources.setters["title"].change.write, history[2].header.position);
    assert_eq!(row.sources.setters["body"].change.write, history[0].header.position);
    db.close().await.unwrap();
}

/// The verdict `db` gave the change of `write` at `row`.
fn verdict(
    db: &coven_database::StoreDatabase,
    write: WriteId,
    row: &coven_merge::RowId,
) -> ChangeVerdict {
    let change = ChangeId { write, row: row.clone() };
    db.inspect_writer(|_, call| call.verdict(&change)).expect("the device judged the change")
}

/// The receiver couldn't open the insert's part, so has nothing of it, and its
/// write landed: the update built on it counts the insert as a dropped
/// source, as a device that forgot the insert would, and is lost instead of
/// waiting (§9.5).
#[tokio::test]
async fn a_landed_source_this_device_has_nothing_of_counts_as_dropped() {
    let author_store = TestStore::new();
    let receiver_store = TestStore::new();
    let author = author_store.schema(notes(), NOTES).await.unwrap();
    let receiver = receiver_store.schema(notes(), NOTES).await.unwrap();
    sql(&author, "INSERT INTO notes VALUES('n','one','body')").await.unwrap();
    sql(&author, "UPDATE notes SET title='two'").await.unwrap();
    let history = records(&author);
    receiver
        .receive(coven_database_base::download::DownloadedWrite {
            header: history[0].header.clone(),
            parts: vec![coven_database_base::download::DownloadedPart::Skipped(
                coven_merge::Audience::Store,
            )],
        })
        .await
        .unwrap();
    let outcome = receiver.receive(history[1].clone().into()).await.unwrap();
    assert_eq!(outcome, ApplyOutcome::Applied);
    // The insert is the update's generation source and its title's setter.
    let row = &history[1].parts[0].rows[0];
    let insert = row.sources.generation.clone().unwrap();
    assert_eq!(
        verdict(&receiver, history[1].header.position, &row.row),
        ChangeVerdict::Dependent(vec![insert.clone(), insert])
    );
    for db in [author, receiver] {
        db.close().await.unwrap();
    }
}

/// The records of a note's insert and its two updates, and a receiver that
/// holds the insert and the first update.
async fn receiver_of_two_writes() -> (TestStore, coven_database::StoreDatabase, Vec<WriteRecord>) {
    static MADE: MadeStores<1, Vec<WriteRecord>> = MadeStores::new();
    let ([store], history) = MADE
        .copy(&coven_foundation::id_source::SequentialIds::new(), async |[receiver]| {
            let author_store = TestStore::new();
            let author = author_store.schema(notes(), NOTES).await.unwrap();
            sql(&author, "INSERT INTO notes VALUES('n','same','same')").await.unwrap();
            sql(&author, "UPDATE notes SET title='two'").await.unwrap();
            sql(&author, "UPDATE notes SET title='three'").await.unwrap();
            let history = records(&author);
            author.close().await.unwrap();
            let db = receiver.schema(notes(), NOTES).await.unwrap();
            for record in &history[..2] {
                db.receive(record.clone().into()).await.unwrap();
            }
            ([db], history)
        })
        .await;
    let db = store.schema(notes(), NOTES).await.unwrap();
    (store, db, history)
}

/// A source naming a row the receiver has nothing of, in a write that
/// landed, doesn't count instead of proving the write invalid: the change is
/// lost (§9.5).
#[tokio::test]
async fn a_source_naming_an_absent_row_loses_its_change() {
    let (_store, receiver, history) = receiver_of_two_writes().await;
    let mut record = history[2].clone();
    record.parts[0].rows[0].sources.generation.as_mut().unwrap().row.table = "absent".into();
    assert_eq!(receiver.receive(record.clone().into()).await.unwrap(), ApplyOutcome::Applied);
    let row = &record.parts[0].rows[0].row;
    assert!(!verdict(&receiver, record.header.position, row).accepted());
    receiver.close().await.unwrap();
}

/// What a forged copy of the second update says in place of the truth.
#[derive(Clone, Copy, Debug)]
enum Forgery {
    NoGenerationSource,
    SetterOfAnotherColumn,
    SetterFromItsOwnWrite,
    TimestampOfTheInsert,
}

async fn a_forged_write_is_refused(forgery: Forgery) {
    let (_store, receiver, history) = receiver_of_two_writes().await;
    let before = coven_database::test_support::contents(&receiver);
    let mut record = history[2].clone();
    let row = &mut record.parts[0].rows[0];
    match forgery {
        Forgery::NoGenerationSource => row.sources.generation = None,
        Forgery::SetterOfAnotherColumn => {
            row.sources.setters.get_mut("title").unwrap().column = "body".into()
        }
        Forgery::SetterFromItsOwnWrite => {
            row.sources.setters.get_mut("title").unwrap().change.write = record.header.position
        }
        Forgery::TimestampOfTheInsert => record.header.timestamp = history[0].header.timestamp,
    }
    let error = receiver.receive(record.into()).await.unwrap_err();
    assert!(matches!(error, DbError::WriteFormat(_) | DbError::InvalidWrite { .. }), "{error:?}");
    assert_eq!(coven_database::test_support::contents(&receiver), before);
    receiver.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_forged_write_is_refused;
    a_write_with_no_generation_source_is_refused(Forgery::NoGenerationSource);
    a_setter_source_naming_another_column_is_refused(Forgery::SetterOfAnotherColumn);
    a_setter_source_naming_its_own_write_is_refused(Forgery::SetterFromItsOwnWrite);
    a_write_stamped_as_early_as_its_source_is_refused(Forgery::TimestampOfTheInsert);
}

/// A forged write can name an accepted change of the row for a role it didn't
/// have. Each device judges the write by whether the change counts, so each
/// accepts it, whatever else it has of that change.
#[tokio::test]
async fn a_generation_sourced_from_an_update_is_accepted_alike() {
    let (_store, receiver, history) = receiver_of_two_writes().await;
    let loaded_store = TestStore::new();
    let loaded = loaded_store.schema(notes(), NOTES).await.unwrap();
    let snapshot =
        coven_database::test_support::snapshots::frames(&receiver, coven_merge::Audience::Store)
            .await;
    let (id, prefix, input) = snapshot.input();
    coven_database::test_support::snapshots::load_one(&loaded, id, prefix, input).await.unwrap();
    let mut record = history[2].clone();
    let row = &mut record.parts[0].rows[0];
    row.sources.generation.as_mut().unwrap().write = history[1].header.position;
    let named = row.row.clone();
    for db in [receiver, loaded] {
        assert_eq!(db.receive(record.clone().into()).await.unwrap(), ApplyOutcome::Applied);
        assert_eq!(verdict(&db, record.header.position, &named), ChangeVerdict::Applied);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn schema_renames_preserve_original_sources() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let receiver_store = TestStore::with_ids(&ids);
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','first','body')").await.unwrap();
    sql(&db, "UPDATE notes SET title='second'").await.unwrap();
    let original = records(&db);
    let receiver = receiver_store.schema(notes(), NOTES).await.unwrap();
    for record in &original {
        receiver.receive(record.clone().into()).await.unwrap();
    }
    receiver.close().await.unwrap();
    db.close().await.unwrap();
    let tables = || {
        vec![coven_database_base::SyncedTable::new(
            "renamed",
            coven_database_base::RowIdentity::SharedKey,
        )]
    };
    let migrations = || {
        vec![
        coven_database_transactions::Migration::addition(1, "notes", NOTES),
        coven_database_transactions::Migration::breaking(2, "rename", "ALTER TABLE notes RENAME TO renamed; ALTER TABLE renamed RENAME COLUMN title TO name", coven_database_base::OldWrites::Convert(std::sync::Arc::new(|r| { r.table = "renamed".into(); r.rename_column("title","name"); Ok(()) })), notes()),
    ]
    };
    let db = store.builder(tables(), migrations()).open().await.unwrap();
    let receiver = receiver_store.builder(tables(), migrations()).open().await.unwrap();
    sql(&db, "UPDATE renamed SET name='third'").await.unwrap();
    let history = records(&db);
    let row = &history.last().unwrap().parts[0].rows[0];
    assert_eq!(row.row.table, "renamed");
    assert_eq!(row.sources.generation.as_ref().unwrap().row.table, "notes");
    let setter = &row.sources.setters["name"];
    assert_eq!(setter.column, "title");
    assert_eq!(setter.change.write, original[1].header.position);
    assert_eq!(setter.change.row, original[1].parts[0].rows[0].row);
    db.inspect_writer(|db, call| {
        assert!(counts(db, call, &setter.change));
        let uploads = db
            .query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .unwrap();
        for (bytes, original) in uploads.iter().zip(&original) {
            assert_eq!(coven_format::write_stream::decode_plaintext(bytes).unwrap(), *original);
        }
    });
    let bytes = coven_format::test_utils::write_plaintext(history.last().unwrap()).unwrap();
    assert_eq!(
        coven_format::write_stream::decode_plaintext(&bytes).unwrap(),
        *history.last().unwrap()
    );
    let transmitted = db.inspect_writer(|db, _| {
        db.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| {
            r.get::<_, Vec<u8>>(0)
        })
        .unwrap()
    });
    for bytes in transmitted.iter().skip(original.len()) {
        let record = coven_format::write_stream::decode_plaintext(bytes).unwrap();
        assert_eq!(receiver.receive(record.into()).await.unwrap(), ApplyOutcome::Applied);
    }
    assert_eq!(
        receiver
            .read(|db| Ok::<_, DbError>(
                db.query_row("SELECT name FROM renamed", [], |r| r.get::<_, String>(0))?
            ))
            .await
            .unwrap(),
        "third"
    );
    receiver.close().await.unwrap();
    db.close().await.unwrap();
}

/// The setter a write names for the title it replaced.
#[derive(Clone, Copy, Debug)]
enum NamedSetter {
    TheInsertBeforeTheDelete,
    TheDelete,
    AnotherRow,
}

/// A forged write can name a setter from before the row was deleted and
/// created again. Its author says it had read no slot, so the change counts
/// and the edit applies. A setter of another row is no source of the row, so
/// its write is refused.
async fn a_setter_of_an_earlier_incarnation(named: NamedSetter) {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let store = TestStore::with_ids(&ids);
    let target_store = TestStore::with_ids(&ids);
    let db = store.schema(notes(), NOTES).await.unwrap();
    let target = target_store.schema(notes(), NOTES).await.unwrap();
    for statement in [
        "INSERT INTO notes VALUES('n','same','same')",
        "DELETE FROM notes",
        "INSERT INTO notes VALUES('n','same','same')",
        "UPDATE notes SET title='next'",
    ] {
        sql(&db, statement).await.unwrap();
    }
    let history = records(&db);
    for record in &history[..3] {
        target.receive(record.clone().into()).await.unwrap();
    }
    let mut record = history[3].clone();
    let row = record.parts[0].rows[0].row.clone();
    let source = record.parts[0].rows[0].sources.setters.get_mut("title").unwrap();
    match named {
        NamedSetter::TheInsertBeforeTheDelete => source.change.write = history[0].header.position,
        NamedSetter::TheDelete => source.change.write = history[1].header.position,
        NamedSetter::AnotherRow => {
            source.change.row.key = coven_database::test_support::text_key("absent")
        }
    }
    let position = record.header.position;
    let before = coven_database::test_support::contents(&target);
    let received = target.receive(record.into()).await;
    match named {
        NamedSetter::AnotherRow => {
            assert!(received.is_err());
            assert_eq!(coven_database::test_support::contents(&target), before);
        }
        _ => {
            assert_eq!(received.unwrap(), ApplyOutcome::Applied);
            assert_eq!(verdict(&target, position, &row), ChangeVerdict::Applied);
        }
    }
    for db in [db, target] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_setter_of_an_earlier_incarnation;
    a_setter_from_before_the_row_was_deleted(NamedSetter::TheInsertBeforeTheDelete);
    a_delete_named_as_a_setter(NamedSetter::TheDelete);
    a_setter_of_another_row_is_refused(NamedSetter::AnotherRow);
}

#[tokio::test]
async fn a_frozen_loss_shows_no_parents_and_its_change_counts_for_no_write() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let source_store = TestStore::with_ids(&ids);
    let target_store = TestStore::with_ids(&ids);
    let tables = || {
        vec![
            coven_database_base::SyncedTable::new("p", coven_database_base::RowIdentity::SharedKey),
            coven_database_base::SyncedTable::new("c", coven_database_base::RowIdentity::SharedKey),
        ]
    };
    let schema = "CREATE TABLE p(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE c(id TEXT NOT NULL PRIMARY KEY,p TEXT REFERENCES p(id))";
    let source = source_store.schema(tables(), schema).await.unwrap();
    let target = target_store
        .builder(
            tables(),
            vec![
                coven_database_transactions::Migration::addition(1, "references", schema),
                coven_database_transactions::Migration::breaking(
                    2,
                    "index",
                    "CREATE INDEX c_p ON c(p)",
                    coven_database_base::OldWrites::Drop,
                    tables(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    target.exclude_later_writes(2).await;
    sql(&source, "INSERT INTO p VALUES('p'); INSERT INTO c VALUES('c','p')").await.unwrap();
    let write = records(&source).remove(0);
    target.receive(write.clone().into()).await.unwrap();
    let original = write.parts[0].rows.iter().find(|r| r.row.table == "c").unwrap();
    let id = ChangeId { write: write.header.position, row: original.row.clone() };
    assert!(!match &original.change.operation {
        Operation::Insert(c) => &c["p"].parents,
        _ => unreachable!(),
    }
    .is_empty());
    target.inspect_writer(|db, _| {
        let losses = db
            .query(
                coven_database_domains::merge::loss_record::SELECT,
                [],
                coven_database_domains::merge::loss_record::read,
            )
            .unwrap();
        for loss in losses {
            let coven_format::loss::LossValues::Row(cells) = loss.values else {
                panic!("row loss")
            };
            assert!(cells.values().all(|c| c.value.parents.is_empty()));
        }
    });
    assert_eq!(verdict(&target, id.write, &id.row), ChangeVerdict::Excluded(2));
    target.inspect_writer(|db, call| assert!(!counts(db, call, &id)));
    target.dismiss_lost_values(&target.lost_values().await.unwrap()).await.unwrap();
    assert!(target.lost_values().await.unwrap().is_empty());
    assert_eq!(target.receive(write.clone().into()).await.unwrap(), ApplyOutcome::AlreadyApplied);
    target.inspect_writer(|db, call| assert!(!counts(db, call, &id)));
    for db in [source, target] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_schema_default_has_no_setter_until_a_write_sets_the_cell() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let source_store = TestStore::with_ids(&ids);
    let author_store = TestStore::with_ids(&ids);
    let source = source_store.schema(notes(), NOTES).await.unwrap();
    let author = author_store
        .builder(
            notes(),
            vec![
                coven_database_transactions::Migration::addition(1, "notes", NOTES),
                coven_database_transactions::Migration::breaking(
                    2,
                    "color",
                    "ALTER TABLE notes ADD COLUMN color TEXT NOT NULL DEFAULT 'blue'",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
            ],
        )
        .open()
        .await
        .unwrap();
    sql(&source, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    let first = records(&source).remove(0);
    author.receive(first.clone().into()).await.unwrap();
    author.inspect_writer(|db, _| {
        assert_eq!(
            coven_database_base::source_names::table(db, 2, "notes", 1).unwrap(),
            Some("notes".into())
        );
        assert_eq!(
            coven_database_base::source_names::column(db, 2, "notes", "title", 1, "notes").unwrap(),
            Some("title".into())
        );
    });
    sql(&author, "UPDATE notes SET color='red'").await.unwrap();
    let update = records(&author).pop().unwrap();
    assert!(update.parts[0].rows[0].sources.setters.is_empty());
    assert_eq!(
        update.parts[0].rows[0].sources.generation.as_ref().unwrap().write,
        first.header.position
    );
    sql(&author, "DELETE FROM notes").await.unwrap();
    let delete = records(&author).pop().unwrap();
    assert_eq!(
        delete.parts[0].rows[0].sources.setters["color"].change.write,
        update.header.position
    );
    for db in [source, author] {
        db.close().await.unwrap();
    }
}

fn input(history: &[WriteRecord]) -> serde_json::Value {
    let rows: Vec<_> = history
        .iter()
        .flat_map(|w| &w.parts)
        .flat_map(|p| &p.rows)
        .map(|r| r.row.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let columns = ["body", "id", "title"];
    let write_id = |id| history.iter().position(|w| w.header.position == id).unwrap();
    let row_id = |row: &RowId| rows.iter().position(|r| r == row).unwrap();
    let column_id = |name: &str| columns.iter().position(|n| *n == name).unwrap();
    let writes: Vec<_> = history.iter().enumerate().map(|(index,w)| {
        let past = coven_database::test_support::lean::merge_write(w,history).had_read;
        let changes: Vec<_> = w.parts.iter().flat_map(|p| &p.rows).map(|row| {
            let (kind,columns) = match &row.change.operation {
                Operation::Insert(c) => (0,c.keys().map(|c| column_id(c)).collect::<Vec<_>>()),
                Operation::Update(c) => (1,c.keys().map(|c| column_id(c)).collect()),
                Operation::Delete => (2,vec![]),
            };
            for source in row.sources.changes() { assert_eq!(source.row,row.row); }
            for (name,source) in &row.sources.setters { assert_eq!(name,&source.column); }
            json!({"row":row_id(&row.row),"kind":kind,"generation":row.change.generation,
                "columns":columns,"source":row.sources.generation.as_ref().map(|s| write_id(s.write)),
                "setters":row.sources.setters.iter().map(|(c,s)| [column_id(c),write_id(s.change.write)]).collect::<Vec<_>>()})
        }).collect();
        // The history is sorted by the real timestamp; this is its order-preserving rank.
        json!({"timestamp":index,"past":history.iter().enumerate().filter(|(_,a)|past.contains(&a.header.position)).map(|(i,_)|i).collect::<Vec<_>>(),"changes":changes})
    }).collect();
    json!({"rows":rows.len(),"columns":columns.len(),"writes":writes})
}

#[tokio::test]
#[ignore = "requires COVEN_AUTHORED_LEAN; lean_differential_test builds authoredRunner"]
async fn authored_sources_differential() {
    let runner = std::env::var_os("COVEN_AUTHORED_LEAN").expect("built authoredRunner");
    let ids = coven_foundation::id_source::SequentialIds::new();
    for seed in 0..24 {
        let mut random = coven_database::test_support::lean::Generator::new(seed);
        let stores: Vec<_> = (0..3).map(|_| TestStore::with_ids(&ids)).collect();
        let mut databases = Vec::new();
        for store in &stores {
            databases.push(store.schema(notes(), NOTES).await.unwrap());
        }
        let mut history: Vec<WriteRecord> = Vec::new();
        for step in 0..24 {
            let author = random.pick(databases.len());
            let db = &databases[author];
            if random.pick(3) == 0 {
                for record in &history {
                    assert!(matches!(
                        db.receive(record.clone().into()).await.unwrap(),
                        coven_database_base::ApplyOutcome::Applied
                            | coven_database_base::ApplyOutcome::AlreadyApplied
                    ));
                }
            }
            let row = random.pick(3).to_string();
            let key = row.clone();
            let present = db
                .read(move |sql| {
                    Ok::<_, DbError>(sql.query_row(
                        "SELECT EXISTS(SELECT 1 FROM notes WHERE id=?1)",
                        [key],
                        |r| r.get::<_, bool>(0),
                    )?)
                })
                .await
                .unwrap();
            let operation = random.pick(5);
            let statement = if !present {
                format!("INSERT INTO notes VALUES('{row}','equal','equal')")
            } else if operation == 0 {
                format!("DELETE FROM notes WHERE id='{row}'")
            } else if operation == 1 {
                format!("UPDATE notes SET title='title-{step}',body='body-{step}' WHERE id='{row}'")
            } else {
                format!(
                    "UPDATE notes SET {}='value-{step}' WHERE id='{row}'",
                    if operation == 2 { "body" } else { "title" }
                )
            };
            db.write(move |sql| {
                sql.execute_batch(&statement)?;
                Ok(())
            })
            .await
            .unwrap();
            // The committed original, as queued, names the sources its
            // capture found, and each change counts as a later write's source.
            let record = records(db).pop().unwrap();
            db.inspect_writer(|db, call| {
                for row in record.parts.iter().flat_map(|p| &p.rows) {
                    let write = record.header.position;
                    assert!(counts(db, call, &ChangeId { write, row: row.row.clone() }));
                }
            });
            history.push(record);
            history.sort_by_key(|w| w.header.timestamp);
        }
        let model_input = input(&history);
        let model = coven_database::test_support::lean::lean_model(&runner, model_input.clone());
        assert_eq!(model["authored"], true, "seed {seed}: {model_input}");
        assert_eq!(model["dataValid"], true, "seed {seed}");
        for expected in model["expected"].as_array().unwrap() {
            let w = expected["write"].as_u64().unwrap() as usize;
            let row = model_input["writes"][w]["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["row"] == expected["row"])
                .unwrap();
            assert_eq!(row["source"], expected["source"], "seed {seed}, write {w}");
            assert_eq!(row["setters"], expected["setters"], "seed {seed}, write {w}");
            let mut roles = row["source"].as_u64().into_iter().collect::<Vec<_>>();
            roles.extend(row["setters"].as_array().unwrap().iter().map(|s| s[1].as_u64().unwrap()));
            assert_eq!(json!(roles), expected["roles"]);
        }
        // Both models check actual supplied evidence. A self-source is neither
        // earlier nor read; no receiver may consume that altered record.
        let index = history
            .iter()
            .position(|w| {
                w.parts.iter().flat_map(|p| &p.rows).any(|r| r.sources.generation.is_some())
            })
            .unwrap();
        let mut forged = history.clone();
        let write = forged[index].header.position;
        forged[index].parts[0].rows[0].sources.generation.as_mut().unwrap().write = write;
        let refused = coven_database::test_support::lean::lean_model(&runner, input(&forged));
        assert_eq!(refused["authored"], false);
        assert_eq!(refused["dataValid"], false);
        databases[0].inspect_writer(|db, call| {
            assert!(validate(
                db,
                call,
                &forged[index].header,
                PartRecord::Change(&forged[index].parts[0].rows[0])
            )
            .is_err());
        });
        for db in databases {
            db.close().await.unwrap();
        }
    }
}
