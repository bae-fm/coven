//! `rows`, whose circle a row names in its audience column, and `pins`, which
//! reference a board and take its circle, synced until the app stopped
//! declaring them.

use coven_database::test_support::library::publish;
use coven_database::test_support::migrations::{circle_id, connect, migration_tables};
use coven_database::test_support::snapshots::{capture, decode, frames, id as snapshot_id};
use coven_database::test_support::{
    delete_circle, member, notes, publish_through, remove_device, text_key, TestStore, NOTES,
};
use coven_database::StoreDatabase;
use coven_database_base::{Lost, OldWrites, RemovalRule, Replacement, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::loss::LossValues;
use coven_format::snapshot::SnapshotRecord;
use coven_format::value::Value;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::{Audience, ColumnValue, Operation, RowId};
use std::sync::Arc;

const SCHEMA: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER CHECK(a>=0),b TEXT,parent TEXT REFERENCES rows(id) ON DELETE CASCADE,UNIQUE(audience,b)); CREATE INDEX rows_parent ON rows(parent);
CREATE TABLE boards(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL);
CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY,board TEXT REFERENCES boards(id) ON DELETE CASCADE,also TEXT REFERENCES boards(id) ON DELETE SET NULL,title TEXT)";

fn migrations() -> Vec<Migration> {
    vec![Migration::addition(1, "notes", NOTES), Migration::addition(2, "tables", SCHEMA)]
}

/// The tables the app declares while it syncs `rows` and `pins`.
fn all() -> Vec<SyncedTable> {
    let mut tables = stopped();
    tables.extend(migration_tables());
    tables.push(SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_from("board"));
    tables
}

/// The tables the app declares once it stops declaring `rows` and `pins`.
fn stopped() -> Vec<SyncedTable> {
    let mut tables = notes();
    tables
        .push(SyncedTable::new("boards", RowIdentity::IndependentUuid).audience_column("audience"));
    tables
}

async fn open(store: &TestStore, tables: Vec<SyncedTable>) -> StoreDatabase {
    store.builder(tables, migrations()).open().await.unwrap()
}

async fn write(db: &StoreDatabase, statement: String) {
    db.write(move |context| {
        context.execute_batch(&statement)?;
        Ok(())
    })
    .await
    .unwrap();
}

fn circle() -> Audience {
    Audience::Circle(circle_id())
}

fn id(number: u128) -> String {
    uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 + number).to_string()
}

fn row(number: u128, audience: Audience, name: &str, parent: Option<u128>) -> String {
    let parent = parent.map_or("NULL".into(), |parent| format!("'{}'", id(parent)));
    format!(
        "INSERT INTO rows(id,audience,a,b,parent) VALUES('{}','{audience}',1,'{name}',{parent})",
        id(number)
    )
}

fn board(number: u128, audience: Audience) -> String {
    format!("INSERT INTO boards(id,audience) VALUES('{}','{audience}')", id(number))
}

fn pin(number: u128, board: Option<u128>, also: Option<u128>) -> String {
    let value = |row: Option<u128>| row.map_or("NULL".into(), |row| format!("'{}'", id(row)));
    format!(
        "INSERT INTO pins(id,board,also,title) VALUES('{}',{},{},'pin')",
        id(number),
        value(board),
        value(also)
    )
}

/// A store's device, a member of the circle, whose app syncs every table.
async fn synced(store: &TestStore) -> StoreDatabase {
    synced_with(store, all()).await
}

/// The same, with the declarations `tables`.
async fn synced_with(store: &TestStore, tables: Vec<SyncedTable>) -> StoreDatabase {
    let db = open(store, tables).await;
    connect(&db).await;
    store.join_circle(&db, circle_id());
    for device in [store.device(), DeviceId(101), DeviceId(102)] {
        TestStore::register(&db, device, 1);
    }
    db
}

/// Rows of the circle and of the store in each table.
async fn fill(db: &StoreDatabase) {
    for statement in [
        row(1, Audience::Store, "one", None),
        row(2, circle(), "two", None),
        row(3, circle(), "three", Some(1)),
        board(10, circle()),
        board(11, Audience::Store),
        pin(20, Some(10), None),
        pin(21, Some(11), None),
    ] {
        write(db, statement).await;
    }
}

/// Every row of the tables `rows` and `pins`, as the app reads them.
fn app_rows(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT 'rows '||id||' '||audience||' '||b||' '||ifnull(parent,'-') FROM rows
             UNION ALL SELECT 'pins '||id||' '||ifnull(board,'-')||' '||ifnull(also,'-') FROM pins
             ORDER BY 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    })
}

/// Every merge record and lost value of the tables `rows` and `pins`.
fn records(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT 'row '||table_name||' '||hex(key)||' '||audience||' '||hex(generation) FROM _coven_rows WHERE table_name IN ('rows','pins')
             UNION ALL SELECT 'lost '||table_name||' '||hex(key)||' '||audience||' '||replacement_kind FROM _coven_lost WHERE table_name IN ('rows','pins')
             ORDER BY 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    })
}

fn boards(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query("SELECT id FROM boards ORDER BY id", [], |r| r.get(0)).unwrap()
    })
}

fn store_only() -> Vec<String> {
    vec![format!("pins {} {} -", id(21), id(11)), format!("rows {} store one -", id(1))]
}

/// Deleting the circle takes out its boards. coven changes no row of a table
/// that the app no longer declares, so a pin of the circle's board goes by
/// its foreign key's cascade and a local pin's reference to it becomes NULL,
/// and the records of both tables stay.
#[tokio::test]
async fn a_circle_deletion_applies_after_the_app_stopped_declaring_a_table() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    write(&db, pin(22, None, Some(10))).await;
    write(&db, pin(23, Some(10), None)).await;
    let before = records(&db);
    delete_circle(&db, circle_id()).await.unwrap();
    assert_eq!(boards(&db), [id(11)]);
    let mut shown = vec![
        format!("pins {} {} -", id(21), id(11)),
        format!("pins {} - -", id(22)),
        format!("rows {} store one -", id(1)),
        format!("rows {} {} two -", id(2), circle()),
        format!("rows {} {} three {}", id(3), circle(), id(1)),
    ];
    shown.sort();
    assert_eq!(app_rows(&db), shown);
    assert_eq!(records(&db), before);
    db.close().await.unwrap();
}

/// The same, with the writes of the two tables still queued when the deletion
/// applies, or a member's removal: the queue folds them again.
async fn queued_writes_of_the_tables_fold_again(change: Change) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    let before = app_rows(&db);
    let recorded = records(&db);
    match change {
        Change::Deletion => {
            delete_circle(&db, circle_id()).await.unwrap();
            assert_eq!(boards(&db), [id(11)]);
        }
        Change::Removal => {
            remove_device(&db, DeviceId(101)).await;
            assert_eq!(app_rows(&db), before);
        }
        Change::MemberRemoval => {
            remove_last_member(&db).await;
            assert_eq!(boards(&db), [id(11)]);
        }
    }
    assert_eq!(records(&db), recorded);
    db.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum Change {
    Deletion,
    Removal,
    MemberRemoval,
}

/// Remove another member who was the circle's last, which deletes it.
async fn remove_last_member(db: &StoreDatabase) {
    let other = member(2);
    TestStore::register(db, DeviceId(103), 2);
    let mut state = db.store_state().await.unwrap();
    state.members.get_mut(&other).unwrap().removed = true;
    let slot = std::num::NonZeroU64::new(db.applied_slot().await.unwrap() + 1).unwrap();
    state.circle_deletions.insert(circle_id(), slot.into());
    db.admin_fixture(StoreChange::RemoveMember { member: other }, state, None).await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    queued_writes_of_the_tables_fold_again;
    after_a_circle_deletion(Change::Deletion);
    after_a_removal(Change::Removal);
    after_a_members_removal(Change::MemberRemoval);
}

/// Every creation recorded of a row of `rows` or `pins`.
fn creations(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT table_name||' '||hex(key)||' '||audience||' '||hex(write_id) FROM _coven_creations WHERE table_name IN ('rows','pins') ORDER BY 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    })
}

fn count(db: &StoreDatabase, query: &str) -> i64 {
    db.inspect_writer(|db, _| db.query_row(query, [], |r| r.get(0)).unwrap())
}

/// The number of the last write in this device's queue.
fn last_queued(db: &StoreDatabase) -> u64 {
    coven_database::test_support::records(db).last().unwrap().header.position.number
}

/// Each present record of `rows` and `pins`: its table, key, audience and
/// generation.
fn generations(db: &StoreDatabase) -> Vec<String> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT r.table_name||' '||hex(r.key)||' '||r.audience||' '||hex(max(r.generation)) FROM _coven_rows r WHERE r.table_name IN ('rows','pins') GROUP BY r.table_name,r.key,r.audience ORDER BY 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    })
}

/// A queued insert and a queued edit of rows of the tables, made before the app
/// stopped declaring them, then an admin slot, a circle's deletion and the
/// landing of the writes: a later breaking migration finds each row at the
/// generation it was recorded at.
#[tokio::test]
async fn queued_writes_of_the_tables_land_and_leave_their_records() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    let recorded = generations(&db);
    remove_device(&db, DeviceId(101)).await;
    delete_circle(&db, circle_id()).await.unwrap();
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(generations(&db), recorded);
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.unwrap();
    assert_eq!(app_rows(&db), store_only());
    // The store's rows stay at the generation they had.
    let kept = |records: Vec<String>| {
        records.into_iter().filter(|r| r.contains(" store ")).collect::<Vec<_>>()
    };
    assert_eq!(kept(generations(&db)), kept(recorded));
    db.close().await.unwrap();
}

/// A shared trigger copies a row's `a` into a note.
const COPIED: &str = "; CREATE TRIGGER copied AFTER UPDATE ON rows WHEN NOT coven_applying() BEGIN UPDATE notes SET title=new.a WHERE id='copy'; END";

/// The device's queue has an edit of a row whose insert has landed, made
/// before the app stopped declaring `rows`, with the note's change that a
/// shared trigger made in it. An admin slot folds the queue again, and then the
/// edit lands: the note's change is accepted both times, the row's record still
/// names the edit, and nothing is listed as lost.
#[tokio::test]
async fn a_queued_edit_of_a_table_the_app_no_longer_declares_is_accepted() {
    let store = TestStore::new();
    let triggered = || {
        let mut tables = all();
        for table in &mut tables {
            if table.name() == "rows" {
                *table = table.clone().shared_trigger("copied");
            }
        }
        tables
    };
    let schema: &'static str = Box::leak(format!("{SCHEMA}{COPIED}").into_boxed_str());
    let migrations =
        || vec![Migration::addition(1, "notes", NOTES), Migration::addition(2, "tables", schema)];
    let db = store.builder(triggered(), migrations()).open().await.unwrap();
    connect(&db).await;
    store.join_circle(&db, circle_id());
    for device in [store.device(), DeviceId(101), DeviceId(102)] {
        TestStore::register(&db, device, 1);
    }
    write(&db, "INSERT INTO notes(id,title) VALUES('copy','0')".into()).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    // The write that set the row's `a`, by its record.
    let setter = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query_row(
                "SELECT c.write_id FROM _coven_cells c JOIN _coven_rows r ON r.id=c.row_id JOIN _coven_columns k ON k.id=c.column_id WHERE r.table_name='rows' AND k.column_name='a'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
        })
    };
    let edit = setter(&db);
    db.close().await.unwrap();
    let db = store.builder(stopped(), migrations()).open().await.unwrap();
    let title = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query_row("SELECT title FROM notes WHERE id='copy'", [], |r| r.get::<_, String>(0))
                .unwrap()
        })
    };
    let lost = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query_row("SELECT count(*) FROM _coven_lost", [], |r| r.get::<_, i64>(0)).unwrap()
        })
    };
    remove_device(&db, DeviceId(101)).await;
    assert_eq!((title(&db), setter(&db), lost(&db)), ("2".into(), edit, 0));
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!((title(&db), setter(&db), lost(&db)), ("2".into(), edit, 0));
    db.close().await.unwrap();
}

/// Another device, on the release that declares `rows`, writes a row of it and
/// a note in one write: the note's change applies, and nothing of the row's is
/// kept.
#[tokio::test]
async fn a_write_of_a_table_the_app_no_longer_declares_applies() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    let before = untouched(&db);
    db.receive(insert_with_note().into()).await.unwrap();
    assert_eq!(untouched(&db), before);
    assert_eq!(count(&db, "SELECT count(*) FROM notes WHERE title='ben'"), 1);
    db.close().await.unwrap();
}

/// Each past change coven keeps of a row of `rows` or `pins`: its write, table,
/// key and audience.
fn past_changes(db: &StoreDatabase) -> std::collections::BTreeSet<String> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT write_id||' '||table_name||' '||hex(key)||' '||audience FROM _coven_past_changes WHERE table_name IN ('rows','pins')",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    })
    .into_iter()
    .collect()
}

/// The app's rows of `rows` and `pins`, their records, and how many past
/// changes coven keeps of them.
fn untouched(db: &StoreDatabase) -> (Vec<String>, Vec<String>, i64) {
    let past = "SELECT count(*) FROM _coven_past_changes WHERE table_name IN ('rows','pins')";
    (app_rows(db), records(db), count(db, past))
}

/// Another device's insert of a row of `rows` with the unique value `one`,
/// which a row this device holds claims.
fn insert(audience: Audience) -> WriteRecord {
    let mut write = coven_database::test_support::migrations::migration_insert(1, 40, audience);
    write.header.schema_version = 2;
    let Operation::Insert(columns) = &mut write.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.get_mut("b").unwrap().value = Value::Text("one".into());
    write
}

/// `insert` of a store row, with an insert of a note in the same write.
fn insert_with_note() -> WriteRecord {
    let mut write = insert(Audience::Store);
    let mut note = write.parts[0].rows[0].clone();
    note.row =
        RowId { table: "notes".into(), key: text_key("from-ben"), audience: Audience::Store };
    let text =
        |value: &str| ColumnValue { value: Value::Text(value.into()), parents: Default::default() };
    note.change.operation = Operation::Insert(
        [("id", "from-ben"), ("title", "ben"), ("body", "")]
            .map(|(column, value)| (column.to_owned(), text(value)))
            .into(),
    );
    write.parts[0].rows.insert(0, note);
    write
}

/// What a later breaking migration does with a write made before it.
#[derive(Clone, Copy)]
enum OldWrite {
    Dropped,
    Converted,
}

/// The migrations once a breaking one follows the app stopping declaring the
/// tables.
fn retitled(old_writes: OldWrite) -> Vec<Migration> {
    let old_writes = match old_writes {
        OldWrite::Dropped => OldWrites::Drop,
        // No converter runs over a change that coven leaves out.
        OldWrite::Converted => OldWrites::Convert(Arc::new(|change| {
            assert_eq!(change.table, "notes");
            Ok(())
        })),
    };
    let mut later = migrations();
    later.push(Migration::breaking(
        3,
        "retitle",
        "UPDATE notes SET title=title",
        old_writes,
        stopped(),
    ));
    later
}

/// A write of a row of `rows` made before a breaking migration of another
/// table, which another device sends or this device queued: coven keeps
/// nothing of it.
async fn an_old_write_leaves_a_table_the_app_no_longer_declares(old_writes: OldWrite) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    write(&db, row(4, Audience::Store, "four", None)).await;
    db.close().await.unwrap();
    let db = store.builder(stopped(), retitled(old_writes)).open().await.unwrap();
    let shown = app_rows(&db);
    // The run that dropped the records made past changes of its own, which
    // later slots can forget. The old writes add none.
    let past = past_changes(&db);
    publish_through(&db, u64::MAX).await.unwrap();
    db.receive(insert_with_note().into()).await.unwrap();
    assert_eq!(app_rows(&db), shown);
    let lost = "SELECT count(*) FROM _coven_lost WHERE table_name IN ('rows','pins')";
    assert_eq!(count(&db, lost), 0);
    assert!(past_changes(&db).is_subset(&past), "{:?}", past_changes(&db));
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_old_write_leaves_a_table_the_app_no_longer_declares;
    across_a_migration_that_drops_old_writes(OldWrite::Dropped);
    across_a_migration_that_converts_them(OldWrite::Converted);
}

/// This device queued an insert and an edit of a row, and its app stopped
/// declaring the table: an admin slot and the landing of the insert leave the
/// row's records and creation as they are. The app syncs the table again while
/// the edit is still queued, and the edit lands: it applies once, and the row
/// keeps its creation, so it can move to the circle.
#[tokio::test]
async fn a_table_syncs_again_between_the_landings_of_an_insert_and_its_edit() {
    let store = TestStore::new();
    let db = synced(&store).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    let inserted = last_queued(&db);
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    let recorded = (records(&db), creations(&db));
    assert_eq!(recorded.1.len(), 1);
    remove_device(&db, DeviceId(101)).await;
    assert_eq!((records(&db), creations(&db)), recorded);
    publish_through(&db, inserted).await.unwrap();
    assert_eq!((records(&db), creations(&db)), recorded);
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.unwrap();
    remove_device(&db, DeviceId(102)).await;
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(app_rows(&db), [format!("rows {} store one -", id(1))]);
    assert_eq!(count(&db, "SELECT a FROM rows"), 2);
    assert_eq!(count(&db, "SELECT count(*) FROM _coven_lost"), 0);
    assert_eq!(creations(&db), recorded.1);
    write(&db, format!("UPDATE rows SET audience='{}' WHERE id='{}'", circle(), id(1))).await;
    db.close().await.unwrap();
}

/// A row with a queued insert that a removal rule hides has its values only in
/// its lost value, which stays through an admin slot and the landing of the
/// insert, and the table syncs again.
#[tokio::test]
async fn a_hidden_row_with_a_queued_write_keeps_its_lost_value() {
    let store = TestStore::new();
    let db = synced(&store).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    db.receive(insert(Audience::Store).into()).await.unwrap();
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    let recorded = records(&db);
    let hidden = format!(
        "SELECT count(*) FROM _coven_lost WHERE table_name='rows' AND replacement_kind='rules' AND key=x'{}'",
        text_key(&id(1)).iter().map(|byte| format!("{byte:02X}")).collect::<String>()
    );
    assert_eq!(count(&db, &hidden), 1);
    remove_device(&db, DeviceId(102)).await;
    assert_eq!(records(&db), recorded);
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(records(&db), recorded);
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.unwrap();
    assert_eq!(app_rows(&db).len(), 1);
    db.close().await.unwrap();
}

/// What happens to the table that has a refused edit, beyond the app no longer
/// declaring it.
#[derive(Clone, Copy)]
enum Then {
    NothingElse,
    /// A breaking migration of another table, which forgets the table's
    /// records.
    AnotherTableMigrates,
    /// The breaking migration that stops syncing it.
    ABreakingMigrationStopsIt,
    /// A load replaces the store's records.
    TheStoreLoads,
}

/// coven refused this device's unsent edit of a row, and its app then stops
/// declaring the table: the lost value that has the edit's value stays, since
/// no fold would record it again, through an admin slot and the edit's landing.
async fn a_refused_queued_edit_keeps_its_lost_value(then: Then) {
    let store = TestStore::new();
    let admins_rows = || {
        let mut tables = all();
        for table in &mut tables {
            if table.name() == "rows" {
                *table = table.clone().admin_only();
            }
        }
        tables
    };
    let db = synced_with(&store, admins_rows()).await;
    set_role(&db, MemberRole::Admin).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    set_role(&db, MemberRole::Member).await;
    let lost = "SELECT count(*) FROM _coven_lost WHERE table_name='rows' AND frozen=1";
    assert_eq!(count(&db, lost), 1);
    db.close().await.unwrap();
    let breaking = |statements: &'static str, starts_from: Vec<SyncedTable>| {
        let mut later = migrations();
        later.push(Migration::breaking(3, "later", statements, OldWrites::Drop, starts_from));
        store.builder(stopped(), later)
    };
    let db = match then {
        Then::NothingElse | Then::TheStoreLoads => open(&store, stopped()).await,
        Then::AnotherTableMigrates => {
            open(&store, stopped()).await.close().await.unwrap();
            breaking("UPDATE notes SET title=title", stopped()).open().await.unwrap()
        }
        Then::ABreakingMigrationStopsIt => breaking("", admins_rows()).open().await.unwrap(),
    };
    assert_eq!(count(&db, lost), 1);
    if let Then::TheStoreLoads = then {
        let mut reload = coven_database::test_support::reload::<std::io::Empty, std::io::Empty>(
            &db,
            vec![],
            vec![],
            Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await;
        let covers = db.applied_slot().await.unwrap();
        reload.snapshots = vec![
            coven_database_transactions::SnapshotSource::Empty(Audience::Store, covers),
            coven_database_transactions::SnapshotSource::Current(circle()),
        ];
        db.load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
            .await
            .unwrap();
        assert_eq!(count(&db, lost), 1);
    }
    remove_device(&db, DeviceId(101)).await;
    assert_eq!(count(&db, lost), 1);
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(count(&db, lost), 1);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_queued_edit_keeps_its_lost_value;
    with_no_migration(Then::NothingElse);
    through_a_migration_of_another_table(Then::AnotherTableMigrates);
    through_the_migration_that_stops_it(Then::ABreakingMigrationStopsIt);
    through_a_load_of_the_store(Then::TheStoreLoads);
}

/// Give this device's member `role` in an admin slot.
async fn set_role(db: &StoreDatabase, role: MemberRole) {
    let mut state = db.store_state().await.unwrap();
    state.members.get_mut(&member(1)).unwrap().role = role;
    db.admin_fixture(StoreChange::ChangeRole { member: member(1), role }, state, None)
        .await
        .unwrap();
}

/// Ben's edit of a row landed, and this device's concurrent edit of it, still
/// unsent, is newer. The app stops declaring the table and the edit lands while
/// a later write is queued: the state kept aside takes the edit and lists Ben's
/// value as lost, and the table syncs again.
#[tokio::test]
async fn a_concurrent_value_is_lost_in_the_kept_state_too() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = synced(&a_store).await;
    let b = synced(&b_store).await;
    TestStore::register(&a, b_store.device(), 1);
    write(&a, row(1, Audience::Store, "one", None)).await;
    publish(&a, &[&a, &b]).await;
    write(&b, format!("UPDATE rows SET a=3 WHERE id='{}'", id(1))).await;
    write(&a, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    let edit = last_queued(&a);
    write(&a, "INSERT INTO notes(id,title) VALUES('later','later')".into()).await;
    publish(&b, &[&a]).await;
    let lost = "SELECT count(*) FROM _coven_lost WHERE table_name='rows'";
    assert_eq!((count(&a, lost), count(&a, "SELECT a FROM rows")), (1, 2));
    a.close().await.unwrap();
    let a = open(&a_store, stopped()).await;
    let kept = "SELECT count(*) FROM _coven_published_losses WHERE table_name='rows'";
    assert_eq!(count(&a, kept), 0);
    publish_through(&a, edit).await.unwrap();
    assert_eq!((count(&a, lost), count(&a, kept)), (1, 1));
    a.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, stopped()));
    let a = a_store.builder(all(), later).open().await.unwrap();
    remove_device(&a, DeviceId(102)).await;
    assert_eq!(count(&a, "SELECT a FROM rows"), 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A breaking migration stops syncing a table, and its write lands while a
/// later write is queued. This device's unsent edit, concurrent with Ben's
/// landed one, had left Ben's value lost, which the slots alone don't: the
/// counted state then lists it as the migration write froze it, and nothing of
/// the row stays kept aside.
#[tokio::test]
async fn a_migration_that_stops_a_table_leaves_no_row_of_it_kept_aside() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = synced(&a_store).await;
    let b = synced(&b_store).await;
    TestStore::register(&a, b_store.device(), 1);
    write(&a, row(1, Audience::Store, "one", None)).await;
    publish(&a, &[&a, &b]).await;
    write(&b, format!("UPDATE rows SET a=3 WHERE id='{}'", id(1))).await;
    write(&a, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    publish(&b, &[&a]).await;
    a.close().await.unwrap();
    let mut remaining = stopped();
    remaining.push(SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_from("board"));
    let mut later = migrations();
    later.push(Migration::breaking(3, "stop syncing", "", OldWrites::Drop, all()));
    let a = a_store.builder(remaining, later).open().await.unwrap();
    let migration = last_queued(&a);
    write(&a, "INSERT INTO notes(id,title) VALUES('later','later')".into()).await;
    publish_through(&a, migration).await.unwrap();
    let values: Vec<_> = counted_losses(&a)
        .into_iter()
        .filter(|loss| loss.row.table == "rows")
        .filter_map(|loss| match loss.values {
            LossValues::Cell { cell, .. } => Some(cell.value.value),
            LossValues::Row(_) => None,
        })
        .collect();
    assert_eq!(values, [Value::Integer(3)]);
    let kept = "SELECT (SELECT count(*) FROM _coven_published_losses WHERE table_name='rows')+(SELECT count(*) FROM _coven_published_dropped WHERE table_name='rows')";
    assert_eq!(count(&a, kept), 0);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// The lost values of the store's counted state, as its snapshot reads them.
fn counted_losses(db: &StoreDatabase) -> Vec<coven_format::loss::Loss> {
    db.inspect_writer_schema(|db, call, schema| {
        let removals = coven_database_domains::history::published::removals(
            db,
            call,
            &schema.schema,
            &schema.rules,
        )
        .unwrap();
        let mut losses = Vec::new();
        coven_database_domains::history::snapshot_view::losses(
            db,
            call,
            schema,
            &removals,
            &Audience::Store,
            |loss| {
                losses.push(loss);
                Ok::<_, coven_database_base::DbError>(())
            },
        )
        .unwrap();
        losses
    })
}

/// The check of what a migration reads leaves out the rows coven takes out, and
/// their foreign keys' actions reach the rows that reference them there too: a
/// store row goes by its parent's cascade, and another's reference to a board
/// becomes NULL.
#[tokio::test]
async fn rows_that_reference_a_taken_out_row_pass_the_check() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open(&store, notes()).await;
    write(&db, pin(22, Some(11), Some(10))).await;
    write(&db, row(5, Audience::Store, "five", Some(2))).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, notes()));
    let db = store.builder(all(), later).open().await.unwrap();
    let mut shown = store_only();
    shown.push(format!("pins {} {} -", id(22), id(11)));
    shown.sort();
    assert_eq!(app_rows(&db), shown);
    db.close().await.unwrap();
}

/// The `a` of each row of `rows` that coven lists as lost to a circle's
/// deletion.
async fn lost_to_the_deletion(db: &StoreDatabase) -> Vec<sqlive::rusqlite::types::Value> {
    db.lost_values()
        .await
        .unwrap()
        .into_iter()
        .filter(|lost| lost.table == "rows")
        .filter(|lost| {
            matches!(&lost.replaced_by, Replacement::Rules(rules)
                if rules.iter().any(|rule| matches!(rule, RemovalRule::DeletedCircle { .. })))
        })
        .filter_map(|lost| match lost.lost {
            Lost::Row(cells) => cells.into_iter().find(|cell| cell.column == "a"),
            Lost::Cell(_) => None,
        })
        .map(|cell| cell.value)
        .collect()
}

/// A breaking migration that starts syncing the tables again leaves no record
/// of a row of the deleted circle present, takes out the circle's rows that the
/// app left in them, and keeps each as a lost value, with what the app had in
/// it.
async fn the_tables_sync_again_after_the_deletion(app: AfterDeletion) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    delete_circle(&db, circle_id()).await.unwrap();
    // The rows of the circle that `rows` has when it syncs again.
    let left: &[i64] = match app {
        AfterDeletion::KeepsTheRows => &[1, 1],
        AfterDeletion::ChangesTheRows => {
            write(&db, format!("UPDATE rows SET a=5 WHERE audience='{}'", circle())).await;
            &[5, 5]
        }
        AfterDeletion::DeletesTheRows => {
            write(&db, format!("DELETE FROM rows WHERE audience='{}'", circle())).await;
            &[]
        }
        AfterDeletion::InsertsARow => {
            write(&db, row(4, circle(), "four", None)).await;
            &[1, 1, 1]
        }
    };
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", "", OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.unwrap();
    assert_eq!(app_rows(&db), store_only());
    let present = db.inspect_writer(|db, _| {
        db.query(
            "SELECT DISTINCT r.table_name||' '||r.audience FROM _coven_rows r WHERE r.table_name IN ('rows','pins') AND r.audience<>'store' AND NOT EXISTS(SELECT 1 FROM _coven_rows newer WHERE newer.table_name=r.table_name AND newer.key=r.key AND newer.audience=r.audience AND newer.generation>r.generation) AND instr('13579BDF',substr(hex(r.generation),16,1))>0",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    });
    assert_eq!(present, Vec::<String>::new());
    let left: Vec<_> = left.iter().map(|a| sqlive::rusqlite::types::Value::Integer(*a)).collect();
    assert_eq!(lost_to_the_deletion(&db).await, left);
    db.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum AfterDeletion {
    KeepsTheRows,
    ChangesTheRows,
    DeletesTheRows,
    InsertsARow,
}

coven_foundation::test_cases! {
    tokio::test;
    the_tables_sync_again_after_the_deletion;
    with_the_rows_still_there(AfterDeletion::KeepsTheRows);
    with_the_rows_the_app_changed(AfterDeletion::ChangesTheRows);
    with_the_rows_the_app_deleted(AfterDeletion::DeletesTheRows);
    with_a_row_the_app_inserted(AfterDeletion::InsertsARow);
}

/// Open with a breaking migration that runs `statements` and syncs the tables
/// again, after their circle's deletion.
async fn sync_again_with(statements: &'static str) -> Result<Vec<String>, String> {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "sync again", statements, OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.map_err(|error| format!("{error:?}"))?;
    let rows = app_rows(&db);
    db.close().await.unwrap();
    Ok(rows)
}

/// A statement may change a row that the circle's deletion left in the table,
/// which coven takes out afterwards.
#[tokio::test]
async fn a_migration_may_change_a_row_that_coven_takes_out() {
    assert_eq!(sync_again_with("UPDATE rows SET a=2").await, Ok(store_only()));
}

/// The same where the statements copy the table into a new one and rename that
/// back.
#[tokio::test]
async fn a_migration_may_copy_a_table_with_a_row_that_coven_takes_out() {
    let rows = sync_again_with(
        "CREATE TABLE copy(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER CHECK(a>=0),b TEXT,parent TEXT REFERENCES copy(id) ON DELETE CASCADE,UNIQUE(audience,b));
         INSERT INTO copy SELECT id,audience,a,b,parent FROM rows ORDER BY parent IS NOT NULL;
         DROP TABLE rows; ALTER TABLE copy RENAME TO rows; CREATE INDEX rows_parent ON rows(parent)",
    )
    .await;
    assert_eq!(rows, Ok(store_only()));
}

/// A row that the migration's own statements write into the deleted circle
/// fails the open.
async fn a_migration_that_writes_into_a_deleted_circle_fails(statements: &'static str) {
    let error = sync_again_with(statements).await.unwrap_err();
    assert!(error.contains("DeletedCircle"), "{error}");
}

coven_foundation::test_cases! {
    tokio::test;
    a_migration_that_writes_into_a_deleted_circle_fails;
    by_inserting_a_row("INSERT INTO rows(id,audience,a,b) VALUES('00000000-0000-4000-8000-000000000050','00000000-0000-0000-0000-000000000001',1,'new')");
    by_moving_a_row("UPDATE rows SET audience='00000000-0000-0000-0000-000000000001' WHERE b='one'");
}

/// The store's snapshot is written after a circle's deletion while writes of
/// the tables are still queued, one of a row in the circle: it has the store's
/// landed rows of the tables and names no unsent write.
#[tokio::test]
async fn a_snapshot_is_written_over_queued_writes_of_the_tables() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    write(&db, row(4, Audience::Store, "four", None)).await;
    write(&db, row(5, circle(), "five", None)).await;
    db.close().await.unwrap();
    let db = open(&store, stopped()).await;
    delete_circle(&db, circle_id()).await.unwrap();
    // Decoding refuses a record that names a write the snapshot doesn't list.
    let (_, records) = decode(&capture(&db, snapshot_id(Audience::Store)).await);
    let mut rows: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Merge(merge) => Some(merge.state.row()),
            _ => None,
        })
        .filter(|row| row.table == "rows" || row.table == "pins")
        .map(|row| (row.table.clone(), row.key.clone()))
        .collect();
    rows.sort();
    assert_eq!(rows, [("pins".into(), text_key(&id(21))), ("rows".into(), text_key(&id(1)))]);
    db.close().await.unwrap();
}

/// A load of the store, keeping the circle as it is, while a row of the
/// circle in a table that the app no longer declares is hidden by a rule, or
/// references a row of the store that the load replaces.
async fn a_load_leaves_a_row_of_a_table_the_app_no_longer_declares(row_of_the_circle: Kept) {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = synced(&a_store).await;
    match row_of_the_circle {
        Kept::Hidden => write(&a, row(2, circle(), "c", None)).await,
        Kept::ReferencesTheStore => {
            write(&a, row(1, Audience::Store, "one", None)).await;
            write(&a, row(3, circle(), "three", Some(1))).await;
        }
    }
    // The other device's app stopped declaring the tables before it received a
    // row of them, so its snapshot of the store has none.
    let b = synced(&b_store).await;
    b.close().await.unwrap();
    let b = open(&b_store, stopped()).await;
    publish(&a, &[&a, &b]).await;
    if let Kept::Hidden = row_of_the_circle {
        for db in [&a, &b] {
            db.receive(claim_in(circle(), "c").into()).await.unwrap();
        }
        let lost = records(&a).into_iter().filter(|record| record.ends_with("rules")).count();
        assert_eq!(lost, 1);
    }
    let snapshot = frames(&b, Audience::Store).await;
    a.close().await.unwrap();
    let a = open(&a_store, stopped()).await;
    let before = app_rows(&a);
    let mut reload = coven_database::test_support::reload::<_, std::io::Empty>(
        &a,
        vec![snapshot.input()],
        vec![],
        std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
    )
    .await;
    reload.snapshots.push(coven_database_transactions::SnapshotSource::Current(circle()));
    a.load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .unwrap();
    assert_eq!(app_rows(&a), before);
    // The load replaced the store's records, those of the table among them,
    // and left the app's rows of it.
    assert!(records(&a).iter().all(|record| !record.contains(" store ")));
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum Kept {
    Hidden,
    ReferencesTheStore,
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_leaves_a_row_of_a_table_the_app_no_longer_declares;
    hidden_by_a_rule(Kept::Hidden);
    referencing_a_replaced_row(Kept::ReferencesTheStore);
}

/// Another device's insert into `audience` of a row of `rows` with the unique
/// value `name`.
fn claim_in(audience: Audience, name: &str) -> WriteRecord {
    let mut write = insert(audience);
    let Operation::Insert(columns) = &mut write.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.get_mut("b").unwrap().value = Value::Text(name.into());
    write
}
