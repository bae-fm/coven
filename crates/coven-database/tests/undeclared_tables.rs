//! `rows`, whose circle a row names in its audience column, and `pins`, which
//! reference a board and take its circle, synced until a breaking migration
//! stopped syncing them, and the changes of them that reach a device whose app
//! doesn't declare them.

use coven_database::test_support::library::publish;
use coven_database::test_support::migrations::{circle_id, connect, migration_tables};
use coven_database::test_support::snapshots::{
    capture, decode, frames, id as snapshot_id, load_raised,
};
use coven_database::test_support::{
    delete_circle, member, notes, publish_through, remove_device, text_key, TestStore, NOTES,
};
use coven_database::StoreDatabase;
use coven_database_base::{
    DbError, Lost, OldWrites, RemovalRule, Replacement, RowIdentity, SchemaError, SyncedTable,
};
use coven_database_domains::history::snapshot_view;
use coven_database_transactions::Migration;
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::loss::LossValues;
use coven_format::snapshot::SnapshotRecord;
use coven_format::value::Value;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::{Audience, ColumnValue, Operation, RowId};
use std::sync::Arc;

#[path = "undeclared_tables/deleted_circles.rs"]
mod deleted_circles;
#[path = "undeclared_tables/received.rs"]
mod received;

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

/// The tables the app declares once it stops syncing `rows` and `pins`.
fn stopped() -> Vec<SyncedTable> {
    let mut tables = notes();
    tables
        .push(SyncedTable::new("boards", RowIdentity::IndependentUuid).audience_column("audience"));
    tables
}

/// The migrations once a breaking one stops syncing `rows` and `pins`, which
/// the database keeps.
fn stopping() -> Vec<Migration> {
    let mut later = migrations();
    later.push(Migration::breaking(3, "stop syncing", "", OldWrites::Drop, all()));
    later
}

/// The same, and then one that syncs them again.
fn syncing_again() -> Vec<Migration> {
    let mut later = stopping();
    later.push(Migration::breaking(4, "sync again", "", OldWrites::Drop, stopped()));
    later
}

/// The store opened by the app that stopped syncing `rows` and `pins`.
async fn open_stopped(store: &TestStore) -> StoreDatabase {
    store.builder(stopped(), stopping()).open().await.unwrap()
}

/// The store opened by the app that syncs them again.
async fn open_syncing_again(store: &TestStore) -> StoreDatabase {
    store.builder(all(), syncing_again()).open().await.unwrap()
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
/// that doesn't sync, so a pin of the circle's board goes by its foreign key's
/// cascade and a local pin's reference to it becomes NULL.
#[tokio::test]
async fn a_circle_deletion_applies_after_a_migration_stopped_a_table() {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    write(&db, pin(22, None, Some(10))).await;
    write(&db, pin(23, Some(10), None)).await;
    assert!(records(&db).is_empty(), "{:?}", records(&db));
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
    assert!(records(&db).is_empty());
    db.close().await.unwrap();
}

/// The same, with the writes of the two tables still queued when the migration
/// stops them, and the deletion applies, or a member's removal: the queue folds
/// them again, and then sends them, and nothing of them merges.
async fn queued_writes_of_the_tables_fold_and_send(change: Change) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    let before = app_rows(&db);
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
    let shown = app_rows(&db);
    publish_through(&db, u64::MAX).await.unwrap();
    assert!(coven_database::test_support::records(&db).is_empty());
    assert_eq!(app_rows(&db), shown);
    assert!(records(&db).iter().all(|record| record.starts_with("lost ")), "{:?}", records(&db));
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
    queued_writes_of_the_tables_fold_and_send;
    after_a_circle_deletion(Change::Deletion);
    after_a_removal(Change::Removal);
    after_a_members_removal(Change::MemberRemoval);
}

/// The store's snapshot has no row of a table that a migration stopped, not even
/// one that the device synced before. A second device at that version loads it,
/// and deleting a row of the table in the app changes nothing about the next
/// snapshot.
#[tokio::test]
async fn a_snapshot_after_the_stop_has_no_row_of_the_table() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = synced(&a_store).await;
    fill(&a).await;
    publish_through(&a, u64::MAX).await.unwrap();
    a.close().await.unwrap();
    let a = open_stopped(&a_store).await;
    // The migration's raise is published, so the device writes snapshots
    // again.
    publish_through(&a, u64::MAX).await.unwrap();
    a.discard_raise_capture(Audience::Store, 3).await.unwrap();
    let merged = |records: Vec<SnapshotRecord>| {
        let mut rows: Vec<_> = records
            .into_iter()
            .filter_map(|record| match record {
                SnapshotRecord::Merge(merge) => Some(merge.state.row().table.clone()),
                SnapshotRecord::Creation(creation) => Some(creation.row.table),
                _ => None,
            })
            .filter(|table| table == "rows" || table == "pins")
            .collect();
        rows.sort();
        rows
    };
    let (_, first) = decode(&capture(&a, snapshot_id(Audience::Store)).await);
    assert_eq!(merged(first.clone()), Vec::<String>::new());

    let b = synced(&b_store).await;
    b.close().await.unwrap();
    let b = open_stopped(&b_store).await;
    load_raised(&b, &frames(&a, Audience::Store).await).await;

    write(&a, format!("DELETE FROM rows WHERE id='{}'", id(1))).await;
    let (_, second) = decode(&capture(&a, snapshot_id(Audience::Store)).await);
    assert_eq!(second, first);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Load the store's snapshot `snapshot` into `db`, with a circle that has
/// nothing through the same slot.
async fn load(
    db: &StoreDatabase,
    snapshot: coven_database::test_support::snapshots::SnapshotFrames,
) -> Result<(), DbError> {
    let covers = decode(&snapshot).0.through;
    let mut reload = coven_database::test_support::reload::<_, std::io::Empty>(
        db,
        vec![snapshot.input()],
        vec![],
        Arc::new(coven_database::test_utils::TestAuthorship),
    )
    .await;
    reload.snapshots.push(coven_database_transactions::SnapshotSource::Empty(circle(), covers));
    db.load_snapshots::<coven_database::test_support::pending::Record, _>(reload, None)
        .await
        .map(|_| ())
}

fn count(db: &StoreDatabase, query: &str) -> i64 {
    db.inspect_writer(|db, _| db.query_row(query, [], |r| r.get(0)).unwrap())
}

/// The number of the last write in this device's queue.
fn last_queued(db: &StoreDatabase) -> u64 {
    coven_database::test_support::records(db).last().unwrap().header.position.number
}

/// This device's edit of a row was queued when a migration stopped syncing the
/// table, and the circle stays in this device's own state. A load of the store
/// after the edit has landed, and its entry has gone, gives the edit no verdict.
#[tokio::test]
async fn a_load_gives_a_landed_edit_of_a_stopped_table_no_verdict() {
    let store = TestStore::new();
    let db = synced(&store).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    let edit = last_queued(&db);
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    publish_through(&db, u64::MAX).await.unwrap();
    // With no other device that can still write, a later write of this one lets
    // coven forget the edit's entry.
    write(&db, "INSERT INTO notes(id,title) VALUES('later','later')".into()).await;
    let later = coven_database::test_support::records(&db).pop().unwrap();
    let alone = coven_database::Writers::new([(store.device(), None)].into());
    db.receive_among(later.into(), alone).await.unwrap();
    let number = format!("X'{edit:016X}'");
    let entry = format!("SELECT count(*) FROM _coven_writes WHERE number={number}");
    assert_eq!(count(&db, &entry), 0);
    let captured = format!("SELECT count(*) FROM _coven_captured_changes WHERE number={number}");
    assert_eq!(count(&db, &captured), 1);
    load_an_empty_store(&db).await;
    assert_eq!(count(&db, &format!("{captured} AND refused<>saw")), 0);
    db.close().await.unwrap();
}

/// A shared trigger copies a row's `a` into a note.
const COPIED: &str = "; CREATE TRIGGER copied AFTER UPDATE ON rows WHEN NOT coven_applying() BEGIN UPDATE notes SET title=new.a WHERE id='copy'; END";

/// The device's queue has an edit of a row whose insert has landed, made
/// before a migration stopped `rows`, with the note's change that a shared
/// trigger made in it. An admin slot folds the queue again, and then the edit
/// lands: the note's change is accepted both times, and nothing is listed as
/// lost.
#[tokio::test]
async fn a_queued_edit_of_a_stopped_table_keeps_the_rest_of_its_write() {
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
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "stop syncing", "", OldWrites::Drop, triggered()));
    let db = store.builder(stopped(), later).open().await.unwrap();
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
    assert_eq!((title(&db), lost(&db)), ("2".into(), 0));
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!((title(&db), lost(&db)), ("2".into(), 0));
    db.close().await.unwrap();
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

/// What the migration that stops the tables does with a write made before it.
#[derive(Clone, Copy)]
enum OldWrite {
    Dropped,
    Converted,
}

/// What a breaking migration does with a write made before it.
fn handling(old_writes: OldWrite) -> OldWrites {
    match old_writes {
        OldWrite::Dropped => OldWrites::Drop,
        // No converter runs over a change that coven leaves out.
        OldWrite::Converted => OldWrites::Convert(Arc::new(|change| {
            assert_eq!(change.table, "notes");
            Ok(())
        })),
    }
}

/// The migrations once a breaking one stops the tables, with `old_writes`, and
/// once a later one syncs them again if `since` says so.
fn retitled(old_writes: OldWrite, since: Since) -> Vec<Migration> {
    let breaking = |version, tables| {
        let sql = "UPDATE notes SET title=title";
        Migration::breaking(version, "retitle", sql, handling(old_writes), tables)
    };
    let mut later = migrations();
    later.push(breaking(3, all()));
    match since {
        Since::Stopped => {}
        Since::SyncedAgain => later.push(breaking(4, stopped())),
        Since::Dropped => later.push(Migration::breaking(
            4,
            "drop",
            "DROP TABLE pins; DROP TABLE rows",
            handling(old_writes),
            stopped(),
        )),
    }
    later
}

/// What has happened to the stopped tables when the old write applies.
#[derive(Clone, Copy)]
enum Since {
    Stopped,
    SyncedAgain,
    Dropped,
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

/// A write of a row of `rows` made before the migration that stops it, which
/// another device sends at the old version or this device queued: coven keeps
/// nothing of it and changes no row of the app's table, also once the table
/// syncs again or is dropped, and the rest of the write applies as the
/// migrations say of an old write.
async fn an_old_write_leaves_a_stopped_table(old_writes: OldWrite, since: Since) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    publish_through(&db, u64::MAX).await.unwrap();
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    write(&db, row(4, Audience::Store, "four", None)).await;
    db.close().await.unwrap();
    let db = store.builder(stopped(), retitled(old_writes, Since::Stopped)).open().await.unwrap();
    let db = match since {
        Since::Stopped => db,
        Since::SyncedAgain | Since::Dropped => {
            db.close().await.unwrap();
            let tables = match since {
                Since::SyncedAgain => all(),
                Since::Stopped | Since::Dropped => stopped(),
            };
            store.builder(tables, retitled(old_writes, since)).open().await.unwrap()
        }
    };
    let rows = |db: &StoreDatabase| match since {
        Since::Stopped | Since::SyncedAgain => app_rows(db),
        Since::Dropped => Vec::new(),
    };
    let shown = rows(&db);
    // The run that dropped the records made past changes of its own, which
    // later slots can forget. The old writes add none.
    let past = past_changes(&db);
    publish_through(&db, u64::MAX).await.unwrap();
    db.receive(insert_with_note().into()).await.unwrap();
    assert_eq!(rows(&db), shown);
    let lost = "SELECT count(*) FROM _coven_lost WHERE table_name IN ('rows','pins')";
    assert_eq!(count(&db, lost), 0);
    assert!(past_changes(&db).is_subset(&past), "{:?}", past_changes(&db));
    let noted = i64::from(matches!(old_writes, OldWrite::Converted));
    assert_eq!(count(&db, "SELECT count(*) FROM notes WHERE title='ben'"), noted);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    an_old_write_leaves_a_stopped_table;
    across_a_migration_that_drops_old_writes(OldWrite::Dropped, Since::Stopped);
    across_a_migration_that_converts_them(OldWrite::Converted, Since::Stopped);
    once_the_table_syncs_again(OldWrite::Converted, Since::SyncedAgain);
    once_the_table_is_dropped_by_migrations_that_drop_old_writes(OldWrite::Dropped, Since::Dropped);
    once_the_table_is_dropped_by_migrations_that_convert_them(OldWrite::Converted, Since::Dropped);
}

/// Which releases a device runs of the one that stops syncing `rows` and the
/// one that syncs it again.
#[derive(Clone, Copy)]
enum Releases {
    Both,
    /// It skips the release with the stop, and runs both migrations at once.
    TheLaterOne,
}

/// A queued insert and a queued edit of a row, made before a migration stopped
/// `rows`, are still queued when a later one syncs it again: the row stays as
/// the app has it.
async fn a_table_syncs_again_while_writes_from_before_the_stop_are_queued(releases: Releases) {
    let store = TestStore::new();
    let db = synced(&store).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    let inserted = last_queued(&db);
    write(&db, format!("UPDATE rows SET a=2 WHERE id='{}'", id(1))).await;
    db.close().await.unwrap();
    if let Releases::Both = releases {
        let db = open_stopped(&store).await;
        remove_device(&db, DeviceId(101)).await;
        publish_through(&db, inserted).await.unwrap();
        db.close().await.unwrap();
    }
    let db = open_syncing_again(&store).await;
    remove_device(&db, DeviceId(102)).await;
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(app_rows(&db), [format!("rows {} store one -", id(1))]);
    assert_eq!(count(&db, "SELECT a FROM rows"), 2);
    assert_eq!(count(&db, "SELECT count(*) FROM _coven_lost"), 0);
    write(&db, format!("UPDATE rows SET audience='{}' WHERE id='{}'", circle(), id(1))).await;
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_table_syncs_again_while_writes_from_before_the_stop_are_queued;
    on_a_device_with_each_release(Releases::Both);
    on_a_device_that_skipped_the_release_with_the_stop(Releases::TheLaterOne);
}

/// A row with a queued insert that a removal rule hides has its values only in
/// its lost value, which the migration that stops the table freezes. It stays
/// through an admin slot and the landing of the insert.
#[tokio::test]
async fn a_hidden_row_with_a_queued_write_keeps_its_lost_value() {
    let store = TestStore::new();
    let db = synced(&store).await;
    write(&db, row(1, Audience::Store, "one", None)).await;
    db.receive(insert(Audience::Store).into()).await.unwrap();
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    let lost = "SELECT count(*) FROM _coven_lost WHERE table_name='rows'";
    assert_eq!(count(&db, lost), 1);
    remove_device(&db, DeviceId(102)).await;
    assert_eq!(count(&db, lost), 1);
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(count(&db, lost), 1);
    db.close().await.unwrap();
    let db = open_syncing_again(&store).await;
    assert_eq!(app_rows(&db).len(), 1);
    assert_eq!(count(&db, lost), 1);
    db.close().await.unwrap();
}

/// What happens after the migration stops a table that has a refused edit.
#[derive(Clone, Copy)]
enum Then {
    NothingElse,
    /// A breaking migration of another table.
    AnotherTableMigrates,
    /// A load replaces the store's records.
    TheStoreLoads,
    /// The migration renames the table as it stops it, and a load replaces the
    /// store's records once the edit has landed.
    TheRenamedTableLoads,
    /// The table syncs again once the edit has landed, and a load replaces the
    /// store's records.
    TheTableSyncsAgain,
}

/// coven refused this device's unsent edit of a row, and a migration then stops
/// syncing the table: the lost value that has the edit's value stays, since no
/// fold would record it again, through an admin slot and the edit's landing.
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
    let rename = match then {
        Then::TheRenamedTableLoads => "ALTER TABLE rows RENAME TO old_rows",
        _ => "",
    };
    let mut later = migrations();
    later.push(Migration::breaking(3, "stop syncing", rename, OldWrites::Drop, admins_rows()));
    let db = store.builder(stopped(), later.clone()).open().await.unwrap();
    let db = match then {
        Then::NothingElse
        | Then::TheStoreLoads
        | Then::TheRenamedTableLoads
        | Then::TheTableSyncsAgain => db,
        Then::AnotherTableMigrates => {
            db.close().await.unwrap();
            later.push(Migration::breaking(
                4,
                "another",
                "UPDATE notes SET title=title",
                OldWrites::Drop,
                stopped(),
            ));
            store.builder(stopped(), later.clone()).open().await.unwrap()
        }
    };
    assert_eq!(count(&db, lost), 1);
    if let Then::TheStoreLoads = then {
        load_an_empty_store(&db).await;
        assert_eq!(count(&db, lost), 1);
    }
    remove_device(&db, DeviceId(101)).await;
    assert_eq!(count(&db, lost), 1);
    publish_through(&db, u64::MAX).await.unwrap();
    assert_eq!(count(&db, lost), 1);
    let db = match then {
        Then::TheTableSyncsAgain => {
            db.close().await.unwrap();
            later.push(Migration::breaking(4, "sync again", "", OldWrites::Drop, stopped()));
            store.builder(admins_rows(), later).open().await.unwrap()
        }
        _ => db,
    };
    if let Then::TheRenamedTableLoads | Then::TheTableSyncsAgain = then {
        load_an_empty_store(&db).await;
        assert_eq!(count(&db, lost), 1);
    }
    db.close().await.unwrap();
}

/// Replace the store's records by those of a store with nothing, at the slot
/// the device has applied.
async fn load_an_empty_store(db: &StoreDatabase) {
    let mut reload = coven_database::test_support::reload::<std::io::Empty, std::io::Empty>(
        db,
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
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_queued_edit_keeps_its_lost_value;
    with_no_later_migration(Then::NothingElse);
    through_a_migration_of_another_table(Then::AnotherTableMigrates);
    through_a_load_of_the_store(Then::TheStoreLoads);
    through_a_load_once_the_edit_lands_and_the_table_is_renamed(Then::TheRenamedTableLoads);
    through_a_load_once_the_table_syncs_again(Then::TheTableSyncsAgain);
}

/// Give this device's member `role` in an admin slot.
async fn set_role(db: &StoreDatabase, role: MemberRole) {
    let mut state = db.store_state().await.unwrap();
    state.members.get_mut(&member(1)).unwrap().role = role;
    db.admin_fixture(StoreChange::ChangeRole { member: member(1), role }, state, None)
        .await
        .unwrap();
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
        snapshot_view::gather(db, call, schema, &removals, &Audience::Store).unwrap();
        snapshot_view::losses(db, &Audience::Store, |loss| {
            losses.push(loss);
            Ok::<_, coven_database_base::DbError>(())
        })
        .unwrap();
        snapshot_view::forget_gathered(db).unwrap();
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
    let mut stops_all = migrations();
    stops_all.push(Migration::breaking(3, "stop syncing", "", OldWrites::Drop, all()));
    let db = store.builder(notes(), stops_all.clone()).open().await.unwrap();
    write(&db, pin(22, Some(11), Some(10))).await;
    write(&db, row(5, Audience::Store, "five", Some(2))).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    let mut later = stops_all;
    later.push(Migration::breaking(4, "sync again", "", OldWrites::Drop, notes()));
    let db = store.builder(all(), later).open().await.unwrap();
    let mut shown = store_only();
    shown.push(format!("pins {} {} -", id(22), id(11)));
    shown.sort();
    assert_eq!(app_rows(&db), shown);
    db.close().await.unwrap();
}
