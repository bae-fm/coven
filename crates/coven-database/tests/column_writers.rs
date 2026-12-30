//! Which write set each column of a row: the generation's own write by the
//! generation's set of columns, and another write by an entry of the cell's own.
//! Each test compares a row's state as coven reads it back with the state that
//! the merge returned.

use coven_database::test_support::snapshots::{frames, load_one};
use coven_database::test_support::{count, records, sql, store_row, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::internal_schema::CELL_WRITERS_SQL;
use coven_database_base::{OldWrites, RowIdentity, SyncedTable};
use coven_database_domains::merge::merge_store::MergeStore;
use coven_database_transactions::Migration;
use coven_format::value::Value;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::SequentialIds;
use coven_merge::{Audience, ColumnValue, ForeignKey, RowId, RowState, Timestamp, WriteId};
use std::collections::BTreeMap;

const SCHEMA: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,a TEXT,b TEXT,d TEXT)";

fn tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("rows", RowIdentity::SharedKey)]
}

fn first() -> Migration {
    Migration::addition(1, "rows", SCHEMA)
}

fn added() -> Vec<Migration> {
    vec![first(), Migration::addition(2, "added", "ALTER TABLE rows ADD COLUMN c TEXT")]
}

/// `row` as `db` reads it from its records.
fn state(db: &StoreDatabase, row: &RowId) -> RowState<Value> {
    db.inspect_writer_schema(|db, call, schema| {
        MergeStore::from_schema(db, call, &schema.schema).row(row).unwrap().state
    })
}

/// The write that set each cell of `state`.
fn writers(state: &RowState<Value>) -> BTreeMap<String, WriteId> {
    state.cells().iter().map(|(name, cell)| (name.clone(), cell.write)).collect()
}

fn set(cells: &[(&str, WriteId)]) -> BTreeMap<String, WriteId> {
    cells.iter().map(|(name, write)| ((*name).to_owned(), *write)).collect()
}

/// Apply `write` on `db`, which then reads each row the write changes as the
/// merge returned it.
async fn receive(db: &StoreDatabase, write: WriteRecord) {
    let merged = db.inspect_writer_schema(|db, call, schema| {
        MergeStore::from_schema(db, call, &schema.schema).apply(&write).unwrap()
    });
    db.receive(write.into()).await.unwrap();
    for (row, update) in merged {
        assert_eq!(state(db, &row), update.state);
    }
}

/// `db`'s rows on a new device of `migrations` that loads their snapshot, and
/// that reads each of `rows` as `db` does.
async fn loaded(
    db: &StoreDatabase,
    migrations: Vec<Migration>,
    rows: &[&RowId],
) -> (TestStore, StoreDatabase) {
    let snapshot = frames(db, Audience::Store).await;
    let store = TestStore::new();
    let target = store.builder(tables(), migrations).open().await.unwrap();
    let (id, prefix, input) = snapshot.input();
    load_one(&target, id, prefix, input).await.unwrap();
    for row in rows {
        assert_eq!(state(&target, row), state(db, row));
    }
    (store, target)
}

#[tokio::test]
async fn a_cell_has_an_entry_once_another_write_sets_it() {
    let cells = format!("{CELL_WRITERS_SQL} w");
    let (r, s) = (store_row("rows", "r"), store_row("rows", "s"));
    let store = TestStore::new();
    let db = store.schema(tables(), SCHEMA).await.unwrap();
    sql(&db, "INSERT INTO rows VALUES('r','1','1','1')").await.unwrap();
    sql(&db, "INSERT INTO rows VALUES('s','1','1','1')").await.unwrap();
    assert_eq!(count(&db, "_coven_cells"), 0);
    sql(&db, "UPDATE rows SET a='2' WHERE id='r'").await.unwrap();
    assert_eq!(count(&db, "_coven_cells"), 1);
    // Both inserts share one set of the table's four columns.
    assert_eq!(count(&db, "_coven_column_sets"), 4);

    let writes = records(&db);
    let [made, other, edit] = [0, 1, 2].map(|n| writes[n].header.position);
    assert_eq!(
        writers(&state(&db, &r)),
        set(&[("id", made), ("a", edit), ("b", made), ("d", made)])
    );
    assert_eq!(
        writers(&state(&db, &s)),
        set(&[("id", other), ("a", other), ("b", other), ("d", other)])
    );

    let receiver_store = TestStore::new();
    let receiver = receiver_store.schema(tables(), SCHEMA).await.unwrap();
    for write in writes {
        receive(&receiver, write).await;
    }
    for row in [&r, &s] {
        assert_eq!(state(&receiver, row), state(&db, row));
    }
    let (_copy_store, copy) = loaded(&receiver, vec![first()], &[&r, &s]).await;
    assert_eq!(count(&copy, "_coven_cells"), 1);

    // The deleted generation has no cell, and the next starts with no entry.
    sql(&db, "DELETE FROM rows WHERE id='r'").await.unwrap();
    assert_eq!(count(&db, &cells), 4, "the cells of the other row");
    sql(&db, "INSERT INTO rows VALUES('r','3','3','3')").await.unwrap();
    assert_eq!(count(&db, "_coven_cells"), 0);
    for write in records(&db).split_off(3) {
        receive(&receiver, write).await;
    }
    assert_eq!(state(&receiver, &r), state(&db, &r));
    for db in [db, receiver, copy] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_row_has_no_cell_for_a_column_added_after_its_insert() {
    let row = store_row("rows", "r");
    let source_store = TestStore::new();
    let source = source_store.schema(tables(), SCHEMA).await.unwrap();
    sql(&source, "INSERT INTO rows VALUES('r','1','1','1')").await.unwrap();
    let store = TestStore::new();
    let db = store.builder(tables(), vec![first()]).open().await.unwrap();
    receive(&db, records(&source).remove(0)).await;
    let before = state(&db, &row);
    db.close().await.unwrap();

    let db = store.builder(tables(), added()).open().await.unwrap();
    assert_eq!(state(&db, &row), before);
    let (_copy_store, copy) = loaded(&db, added(), &[&row]).await;

    sql(&copy, "UPDATE rows SET c='2'").await.unwrap();
    let edit = records(&copy).last().unwrap().header.position;
    let mut edited = writers(&before);
    edited.insert("c".into(), edit);
    assert_eq!(writers(&state(&copy, &row)), edited);
    for db in [source, db, copy] {
        db.close().await.unwrap();
    }
}

/// A device that has the row `r` from two inserts. The one with the earlier
/// timestamp arrived last and took the generation. The other set each column of
/// the first schema, so the earlier one's are those that `migrations` added.
async fn contested(migrations: Vec<Migration>) -> (TestStore, StoreDatabase) {
    let ids = SequentialIds::new();
    let stores = [(); 2].map(|()| TestStore::with_ids(&ids));
    let ana = stores[0].schema(tables(), SCHEMA).await.unwrap();
    let ben = stores[1].builder(tables(), migrations.clone()).open().await.unwrap();
    sql(&ana, "INSERT INTO rows VALUES('r','ana','ana','ana')").await.unwrap();
    sql(&ben, "INSERT INTO rows(id,a,b,d) VALUES('r','ben','ben','ben')").await.unwrap();
    let later = records(&ana).pop().unwrap();
    let mut early = records(&ben).pop().unwrap();
    early.header.timestamp = Timestamp::new(
        later.header.timestamp.milliseconds() - 1,
        0,
        early.header.timestamp.device(),
    )
    .unwrap();
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
    let (won, took) = (later.header.position, early.header.position);
    let store = TestStore::with_ids(&ids);
    let db = store.builder(tables(), migrations).open().await.unwrap();
    receive(&db, later).await;
    receive(&db, early).await;
    let row = state(&db, &store_row("rows", "r"));
    assert_eq!(row.generations()[&1], took);
    for (name, write) in writers(&row) {
        assert_eq!(write, if name == "c" { took } else { won }, "{name}");
    }
    assert_eq!(count(&db, "_coven_cells"), 4);
    (store, db)
}

async fn a_late_insert_takes_the_generation(migrations: Vec<Migration>, cells: usize) {
    let row = store_row("rows", "r");
    let (_store, db) = contested(migrations.clone()).await;
    assert_eq!(state(&db, &row).cells().len(), cells);
    let (_copy_store, copy) = loaded(&db, migrations, &[&row]).await;
    for db in [db, copy] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_late_insert_takes_the_generation;
    a_late_insert_takes_the_generation_and_loses_each_cell(vec![first()], 4);
    a_late_insert_takes_the_generation_and_wins_a_column_the_other_app_lacked(added(), 5);
}

/// A set that loses its last column leaves no row to the set that takes its id.
#[tokio::test]
async fn a_row_keeps_its_cells_when_a_new_set_takes_its_sets_id() {
    let row = store_row("rows", "r");
    // The generation's write set `c` alone.
    let (store, db) = contested(added()).await;
    let before = state(&db, &row);
    db.close().await.unwrap();
    let ids = "(SELECT DISTINCT id FROM _coven_column_sets)";
    let mut migrations = added();
    migrations.push(Migration::breaking(
        3,
        "drop c",
        "ALTER TABLE rows DROP COLUMN c",
        OldWrites::Drop,
        tables(),
    ));
    // A device runs the migrations that wait at one open as one write, which
    // would set the added column's cell.
    store.builder(tables(), migrations.clone()).open().await.unwrap().close().await.unwrap();
    migrations.push(Migration::addition(4, "add e", "ALTER TABLE rows ADD COLUMN e TEXT"));
    let db = store.builder(tables(), migrations).open().await.unwrap();
    assert_eq!(count(&db, ids), 1);
    sql(&db, "INSERT INTO rows VALUES('s','1','1','1','1')").await.unwrap();
    assert_eq!(count(&db, ids), 2);
    let kept = before.map_schema(row.clone(), |name, value| (name != "c").then_some((name, value)));
    assert_eq!(state(&db, &row), kept);
    db.close().await.unwrap();
}

/// A reference that reads NULL keeps the value it was given. The value and the
/// column's place in its set follow the column through each way in which a
/// migration moves it.
#[tokio::test]
async fn the_sets_and_written_values_follow_moved_columns() {
    let synced = |children| {
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new(children, RowIdentity::SharedKey),
        ]
    };
    let mut migrations = vec![Migration::addition(
        1,
        "references",
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL,note TEXT)",
    )];
    let ids = SequentialIds::new();
    let stores = [(); 2].map(|()| TestStore::with_ids(&ids));
    let ana = stores[0].builder(synced("children"), migrations.clone()).open().await.unwrap();
    let ben = stores[1].builder(synced("children"), migrations.clone()).open().await.unwrap();
    sql(&ana, "INSERT INTO parents VALUES('p')").await.unwrap();
    sql(&ana, "INSERT INTO children VALUES('r','p','1')").await.unwrap();
    for write in records(&ana) {
        ana.receive(write.clone().into()).await.unwrap();
        ben.receive(write.into()).await.unwrap();
    }
    // Two edits of `note` at once: one is lost, and its loss names the column.
    sql(&ben, "UPDATE children SET note='ben'").await.unwrap();
    sql(&ana, "UPDATE children SET note='ana'").await.unwrap();
    receive(&ana, records(&ben).pop().unwrap()).await;
    assert_eq!(ana.lost_values().await.unwrap().len(), 1);
    // The parent goes, and the reference reads NULL.
    sql(&ana, "INSERT INTO children VALUES('s','p','1')").await.unwrap();
    sql(&ben, "DELETE FROM parents").await.unwrap();
    receive(&ana, records(&ben).pop().unwrap()).await;
    let mut before = state(&ana, &store_row("children", "s"));
    assert_eq!(before.cells()["parent"].value.value, Value::Text("p".into()));
    assert_eq!(count(&ana, "_coven_written_values"), 1);
    ana.close().await.unwrap();
    ben.close().await.unwrap();

    for (version, statement, table, column, values) in [
        // A frozen loss keeps the dropped column's record.
        (2, "ALTER TABLE children DROP COLUMN note", "children", "parent", 1),
        // The reference takes the dropped column's record with its name.
        (3, "ALTER TABLE children RENAME COLUMN parent TO note", "children", "note", 1),
        // And leaves it to the loss that names it.
        (4, "ALTER TABLE children RENAME COLUMN note TO root", "children", "root", 1),
        (5, "ALTER TABLE children RENAME TO items", "items", "root", 1),
        (
            6,
            "CREATE TABLE rebuilt(id TEXT NOT NULL PRIMARY KEY); INSERT INTO rebuilt SELECT id FROM items; DROP TABLE items; ALTER TABLE rebuilt RENAME TO items",
            "items",
            "",
            0,
        ),
    ] {
        let earlier = if version == 6 { "items" } else { "children" };
        migrations.push(Migration::breaking(
            version,
            "columns",
            statement,
            OldWrites::Drop,
            synced(earlier),
        ));
        let row = store_row(table, "s");
        let kept = before.map_schema(row.clone(), |name, value| match name.as_str() {
            "id" => Some((name, value)),
            "note" if version == 2 => None,
            _ if column.is_empty() => None,
            _ => {
                let parents = value.parents.into_values().map(|parent| {
                    (ForeignKey::new([column], "parents", ["id"]), parent)
                });
                Some((
                    column.to_owned(),
                    ColumnValue { value: value.value, parents: parents.collect() },
                ))
            }
        });
        let db = stores[0].builder(synced(table), migrations.clone()).open().await.unwrap();
        assert_eq!(state(&db, &row), kept, "version {version}");
        assert_eq!(count(&db, "_coven_written_values"), values, "version {version}");
        db.close().await.unwrap();
        before = kept;
    }
}
