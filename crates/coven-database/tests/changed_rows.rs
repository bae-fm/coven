//! Which rows a slot marks as changed since the newest ordinary snapshot of
//! their audience, and which marks go (§16.1).

use coven_database::test_support::pending::Record;
use coven_database::test_support::snapshots::{frames, id as snapshot_id, load_raised, stream};
use coven_database::test_support::{member, notes, records, reload, sql, TestStore, NOTES};
use coven_database::test_utils::{idle_writers, TestAuthorship};
use coven_database::StoreDatabase;
use coven_database_base::{DbError, OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::{IncomingSlot, Migration, SlotContent};
use coven_format::admin::SnapshotFileId;
use coven_format::floor::OriginalSlot;
use coven_format::key::decode_key;
use coven_format::sequence::{Purpose, SlotHeader, SnapshotContent, SnapshotFile};
use coven_format::test_utils::announced;
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::Audience;
use std::sync::Arc;

const TABLES: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL,body TEXT NOT NULL DEFAULT ''); CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY,label TEXT NOT NULL)";

fn tables(names: &[&str]) -> Vec<SyncedTable> {
    names.iter().map(|name| SyncedTable::new(*name, RowIdentity::SharedKey)).collect()
}

/// Each mark of `db`: the table's name, the row's id and the slot.
fn marks(db: &StoreDatabase) -> Vec<(String, String, u64)> {
    db.inspect_writer(|sql, _| {
        sql.query("SELECT table_name,key,slot FROM _coven_changed_rows ORDER BY 1,2", [], |r| {
            Ok((r.get(0)?, r.get::<_, Vec<u8>>(1)?, r.get::<_, [u8; 8]>(2)?))
        })
        .unwrap()
        .into_iter()
        .map(|(table, key, slot)| (table, id(&key), u64::from_be_bytes(slot)))
        .collect()
    })
}

/// The text of a one-column key.
fn id(key: &[u8]) -> String {
    match decode_key(key).unwrap().as_slice() {
        [coven_format::value::Value::Text(id)] => id.clone(),
        other => panic!("{other:?}"),
    }
}

fn mark(table: &str, id: &str, slot: u64) -> (String, String, u64) {
    (table.into(), id.into(), slot)
}

/// `from`'s last write lands in `to`'s next slot, which this gives.
async fn deliver_last(from: &StoreDatabase, to: &StoreDatabase) -> u64 {
    to.receive(records(from).last().unwrap().clone().into()).await.unwrap();
    to.applied_slot().await.unwrap()
}

/// The accepted announcement in `slot` of an ordinary snapshot of the store: a
/// whole file through `whole` and a file of the slots after it through `covers`.
fn announcement<W>(slot: u64, whole: u64, covers: u64) -> IncomingSlot<W> {
    let slot = coven_merge::slot(slot);
    let device = DeviceId(900);
    let mut accepted = announced(
        SnapshotFileId { audience: Audience::Store, device, number: 1 },
        covers,
        Purpose::Ordinary,
    );
    let last = accepted.files()[0].clone();
    accepted.content = SnapshotContent::Ordinary(vec![
        SnapshotFile { through: whole, ..last.clone() },
        SnapshotFile { number: 2, after: whole, ..last },
    ]);
    IncomingSlot {
        digest: [9; 32],
        slot,
        header: SlotHeader { device, claim: 1, author: member(1), after: slot.get() - 1 },
        content: SlotContent::Announcement {
            original: OriginalSlot { slot, object: vec![9; 10] },
            accepted: Some(accepted),
        },
    }
}

/// A slot marks the rows that its write names: an insert's, a delete's, and an
/// edit's that loses to one it hadn't read. A write that waits here marks none.
/// An announcement deletes the marks through the end of its whole file.
#[tokio::test]
async fn a_slot_marks_each_row_its_write_names() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..2).map(|_| TestStore::with_ids(&ids)).collect();
    let a = stores[0].schema(notes(), NOTES).await.unwrap();
    let b = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes(id,title,body) VALUES('m','m',''),('n','n','')").await.unwrap();
    assert!(marks(&a).is_empty(), "a waiting write marks nothing");
    let first = deliver_last(&a, &b).await;
    assert_eq!(marks(&b), [mark("notes", "m", first), mark("notes", "n", first)]);

    sql(&a, "UPDATE notes SET title='from a' WHERE id='n'").await.unwrap();
    sql(&b, "UPDATE notes SET title='from b' WHERE id='n'").await.unwrap();
    let own = deliver_last(&b, &b).await;
    assert_eq!(marks(&b), [mark("notes", "m", first), mark("notes", "n", own)]);
    let lost = deliver_last(&a, &b).await;
    assert_eq!(b.lost_values().await.unwrap().len(), 1);
    assert_eq!(marks(&b), [mark("notes", "m", first), mark("notes", "n", lost)]);

    sql(&a, "DELETE FROM notes WHERE id='m'").await.unwrap();
    let deleted = deliver_last(&a, &b).await;
    assert_eq!(marks(&b), [mark("notes", "m", deleted), mark("notes", "n", lost)]);
    b.dismiss_lost_values(&b.lost_values().await.unwrap()).await.unwrap();
    let dismissed = deliver_last(&b, &b).await;
    assert_eq!(marks(&b), [mark("notes", "m", deleted), mark("notes", "n", dismissed)]);

    b.apply_slot::<Record, std::io::Empty, _>(
        announcement(dismissed + 1, deleted, dismissed),
        member(1),
        idle_writers(),
        || Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(marks(&b), [mark("notes", "n", dismissed)]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A load deletes the marks of the audience that it replaces. The writes that it
/// replays after the snapshot mark their rows, and an ordinary announcement that
/// it replays deletes the marks through the end of its whole file.
#[tokio::test]
async fn a_load_marks_only_what_no_announced_snapshot_covers() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..2).map(|_| TestStore::with_ids(&ids)).collect();
    let a = stores[0].schema(notes(), NOTES).await.unwrap();
    let b = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes(id,title,body) VALUES('m','m',''),('n','n',''),('o','o','')")
        .await
        .unwrap();
    let first = deliver_last(&a, &b).await;
    assert_eq!(marks(&b).len(), 3);
    let snapshot = frames(&a, Audience::Store).await;
    let load = |writes| {
        reload(
            &b,
            vec![(
                snapshot_id(Audience::Store),
                snapshot.prefix.clone(),
                std::io::Cursor::new(snapshot.concat()),
            )],
            writes,
            Arc::new(TestAuthorship),
        )
    };
    b.load_snapshots::<Record, _>(load(Vec::new()).await, None).await.unwrap();
    assert!(marks(&b).is_empty());

    let mut writes = Vec::new();
    for edit in
        ["UPDATE notes SET title='new' WHERE id='m'", "UPDATE notes SET title='new' WHERE id='n'"]
    {
        sql(&a, edit).await.unwrap();
        writes.push(stream(records(&a).last().unwrap()));
    }
    let mut later = load(writes).await;
    later.slots.push(announcement(first + 3, first + 1, first + 2));
    later.target = first + 3;
    b.load_snapshots::<Record, _>(later, None).await.unwrap();
    assert_eq!(marks(&b), [mark("notes", "n", first + 2)]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// After a raise that renames `notes`, a late write in the old shape and an
/// edit in the new one mark a row under both names, since what a write from
/// before the raise left of it has the old one. The raise's snapshot leaves no
/// mark.
#[tokio::test]
async fn a_renamed_tables_row_is_marked_under_both_names() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..3).map(|_| TestStore::with_ids(&ids)).collect();
    let old = stores[0].schema(notes(), NOTES).await.unwrap();
    let raising = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&old, "INSERT INTO notes(id,title,body) VALUES('n','n','')").await.unwrap();
    deliver_last(&old, &raising).await;
    raising.close().await.unwrap();
    let migrations = || {
        vec![
            Migration::addition(1, "notes", NOTES),
            Migration::breaking(
                2,
                "rename",
                "ALTER TABLE notes RENAME TO memos",
                OldWrites::Convert(Arc::new(|row| {
                    row.table = "memos".into();
                    Ok(())
                })),
                notes(),
            ),
        ]
    };
    let raising = stores[1].builder(tables(&["memos"]), migrations()).open().await.unwrap();
    let loaded = stores[2].builder(tables(&["memos"]), migrations()).open().await.unwrap();
    load_raised(&loaded, &frames(&raising, Audience::Store).await).await;
    assert!(marks(&loaded).is_empty());

    sql(&old, "UPDATE notes SET title='late'").await.unwrap();
    let late = deliver_last(&old, &loaded).await;
    assert_eq!(marks(&loaded), [mark("memos", "n", late), mark("notes", "n", late)]);
    let title = |db: &StoreDatabase| {
        let db = db.clone();
        async move {
            db.read(|sql| {
                Ok::<_, DbError>(
                    sql.query_row("SELECT title FROM memos", [], |r| r.get::<_, String>(0))?,
                )
            })
            .await
            .unwrap()
        }
    };
    assert_eq!(title(&loaded).await, "late");
    sql(&loaded, "UPDATE memos SET title='new'").await.unwrap();
    let new = deliver_last(&loaded, &loaded).await;
    assert_eq!(marks(&loaded), [mark("memos", "n", new), mark("notes", "n", new)]);
    for db in [old, raising, loaded] {
        db.close().await.unwrap();
    }
}

/// A dismissal of a loss that a dropped table left marks the row under the
/// table's old name, which no table of the dismissing write's version has.
#[tokio::test]
async fn a_dismissal_marks_the_row_as_its_loss_names_it() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..3).map(|_| TestStore::with_ids(&ids)).collect();
    let a = stores[0].schema(tables(&["notes", "tags"]), TABLES).await.unwrap();
    let b = stores[1].schema(tables(&["notes", "tags"]), TABLES).await.unwrap();
    sql(&a, "INSERT INTO tags VALUES('t','first')").await.unwrap();
    deliver_last(&a, &a).await;
    deliver_last(&a, &b).await;
    sql(&b, "UPDATE tags SET label='from b'").await.unwrap();
    sql(&a, "UPDATE tags SET label='from a'").await.unwrap();
    deliver_last(&b, &a).await;
    a.close().await.unwrap();
    let migrations = || {
        vec![
            Migration::addition(1, "tables", TABLES),
            Migration::breaking(
                2,
                "drop tags",
                "DROP TABLE tags",
                OldWrites::Drop,
                tables(&["notes", "tags"]),
            ),
        ]
    };
    let a = stores[0].builder(tables(&["notes"]), migrations()).open().await.unwrap();
    let loaded = stores[2].builder(tables(&["notes"]), migrations()).open().await.unwrap();
    load_raised(&loaded, &frames(&a, Audience::Store).await).await;
    let losses = loaded.lost_values().await.unwrap();
    assert_eq!(losses.len(), 1);
    loaded.dismiss_lost_values(&losses).await.unwrap();
    let slot = deliver_last(&loaded, &loaded).await;
    assert!(loaded.lost_values().await.unwrap().is_empty());
    assert_eq!(marks(&loaded), [mark("tags", "t", slot)]);
    for db in [a, b, loaded] {
        db.close().await.unwrap();
    }
}
