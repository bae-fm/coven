//! Loads of a snapshot that is made of several files: each row's records come
//! from the file that reaches furthest of those that list it (§16.2, §16.5).

use coven_database::test_support::lean::{insert, SCHEMA};
use coven_database::test_support::library::{app_rows, assert_installed, open, publish};
use coven_database::test_support::snapshots::{
    capture, decode, edit_cells, encode, file_after, file_beside, frames, id, load_files,
    load_raised_files, stream, SnapshotFrames,
};
use coven_database::test_support::{notes, records, sql, TestStore, NOTES};
use coven_database::test_utils::stage_plaintext;
use coven_database::StoreDatabase;
use coven_database_base::{DbError, OldWrites, RowIdentity, SnapshotError, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::admin::SnapshotFileId;
use coven_format::authorship::Evidence;
use coven_format::snapshot::SnapshotRecord;
use coven_format::value::Value;
use coven_foundation::id_source::{DeviceId, SequentialIds};
use coven_merge::Audience;
use std::sync::Arc;

/// Each mark of `db`'s store: the table's name, the row's key and the slot.
fn marks(db: &StoreDatabase) -> Vec<(String, Vec<u8>, u64)> {
    db.inspect_writer(|db, _| {
        db.query("SELECT table_name,key,slot FROM _coven_changed_rows ORDER BY 1,2", [], |r| {
            Ok((r.get(0)?, r.get(1)?, u64::from_be_bytes(r.get(2)?)))
        })
        .unwrap()
    })
}

/// A library that device a writes and takes three files of: a whole one, one of
/// the edits and an insert that follow, and one of a delete and of a row that
/// goes and comes back.
async fn three_files(a: &StoreDatabase) -> Vec<SnapshotFrames> {
    sql(
        a,
        "INSERT INTO releases VALUES('r1','One',NULL,NULL),('r2','Two',NULL,NULL),('r3','Three',NULL,NULL);
         INSERT INTO tracks(id,release_id,position,title) VALUES('t1','r1',1,'a'),('t2','r1',2,'b'),('t3','r2',1,'c')",
    )
    .await
    .unwrap();
    publish(a, &[a]).await;
    let whole = file_after(a, 0, 1).await;
    sql(a, "UPDATE tracks SET title='edited' WHERE id='t1'").await.unwrap();
    sql(a, "INSERT INTO files(id,track_id,path) VALUES('f1','t2','/one')").await.unwrap();
    publish(a, &[a]).await;
    let second = file_after(a, whole.prefix.through, 2).await;
    sql(a, "DELETE FROM releases WHERE id='r2'").await.unwrap();
    sql(a, "DELETE FROM releases WHERE id='r3'").await.unwrap();
    sql(a, "INSERT INTO releases VALUES('r3','Back',NULL,NULL)").await.unwrap();
    publish(a, &[a]).await;
    let third = file_after(a, second.prefix.through, 3).await;
    vec![whole, second, third]
}

/// Edit the records of `file`.
fn edit(file: &mut SnapshotFrames, change: impl FnOnce(&mut Vec<SnapshotRecord>)) {
    let (header, mut records) = decode(file);
    change(&mut records);
    *file = encode(header, records);
}

/// A device that loads three files has what one that read each slot has, marks
/// the rows that it took from the later two, and writes the next file from
/// those marks and the slots it applies: a third device loads the four. Device
/// b's edit of a track, made before the files were taken, lands after both
/// loads and is judged there as it is on device a.
#[tokio::test]
async fn a_device_that_loaded_files_writes_the_next_one() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
    let (a, b, c, d) = (
        open(&stores[0]).await,
        open(&stores[1]).await,
        open(&stores[2]).await,
        open(&stores[3]).await,
    );
    let mut files = three_files(&a).await;
    let whole = files[0].clone();
    load_files(&b, std::slice::from_ref(&whole)).await.unwrap();
    assert!(marks(&b).is_empty(), "a whole file leaves no mark");
    sql(&b, "UPDATE tracks SET title='late' WHERE id='t1'").await.unwrap();

    load_files(&c, &files).await.unwrap();
    assert_installed(&a, &c, &[Audience::Store]).await;
    let ends = [files[1].prefix.through, files[2].prefix.through];
    let from_files: Vec<_> = marks(&a)
        .into_iter()
        .filter(|(_, _, slot)| *slot > whole.prefix.through)
        .map(|(table, key, slot)| (table, key, if slot > ends[0] { ends[1] } else { ends[0] }))
        .collect();
    assert_eq!(marks(&c), from_files);

    publish(&b, &[&a, &c]).await;
    assert_eq!(app_rows(&a)["tracks"], app_rows(&c)["tracks"]);
    files.push(file_after(&c, ends[1], 4).await);
    load_files(&d, &files).await.unwrap();
    for loaded in [&c, &d] {
        assert_installed(&a, loaded, &[Audience::Store]).await;
    }
    for db in [a, b, c, d] {
        db.close().await.unwrap();
    }
}

/// A file after slot 4 has the rows that changed since, and of the applied
/// writes those that a load reads: the one that made track t1, whose other cells
/// it still sets, device b's last one, and the one of the file's own slot. It
/// has neither the write that made the release nor the one that made t2.
#[tokio::test]
async fn a_file_has_the_rows_that_changed_and_the_writes_they_need() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..2).map(|_| TestStore::with_ids(&ids)).collect();
    let (a, b) = (open(&stores[0]).await, open(&stores[1]).await);
    for (writer, change) in [
        (&a, "INSERT INTO releases VALUES('r1','One',NULL,NULL)"),
        (&a, "INSERT INTO tracks(id,release_id,position,title) VALUES('t1','r1',1,'a')"),
        (&a, "INSERT INTO tracks(id,release_id,position,title) VALUES('t2','r1',2,'b')"),
        (&b, "INSERT INTO releases VALUES('r2','Two',NULL,NULL)"),
        (&a, "UPDATE tracks SET title='edited' WHERE id='t1'"),
    ] {
        sql(writer, change).await.unwrap();
        publish(writer, &[&a, &b]).await;
    }
    let (_, records) = decode(&file_after(&a, 4, 1).await);
    let (mut rows, mut slots) = (Vec::new(), Vec::new());
    for record in &records {
        match record {
            SnapshotRecord::Listed(row) => rows.push(row.clone()),
            SnapshotRecord::Write(write) => slots.push(write.slot.get()),
            _ => {}
        }
    }
    slots.sort();
    assert_eq!(slots, [2, 4, 5]);
    assert_eq!(rows.len(), 1, "{rows:?}");
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// Load `files` into a new library and give what the load refuses, once it
/// left no staged record and no row. The failure has the digest of the refused
/// file as a second staging has it, by which the device tells the file's own
/// damage from its disk's (§19.1).
async fn refused(files: &[SnapshotFrames]) -> (SnapshotFileId, DbError) {
    let store = TestStore::new();
    let db = open(&store).await;
    let refused = match load_files(&db, files).await {
        Err(DbError::Snapshot(SnapshotError::Body { snapshot, error, staged })) => {
            let file = files.iter().find(|file| file.input().0 == snapshot).unwrap();
            let (id, prefix, bytes) = file.input();
            let again =
                stage_plaintext(&db.begin_load().await.unwrap(), id, prefix, bytes).await.unwrap();
            assert_eq!(staged, Some(again.digest().await.unwrap()));
            again.discard().await.unwrap();
            (snapshot, *error)
        }
        other => panic!("expected a refused file, got {other:?}"),
    };
    assert_eq!(db.staged_snapshot_records().await.unwrap(), 0);
    assert!(app_rows(&db).values().all(Vec::is_empty));
    db.close().await.unwrap();
    refused
}

/// The three files that the refusals start from, made once.
async fn intact() -> Vec<SnapshotFrames> {
    static FILES: tokio::sync::OnceCell<Vec<SnapshotFrames>> = tokio::sync::OnceCell::const_new();
    FILES
        .get_or_init(|| async {
            let store = TestStore::new();
            let a = open(&store).await;
            let files = three_files(&a).await;
            a.close().await.unwrap();
            files
        })
        .await
        .clone()
}

/// A cell of the second file has a value that SQLite would store as another
/// one, which the load finds once the removal rules have run. The refusal names
/// that file, though the third one reaches further.
#[tokio::test]
async fn a_load_names_the_file_with_an_unstored_value() {
    let mut files = intact().await;
    edit(&mut files[1], |records| {
        edit_cells(
            records,
            |row| row.table == "tracks",
            |cells| cells.get_mut("title").unwrap().value.value = Value::Integer(1),
        );
    });
    let (file, error) = refused(&files).await;
    assert_eq!(file, decode(&files[1]).0.id);
    assert!(
        matches!(error, DbError::Snapshot(SnapshotError::Inconsistent(reason))
            if reason == "cell values disagree with their schema"),
        "{error:?}"
    );
}

/// Two files have different entries for one applied write. The load reads the
/// third file first, so its refusal names the second, which differs from it.
#[tokio::test]
async fn a_load_refuses_two_entries_of_one_write() {
    let mut files = intact().await;
    let in_third: std::collections::BTreeSet<_> = decode(&files[2])
        .1
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Write(write) => Some(write.id),
            _ => None,
        })
        .collect();
    edit(&mut files[1], |records| {
        let write = records.iter_mut().find_map(|record| match record {
            SnapshotRecord::Write(write) if in_third.contains(&write.id) => Some(write),
            _ => None,
        });
        write.expect("a write that both files have").schema_version = 0;
    });
    let (file, error) = refused(&files).await;
    assert_eq!(file, decode(&files[1]).0.id);
    assert!(matches!(error, DbError::InvalidWrite { .. }), "{error:?}");
}

/// Files that leave out a slot aren't a snapshot. The refusal names the one
/// that reaches furthest.
async fn without(missing: usize) {
    let mut files = intact().await;
    files.remove(missing);
    let (file, error) = refused(&files).await;
    assert_eq!(file, decode(&files[1]).0.id);
    assert!(
        matches!(error, DbError::Snapshot(SnapshotError::Inconsistent(reason))
            if reason == "snapshot's files leave out a slot"),
        "{error:?}"
    );
}

coven_foundation::test_cases! {
    tokio::test;
    without;
    a_load_refuses_files_without_the_whole_one(0);
    a_load_refuses_files_without_the_one_between(1);
}

/// A library of rows with owners, which device a reads and device b edits, and
/// two files that a takes of it. Before the whole one, one write makes the rows 0
/// and 1, another makes row 2, and b sets a column of row 0. After it, b sets
/// that column again: the second file lists row 0 alone.
struct Owned {
    a: StoreDatabase,
    b: StoreDatabase,
    /// The two devices' stores, and two more that load.
    stores: Vec<TestStore>,
    files: Vec<SnapshotFrames>,
}

impl Owned {
    /// Open the library of the store at `at`.
    async fn open(stores: &[TestStore], at: usize) -> StoreDatabase {
        let owned = vec![SyncedTable::new("rows", RowIdentity::SharedKey).owner_only()];
        let db = stores[at].schema(owned, SCHEMA).await.unwrap();
        for device in [DeviceId(100), DeviceId(101), stores[1].device()] {
            TestStore::register(&db, device, 1);
        }
        db
    }

    async fn new() -> Self {
        let ids = SequentialIds::new();
        let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
        let (a, b) = (Self::open(&stores, 0).await, Self::open(&stores, 1).await);
        let mut both = insert(0, 0);
        both.parts[0].rows.push(insert(0, 1).parts.remove(0).rows.remove(0));
        for write in [both, insert(1, 2)] {
            for db in [&a, &b] {
                db.receive_stream(stream(&write), || Ok(())).await.unwrap();
            }
        }
        Self::edit(&a, &b, "UPDATE rows SET a='first' WHERE id='0'").await;
        let whole = file_after(&a, 0, 1).await;
        Self::edit(&a, &b, "UPDATE rows SET a='second' WHERE id='0'").await;
        let second = file_after(&a, whole.prefix.through, 2).await;
        Self { a, b, stores, files: vec![whole, second] }
    }

    /// Device b runs `edit`, and device a reads the write.
    async fn edit(a: &StoreDatabase, b: &StoreDatabase, edit: &'static str) {
        sql(b, edit).await.unwrap();
        a.receive(records(b).pop().unwrap().into()).await.unwrap();
    }
}

/// The writes that `db` keeps signed evidence of, and those whose openings it
/// keeps.
fn proven(db: &StoreDatabase) -> [Vec<Vec<u8>>; 2] {
    let writes = |sql: &str| {
        db.inspect_writer(|db, _| db.query(sql, [], |r| r.get::<_, Vec<u8>>(0)).unwrap())
    };
    [
        writes("SELECT write_id FROM _coven_write_evidence ORDER BY 1"),
        writes("SELECT DISTINCT write_id FROM _coven_part_proofs ORDER BY 1"),
    ]
}

/// The files prove their rows together: the whole one alone has the evidence of
/// row 2, and both open leaves of the write that made the rows 0 and 1. A device
/// that loads them keeps nothing of b's first edit, which no row needs. It opens
/// each leaf once in the snapshot that it writes, which another device loads.
#[tokio::test]
async fn files_prove_their_rows_together() {
    let Owned { a, b, stores, files } = Owned::new().await;
    let c = Owned::open(&stores, 2).await;
    load_files(&c, &files).await.unwrap();
    let [evidence, openings] = proven(&c);
    assert_eq!(evidence, proven(&a)[0]);
    assert_eq!(openings, evidence);

    let snapshot = file_after(&c, 0, 3).await;
    let mut opened = Vec::new();
    for record in decode(&snapshot).1 {
        if let SnapshotRecord::Evidence(Evidence::Write(evidence)) = record {
            opened.extend(evidence.proof.revealed.iter().map(|(at, _)| (evidence.write, *at)));
        }
    }
    let count = opened.len();
    opened.sort_unstable();
    opened.dedup();
    assert_eq!(opened.len(), count, "each leaf is open once");
    let d = Owned::open(&stores, 3).await;
    load_files(&d, std::slice::from_ref(&snapshot)).await.unwrap();
    let shown = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query("SELECT id,a FROM rows ORDER BY id", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .unwrap()
        })
    };
    assert_eq!(shown(&d), shown(&a));
    for db in [a, b, c, d] {
        db.close().await.unwrap();
    }
}

/// The whole file lacks the evidence of row 2, which it alone lists. The
/// refusal names it, though the second file reaches further.
#[tokio::test]
async fn a_load_names_the_file_with_an_unproven_row() {
    let Owned { a, b, stores, mut files } = Owned::new().await;
    edit(&mut files[0], |records| {
        let made = |record: &SnapshotRecord| {
            matches!(record, SnapshotRecord::Evidence(Evidence::Write(evidence))
                if evidence.write.device == DeviceId(101))
        };
        assert!(records.iter().any(made));
        records.retain(|record| !made(record));
    });
    let c = Owned::open(&stores, 2).await;
    match load_files(&c, &files).await {
        Err(DbError::Snapshot(SnapshotError::Body { snapshot, .. })) => {
            assert_eq!(snapshot, decode(&files[0]).0.id);
        }
        other => panic!("expected a refused file, got {other:?}"),
    }
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// The app whose version 2 renames `notes`.
fn memos() -> Vec<SyncedTable> {
    vec![SyncedTable::new("memos", RowIdentity::SharedKey)]
}

fn migrations() -> Vec<Migration> {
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
}

/// How many rows `file` lists.
fn listed(file: &SnapshotFrames) -> u64 {
    let (_, records) = decode(file);
    records.iter().filter(|record| matches!(record, SnapshotRecord::Listed(_))).count() as u64
}

/// Beside `whole`, `db`'s next file has its changes alone.
async fn the_next_file_is_partial(db: &StoreDatabase, whole: &SnapshotFrames) {
    let through = whole.prefix.through;
    let next = file_beside(db, through, listed(whole), 2).await;
    assert_eq!(next.prefix.after, through);
    assert_eq!(listed(&next), 1);
}

/// `change` changes three rows after a whole file that lists `rows` rows. The
/// next file is `partial`, beside that one, or whole.
async fn beside_a_file_of(rows: u64, change: &'static str, partial: bool) {
    let store = TestStore::with_ids(&SequentialIds::new());
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes(id,title,body) VALUES('a','a',''),('b','b',''),('c','c','')")
        .await
        .unwrap();
    publish(&db, &[&db]).await;
    let through = db.applied_slot().await.unwrap();
    sql(&db, change).await.unwrap();
    publish(&db, &[&db]).await;
    let next = file_beside(&db, through, rows, 2).await;
    assert_eq!(next.prefix.after, if partial { through } else { 0 });
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    beside_a_file_of;
    new_rows_count_among_the_records(
        1, "INSERT INTO notes(id,title,body) VALUES('d','d',''),('e','e',''),('f','f','')", true);
    edited_rows_add_no_record(1, "UPDATE notes SET title='x'", false);
    edited_rows_go_beside_as_many(3, "UPDATE notes SET title='x'", true);
}

/// A whole file lists the deleted rows too, so they count among the audience's
/// records. Otherwise the whole file of a library that deleted most of its rows
/// would list too many, and each file after it would be whole.
#[tokio::test]
async fn deleted_rows_make_no_later_file_whole() {
    let store = TestStore::with_ids(&SequentialIds::new());
    let db = store.schema(notes(), NOTES).await.unwrap();
    sql(&db, "INSERT INTO notes(id,title,body) VALUES('a','a',''),('b','b',''),('c','c',''),('d','d',''),('e','e','')")
        .await
        .unwrap();
    publish(&db, &[&db]).await;
    sql(&db, "DELETE FROM notes WHERE id<>'a'").await.unwrap();
    publish(&db, &[&db]).await;
    let whole = file_after(&db, 0, 1).await;
    assert_eq!(listed(&whole), 5);
    sql(&db, "UPDATE notes SET title='edited' WHERE id='a'").await.unwrap();
    publish(&db, &[&db]).await;
    the_next_file_is_partial(&db, &whole).await;
    db.close().await.unwrap();
}

/// After a raise that renames `notes`, the past changes that a write of the old
/// device could still name keep the old name. The raise's file lists each row
/// under both names, which count among the audience's records, so the next file
/// has its changes alone.
#[tokio::test]
async fn records_under_an_old_name_make_no_later_file_whole() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..3).map(|_| TestStore::with_ids(&ids)).collect();
    let old = stores[0].schema(notes(), NOTES).await.unwrap();
    let raising = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&old, "INSERT INTO notes(id,title,body) VALUES('a','a',''),('b','b','')").await.unwrap();
    publish(&old, &[&old, &raising]).await;
    for edit in ["UPDATE notes SET title='once'", "UPDATE notes SET title='twice'"] {
        sql(&raising, edit).await.unwrap();
        publish(&raising, &[&raising]).await;
    }
    raising.close().await.unwrap();
    let raising = stores[1].builder(memos(), migrations()).open().await.unwrap();
    let raise = frames(&raising, Audience::Store).await;
    assert_eq!(listed(&raise), 4);
    let read = stores[2].builder(memos(), migrations()).open().await.unwrap();
    load_raised_files(&read, &raise, &[]).await;
    sql(&read, "UPDATE memos SET title='new' WHERE id='a'").await.unwrap();
    publish(&read, &[&read]).await;
    let through = raise.prefix.through;
    let next = file_beside(&read, through, listed(&raise), 2).await;
    assert_eq!(next.prefix.after, through);
    for db in [old, raising, read] {
        db.close().await.unwrap();
    }
}

/// After a raise that renames `notes`, a write in the old shape and an edit in
/// the new one change a row that has records under both names, and a dismissal
/// ends a lost value from before the raise. A later file has them, and a device
/// that loads it with the raise's own file has what a device that read the slots
/// has.
#[tokio::test]
async fn files_after_a_rename_have_a_rows_records_under_both_names() {
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
    let old = stores[0].schema(notes(), NOTES).await.unwrap();
    let raising = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&old, "INSERT INTO notes(id,title,body) VALUES('n','n',''),('m','m','')").await.unwrap();
    publish(&old, &[&old, &raising]).await;
    // Both devices edit the title before the raise, so one value is lost.
    sql(&old, "UPDATE notes SET title='from old' WHERE id='m'").await.unwrap();
    sql(&raising, "UPDATE notes SET title='from raising' WHERE id='m'").await.unwrap();
    publish(&raising, &[&raising, &old]).await;
    publish(&old, &[&old, &raising]).await;
    raising.close().await.unwrap();
    let raising = stores[1].builder(memos(), migrations()).open().await.unwrap();
    let read = stores[2].builder(memos(), migrations()).open().await.unwrap();
    let loaded = stores[3].builder(memos(), migrations()).open().await.unwrap();
    let raise = frames(&raising, Audience::Store).await;
    load_raised_files(&read, &raise, &[]).await;

    sql(&old, "UPDATE notes SET title='late' WHERE id='n'").await.unwrap();
    publish(&old, &[&read]).await;
    sql(&read, "UPDATE memos SET title='new' WHERE id='n'").await.unwrap();
    let losses = read.lost_values().await.unwrap();
    assert_eq!(losses.len(), 1);
    read.dismiss_lost_values(&losses).await.unwrap();
    publish(&read, &[&read]).await;
    let later = file_after(&read, raise.prefix.through, 2).await;
    let names: std::collections::BTreeSet<_> =
        marks(&read).into_iter().map(|(table, ..)| table).collect();
    assert_eq!(names.into_iter().collect::<Vec<_>>(), ["memos", "notes"]);

    load_raised_files(&loaded, &raise, &[later]).await;
    let id = id(Audience::Store);
    assert_eq!(decode(&capture(&loaded, id.clone()).await), decode(&capture(&read, id).await));
    for db in [old, raising, read, loaded] {
        db.close().await.unwrap();
    }
}

/// A raise drops `body`, for which two devices wrote values, so one is lost. A
/// later version adds `mood`. The raise's file, one from before the addition and
/// one from after it list the row, and a device that loads the three has what a
/// device that read the slots has, the lost body among it.
#[tokio::test]
async fn files_keep_a_dropped_columns_loss_across_an_added_column() {
    let dropped = || {
        let sql = "ALTER TABLE notes DROP COLUMN body";
        vec![
            Migration::addition(1, "notes", NOTES),
            Migration::breaking(2, "no body", sql, OldWrites::Drop, notes()),
        ]
    };
    let added = || {
        let sql = "ALTER TABLE notes ADD COLUMN mood TEXT";
        [dropped(), vec![Migration::addition(3, "mood", sql)]].concat()
    };
    let ids = SequentialIds::new();
    let stores: Vec<_> = (0..4).map(|_| TestStore::with_ids(&ids)).collect();
    let a = stores[0].schema(notes(), NOTES).await.unwrap();
    let raising = stores[1].schema(notes(), NOTES).await.unwrap();
    sql(&a, "INSERT INTO notes(id,title,body) VALUES('n','n','')").await.unwrap();
    publish(&a, &[&a, &raising]).await;
    sql(&a, "UPDATE notes SET body='from a'").await.unwrap();
    sql(&raising, "UPDATE notes SET body='from raising'").await.unwrap();
    publish(&raising, &[&raising, &a]).await;
    publish(&a, &[&a, &raising]).await;
    raising.close().await.unwrap();
    let raising = stores[1].builder(notes(), dropped()).open().await.unwrap();
    let raise = frames(&raising, Audience::Store).await;

    let read = stores[2].builder(notes(), dropped()).open().await.unwrap();
    load_raised_files(&read, &raise, &[]).await;
    let losses = read.lost_values().await.unwrap();
    assert_eq!(losses.len(), 1);
    sql(&read, "UPDATE notes SET title='before'").await.unwrap();
    publish(&read, &[&read]).await;
    let before = file_after(&read, raise.prefix.through, 2).await;
    read.close().await.unwrap();
    let read = stores[2].builder(notes(), added()).open().await.unwrap();
    sql(&read, "UPDATE notes SET mood='glad'").await.unwrap();
    publish(&read, &[&read]).await;
    let after = file_after(&read, before.prefix.through, 3).await;
    assert_eq!([&before, &after].map(|file| decode(file).0.schema_version), [2, 3]);

    let loaded = stores[3].builder(notes(), added()).open().await.unwrap();
    load_raised_files(&loaded, &raise, &[before, after]).await;
    let id = id(Audience::Store);
    assert_eq!(decode(&capture(&loaded, id.clone()).await), decode(&capture(&read, id).await));
    assert_eq!(loaded.lost_values().await.unwrap(), losses);
    for db in [a, raising, read, loaded] {
        db.close().await.unwrap();
    }
}
