//! Installing a snapshot gives the device the snapshot author's state: the
//! same merge records, losses, claims and written values, and the app rows
//! the removal rules leave over them (§16.2, §8.4). Each case compares the
//! loading device with the device that wrote the snapshot.
use coven_database::test_support;
use coven_database::test_support::library::*;
use coven_database::test_support::records;
use coven_database::test_support::snapshots::{frames, id, load_one, load_raised};
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, sql};
use coven_database::StoreDatabase;
use coven_database_base::{DbError, OldWrites, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::snapshot::{SnapshotHeader, SnapshotRecord};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::collections::BTreeMap;
use std::io::Cursor;

#[tokio::test]
async fn a_new_device_installs_the_library_with_its_removals_and_written_values() {
    let ids = SequentialIds::new();
    let (_stores, [a, b]) = concurrent_devices(&ids).await;
    let c_store = TestStore::with_ids(&ids);
    let c = open(&c_store).await;
    // The source's own state has every kind of removal and written value.
    assert!(count(&a, "_coven_claims") > 0);
    assert!(count(&a, "_coven_written_values") > 0);
    let lost = a.inspect_writer(|db, _| {
        db.query("SELECT DISTINCT replacement_kind FROM _coven_lost ORDER BY 1", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap()
    });
    assert_eq!(lost, ["rules", "write"]);
    log_changes(&c);
    let before = app_rows(&c);
    load_one(
        &c,
        id(Audience::Store),
        frames(&a, Audience::Store).await.prefix,
        Cursor::new(frames(&a, Audience::Store).await.concat()),
    )
    .await
    .unwrap();
    assert_installed(&a, &c, &[Audience::Store]).await;
    assert_eq!(logged(&c), expected_changes(&before, &app_rows(&c)));
    assert_parents_first(&c, &before);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn reloading_a_device_that_has_rows_changes_only_what_differs() {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open(&a_store).await;
    let b = open(&b_store).await;
    let c = open(&c_store).await;
    sql(
        &a,
        "INSERT INTO releases VALUES('r1','One',NULL,NULL),('r2','Two',NULL,NULL),('r3','Three',1,5),('r4','Four',NULL,NULL);
         INSERT INTO tracks(id,release_id,position,title) VALUES('t1','r1',1,'a'),('t2','r1',2,'b'),('t6','r3',1,'c'),('t7','r2',1,'d'),('t8','r4',1,'e');
         INSERT INTO files(id,track_id,path) VALUES('f1','t1','/one'),('f2','t2','/two'),('f6','t6','/six'),('f8','t8','/eight')",
    )
    .await
    .unwrap();
    publish(&a, &[&a, &b]).await;
    load_one(
        &c,
        id(Audience::Store),
        frames(&a, Audience::Store).await.prefix,
        Cursor::new(frames(&a, Audience::Store).await.concat()),
    )
    .await
    .unwrap();
    assert_installed(&a, &c, &[Audience::Store]).await;
    // Later: rows deleted, added, renamed, moved between releases, a path
    // given up by one file and taken by another, and the concurrent writes
    // that leave rows taken out.
    sql(&a, "DELETE FROM releases WHERE id='r4'").await.unwrap();
    sql(&a, "UPDATE releases SET title='One again' WHERE id='r1'").await.unwrap();
    sql(&a, "UPDATE tracks SET release_id='r3', position=2 WHERE id='t2'").await.unwrap();
    sql(&a, "UPDATE files SET path='/gone' WHERE id='f1'").await.unwrap();
    sql(&a, "INSERT INTO files(id,track_id,path) VALUES('f9','t6','/one')").await.unwrap();
    sql(&a, "INSERT INTO releases VALUES('r5','Five',NULL,NULL); INSERT INTO tracks(id,release_id,position,title) VALUES('t9','r5',1,'new')")
        .await
        .unwrap();
    sql(&b, "UPDATE tracks SET title='b on b' WHERE id='t1'").await.unwrap();
    sql(&b, "INSERT INTO tracks(id,release_id,position,title) VALUES('t5','r4',2,'late')")
        .await
        .unwrap();
    sql(&a, "UPDATE releases SET last=3 WHERE id='r3'").await.unwrap();
    sql(&b, "UPDATE releases SET first=4 WHERE id='r3'").await.unwrap();
    publish(&a, &[&a]).await;
    publish(&b, &[&a]).await;
    log_changes(&c);
    let before = app_rows(&c);
    let snapshot = frames(&a, Audience::Store).await;
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_installed(&a, &c, &[Audience::Store]).await;
    assert_eq!(logged(&c), expected_changes(&before, &app_rows(&c)));
    assert_parents_first(&c, &before);
    // Loading the same snapshot again changes no app row.
    c.inspect_writer(|db, _| db.batch("DELETE FROM changes").unwrap());
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_eq!(changes(&c), []);
    assert_installed(&a, &c, &[Audience::Store]).await;
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn circles_install_with_their_store_parents_and_keys_in_two_audiences() {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store, d_store] = [(); 4].map(|()| TestStore::with_ids(&ids));
    let a = circle_device(&a_store).await;
    let b = circle_device(&b_store).await;
    let c = circle_device(&c_store).await;
    let d = d_store
        .builder(circle_tables(), vec![Migration::addition(1, "notes", CIRCLE_NOTES)])
        .open()
        .await
        .unwrap();
    for db in [&a, &b, &c, &d] {
        for (seed, store) in [&a_store, &b_store, &c_store, &d_store].into_iter().enumerate() {
            TestStore::register(db, store.device(), seed as u8 + 2);
        }
    }
    circle_history(&a, &b, &d).await;
    let rules = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query(
                "SELECT count(*) FROM _coven_lost WHERE replacement_kind='rules' GROUP BY audience ORDER BY audience",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
        })
    };
    // The note in the deleted folder, the second holder of a title and the
    // circle's copy of a store key.
    assert_eq!(rules(&a), [3]);
    let both = || async {
        vec![
            frames(&a, Audience::Store).await.input(),
            frames(&a, Audience::Circle(GIFTS)).await.input(),
        ]
    };
    c.load_snapshots::<test_support::pending::Record, std::io::Empty>(
        test_support::reload(
            &c,
            both().await,
            vec![],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_circles_installed(&a, &c).await;
    // Reloading the store alone recomputes the circle's rows over it.
    sql(&a, "DELETE FROM notes WHERE id='00000000-0000-4000-8000-000000000006'").await.unwrap();
    publish(&a, &[&a]).await;
    let store = frames(&a, Audience::Store).await;
    c.load_snapshots::<test_support::pending::Record, std::io::Empty>(
        test_support::reload(
            &c,
            vec![store.input()],
            vec![],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_circles_installed(&a, &c).await;
    // A deleted circle's rows are installed taken out.
    test_support::delete_circle(&a, GIFTS).await.unwrap();
    test_support::delete_circle(&c, GIFTS).await.unwrap();
    c.load_snapshots::<test_support::pending::Record, std::io::Empty>(
        test_support::reload(
            &c,
            both().await,
            vec![],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_circles_installed(&a, &c).await;
    for db in [a, b, c, d] {
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn queued_writes_apply_once_over_the_installed_library() {
    let ids = SequentialIds::new();
    let (_stores, [a, b]) = concurrent_devices(&ids).await;
    let c_store = TestStore::with_ids(&ids);
    let c = open(&c_store).await;
    let snapshot = frames(&a, Audience::Store).await;
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    // c writes while offline: renames, a file under a visible track, and a
    // track taking a position the later snapshot gives another track.
    sql(&c, "UPDATE releases SET title='Renamed' WHERE id='r1'").await.unwrap();
    sql(&c, "UPDATE tracks SET title='queued' WHERE id='t1'").await.unwrap();
    sql(&c, "INSERT INTO files(id,track_id,path) VALUES('f4','t3','/four')").await.unwrap();
    sql(&c, "INSERT INTO tracks(id,release_id,position,title) VALUES('t11','r1',4,'queued four')")
        .await
        .unwrap();
    let waiting = records(&c);
    assert!(!waiting.is_empty());
    sql(&a, "UPDATE tracks SET title='later title' WHERE id='t1'").await.unwrap();
    sql(&a, "INSERT INTO tracks(id,release_id,position,title) VALUES('t10','r1',4,'four')")
        .await
        .unwrap();
    publish(&a, &[&a]).await;
    let later = frames(&a, Audience::Store).await;
    // The queue reapplied over the snapshot gives what the source has once it
    // applies the same writes.
    let source = TestStore::with_ids(&ids);
    let d = open(&source).await;
    load_one(&d, id(Audience::Store), later.prefix.clone(), Cursor::new(later.concat()))
        .await
        .unwrap();
    for write in &waiting {
        d.receive(write.clone().into()).await.unwrap();
    }
    for _ in 0..2 {
        load_one(&c, id(Audience::Store), later.prefix.clone(), Cursor::new(later.concat()))
            .await
            .unwrap();
        assert_eq!(records(&c), waiting);
        assert_eq!(app_rows(&c), app_rows(&d));
        assert_eq!(recorded(&c), recorded(&d));
        assert_rules_settled(&c);
    }
    for db in [a, b, c, d] {
        db.close().await.unwrap();
    }
}

/// Drop the first record `which` selects, keeping the header's counts.
fn without(
    header: &mut SnapshotHeader,
    records: &mut Vec<SnapshotRecord>,
    which: impl Fn(&SnapshotRecord) -> bool,
) {
    let at = records.iter().position(which).unwrap();
    header.counts[records[at].section()] -= 1;
    records.remove(at);
}

type TrackCells = BTreeMap<String, coven_merge::Cell<coven_format::value::Value>>;

/// Change the cells of the track of the encoded key `key` with `edit`.
fn edit_track_key(
    records: &mut [SnapshotRecord],
    key: Vec<u8>,
    edit: impl FnOnce(&mut TrackCells),
) {
    test_support::snapshots::edit_cells(
        records,
        |row| row.table == "tracks" && row.key == key,
        edit,
    );
}

/// Change track `key`'s cells with `edit`.
fn edit_track(records: &mut [SnapshotRecord], key: &str, edit: impl FnOnce(&mut TrackCells)) {
    edit_track_key(records, test_support::text_key(key), edit);
}

#[tokio::test]
async fn inconsistent_library_snapshots_are_refused_with_their_reason_and_change_nothing() {
    use coven_format::value::Value;
    let ids = SequentialIds::new();
    let (_stores, [a, b]) = concurrent_devices(&ids).await;
    let c_store = TestStore::with_ids(&ids);
    let c = open(&c_store).await;
    let snapshot = frames(&a, Audience::Store).await;
    let original = test_support::contents(&c);
    type Edit = Box<dyn FnOnce(&mut SnapshotHeader, &mut Vec<SnapshotRecord>)>;
    let cases: Vec<(&str, Edit)> = vec![
        (
            "cell values disagree with their schema",
            Box::new(|_, records| {
                // No rule reaches t2, as one does t1, whose cover is gone.
                edit_track(records, "t2", |cells| {
                    cells.get_mut("position").unwrap().value.value = Value::Text("7".into());
                });
            }),
        ),
        (
            "row names an unknown column",
            Box::new(|_, records| {
                edit_track(records, "t1", |cells| {
                    let cell = cells["title"].clone();
                    cells.insert("nothing".into(), cell);
                });
            }),
        ),
        (
            "row names a generated column",
            Box::new(|_, records| {
                edit_track(records, "t1", |cells| {
                    let cell = cells["title"].clone();
                    cells.insert("label".into(), cell);
                });
            }),
        ),
        (
            "merge cell has no column record",
            Box::new(|header, records| {
                without(
                    header,
                    records,
                    |r| matches!(r, SnapshotRecord::Column(c) if c.table == "tracks" && c.column == "title"),
                )
            }),
        ),
    ];
    for (reason, edit) in cases {
        let bytes = edited(&snapshot, edit);
        let error = load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(bytes))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, coven_database_base::DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(r)) if *r == reason),
            "{reason}: {error:?}"
        );
        assert_eq!(test_support::contents(&c), original);
    }
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// A row its author took out keeps its cells as written, and only a
/// row that the removal rules don't reach has to fit its table.
#[tokio::test]
async fn a_row_its_author_took_out_need_not_fit_its_table() {
    use coven_format::{loss::LossCause, loss::LossValues, value::Value};
    let ids = SequentialIds::new();
    let (_stores, [a, b]) = concurrent_devices(&ids).await;
    let c_store = TestStore::with_ids(&ids);
    let c = open(&c_store).await;
    let snapshot = frames(&a, Audience::Store).await;
    let unfitting = Value::Text("1".into());
    let bytes = edited(&snapshot, |_, records| {
        let (key, loss) = records
            .iter_mut()
            .find_map(|record| match record {
                SnapshotRecord::Loss(loss)
                    if loss.row.table == "tracks" && matches!(loss.cause, LossCause::Rules(_)) =>
                {
                    Some((loss.row.key.clone(), loss))
                }
                _ => None,
            })
            .expect("the library has a track its author took out");
        let LossValues::Row(cells) = &mut loss.values else { panic!("a removed row") };
        cells.get_mut("position").unwrap().value.value = unfitting.clone();
        edit_track_key(records, key, |cells| {
            cells.get_mut("position").unwrap().value.value = unfitting.clone();
        });
    });
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(bytes)).await.unwrap();
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// A slot after the snapshot brings back a row its author took out, by
/// deleting the track that had its position. The row's cell isn't what its
/// column stores, and it shows as a device that read the slots shows it.
#[tokio::test]
async fn a_slot_brings_back_a_row_that_need_not_fit_its_table() {
    use coven_format::{loss::LossCause, loss::LossValues, value::Value};
    let ids = SequentialIds::new();
    let (_stores, [a, b]) = concurrent_devices(&ids).await;
    let c_store = TestStore::with_ids(&ids);
    let c = open(&c_store).await;
    let snapshot = frames(&a, Audience::Store).await;
    // Tracks t3 and t4 both claim position 3, and one of them is taken out.
    let shown = |db: &StoreDatabase, track: &str| {
        let shown = app_rows(db)["tracks"]
            .iter()
            .any(|row| row[0] == coven_database_base::types::Value::Text(track.to_owned()));
        shown
    };
    let (out, rival) = if shown(&a, "t3") { ("t4", "t3") } else { ("t3", "t4") };
    assert!(shown(&a, rival) && !shown(&a, out));
    let unfitting = Value::Text("3".into());
    let bytes = edited(&snapshot, |_, records| {
        for record in records.iter_mut() {
            if let SnapshotRecord::Loss(loss) = record {
                if loss.row.key == test_support::text_key(out)
                    && matches!(loss.cause, LossCause::Rules(_))
                {
                    let LossValues::Row(cells) = &mut loss.values else { panic!("a removed row") };
                    cells.get_mut("position").unwrap().value.value = unfitting.clone();
                }
            }
        }
        edit_track(records, out, |cells| {
            cells.get_mut("position").unwrap().value.value = unfitting.clone();
        });
    });
    sql(&a, format!("DELETE FROM tracks WHERE id='{rival}'").leak()).await.unwrap();
    let deletion = records(&a).pop().unwrap();
    publish(&a, &[&a]).await;
    assert!(shown(&a, out));
    c.load_snapshots::<test_support::pending::Record, _>(
        test_support::reload(
            &c,
            vec![(id(Audience::Store), snapshot.prefix.clone(), Cursor::new(bytes))],
            vec![test_support::snapshots::stream(&deletion)],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_eq!(app_rows(&c), app_rows(&a));
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// A column no cell sets, added after the row was written, takes the
/// column's default where the snapshot installs.
#[tokio::test]
async fn a_column_no_cell_sets_takes_its_default() {
    let ids = SequentialIds::new();
    let [a_store, c_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let first = || vec![Migration::addition(1, "notes", test_support::NOTES)];
    let both = || {
        let mut migrations = first();
        migrations.push(Migration::addition(
            2,
            "color",
            "ALTER TABLE notes ADD COLUMN color TEXT DEFAULT 'blue'",
        ));
        migrations
    };
    let a = a_store.builder(test_support::notes(), first()).open().await.unwrap();
    sql(&a, "INSERT INTO notes VALUES('n','before color','')").await.unwrap();
    publish(&a, &[&a]).await;
    a.close().await.unwrap();
    let a = a_store.builder(test_support::notes(), both()).open().await.unwrap();
    let c = c_store.builder(test_support::notes(), both()).open().await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_eq!(test_support::data(&c, Audience::Store), test_support::data(&a, Audience::Store));
    for db in [a, c] {
        db.close().await.unwrap();
    }
}

/// A load makes temporary tables of its own beside its copy of each synced
/// table, and no name the app gives a table is one of theirs. A table with a
/// unique constraint has the load make one more.
#[tokio::test]
async fn tables_named_records_and_shown_load_after_a_breaking_migration() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let tables = || {
        ["records", "shown"]
            .into_iter()
            .map(|name| SyncedTable::new(name, RowIdentity::SharedKey))
            .collect::<Vec<_>>()
    };
    let first = || {
        Migration::addition(
            1,
            "tables",
            "CREATE TABLE records(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL); CREATE TABLE shown(id TEXT NOT NULL PRIMARY KEY,title TEXT NOT NULL UNIQUE)",
        )
    };
    let both = || {
        vec![
            first(),
            Migration::breaking(
                2,
                "index",
                "CREATE INDEX records_title ON records(title)",
                OldWrites::Drop,
                tables(),
            ),
        ]
    };
    let a = a_store.builder(tables(), vec![first()]).open().await.unwrap();
    sql(
        &a,
        "INSERT INTO records VALUES('r','in records'); INSERT INTO shown VALUES('s','in shown')",
    )
    .await
    .unwrap();
    a.close().await.unwrap();
    let a = a_store.builder(tables(), both()).open().await.unwrap();
    let b = b_store.builder(tables(), both()).open().await.unwrap();
    load_raised(&b, &frames(&a, Audience::Store).await).await;
    let titles: Vec<String> = b
        .read(|db| -> Result<_, DbError> {
            Ok(db.query(
                "SELECT title FROM records UNION ALL SELECT title FROM shown ORDER BY title",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(titles, ["in records", "in shown"]);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// A trigger's local row can name a synced row that the load inserts later.
/// The statement that fails the key changed nothing, and runs again in the
/// same transaction with its keys checked at the commit.
#[tokio::test]
async fn a_triggers_row_can_name_one_that_goes_in_later() {
    const SCHEMA: &str = "
        CREATE TABLE cards(id TEXT NOT NULL PRIMARY KEY, topic TEXT NOT NULL);
        CREATE INDEX cards_topic ON cards(topic);
        CREATE TABLE topics(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL);
        CREATE INDEX topics_name ON topics(name);
        CREATE TABLE shown(card TEXT NOT NULL PRIMARY KEY,
          topic TEXT NOT NULL REFERENCES topics(id) ON DELETE CASCADE);
        CREATE TRIGGER cards_shown AFTER INSERT ON cards
          BEGIN INSERT INTO shown VALUES(new.id,new.topic); END;";
    let ids = SequentialIds::new();
    let stores = [(); 2].map(|()| TestStore::with_ids(&ids));
    let tables = || {
        ["cards", "topics"].map(|table| SyncedTable::new(table, RowIdentity::SharedKey)).to_vec()
    };
    let author = stores[0].schema(tables(), SCHEMA).await.unwrap();
    let loaded = stores[1].schema(tables(), SCHEMA).await.unwrap();
    loaded.inspect_writer(|db, _| db.test_fill_without_indexes_from(0));
    sql(&author, "INSERT INTO topics VALUES('t','Topic'); INSERT INTO cards VALUES('c','t')")
        .await
        .unwrap();
    let snapshot = frames(&author, Audience::Store).await;
    load_one(&loaded, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_eq!(count(&loaded, "shown"), 1);
    assert_eq!(count(&loaded, "topics"), 1);
    for db in [author, loaded] {
        db.close().await.unwrap();
    }
}
