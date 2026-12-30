//! What installing a snapshot leaves its rows protecting: the same file
//! references, stored paths and stored files the snapshot's device keeps,
//! whether a row's protection is written with its table's or one row at a
//! time, on a new device and on one that had rows.
use coven_database::test_support;
use coven_database::test_support::files::{has_record, namespaces, open, stage};
use coven_database::test_support::library::{everything, publish};
use coven_database::test_support::retention::{files_table, insert, stored, write, FILES};
use coven_database::test_support::snapshots::{
    file_after, frames, id, load_files, load_one, stream,
};
use coven_database::test_support::{count, records, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::{DbError, FileColumn, Place, Provenance, RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::value::Value;
use coven_format::write::{WriteDisposition, WriteHeader, WritePart, WriteRecord};
use coven_foundation::id_source::{CircleId, DeviceId, FileId, ObjectId, SequentialIds};
use coven_merge::{Audience, Timestamp, WriteId};
use std::io::Cursor;
use std::sync::Arc;

fn file(n: u128) -> FileId {
    FileId(uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 | n))
}

fn object(n: u128) -> ObjectId {
    ObjectId(uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 | n))
}

/// `device`'s first write, at `time`, recording `records`, each at its
/// coordinates and with its content hash, and the rows of `t` that
/// reference them.
fn recorded(
    device: u64,
    time: u64,
    records: &[(FileId, Value, Value)],
    rows: &[(&str, Value)],
) -> WriteRecord {
    let id = WriteId { device: DeviceId(device), number: 1 };
    let mut changes: Vec<_> = records
        .iter()
        .map(|(file, coordinates, hash)| {
            insert(
                "coven_files",
                &file.0.to_string(),
                vec![
                    ("id", Value::Text(file.0.to_string())),
                    ("audience", Value::Text(Audience::Store.to_string())),
                    ("size", Value::Integer(1)),
                    ("hash", hash.clone()),
                    ("coordinates", coordinates.clone()),
                    ("namespace", Value::Text("files".into())),
                ],
            )
        })
        .collect();
    changes.extend(rows.iter().map(|(key, reference)| {
        insert("t", key, vec![("id", Value::Text((*key).into())), ("file", reference.clone())])
    }));
    // A part's rows are in row order.
    changes.sort_by(|x, y| (&x.row.table, &x.row.key).cmp(&(&y.row.table, &y.row.key)));
    WriteRecord {
        header: WriteHeader {
            position: id,
            timestamp: Timestamp::new(time, 0, id.device).unwrap(),
            read_through: 0,
            schema_version: 1,
            disposition: WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            audience: Audience::Store,
            dismissals: vec![],
            executions: vec![],
            rows: changes,
        }],
    }
}

/// What the device's rows protect: each file reference, stored path,
/// stored file, file waiting for its record's delete, original, upload and
/// file that a frozen lost value names.
fn protection(db: &StoreDatabase) -> Vec<(String, Vec<Vec<coven_database_base::types::Value>>)> {
    db.inspect_writer(|db, _| {
        let mut protected: Vec<_> = everything(db)
            .into_iter()
            .filter(|(table, _)| {
                [
                    "_coven_file_references",
                    "_coven_row_file_refs",
                    "_coven_stored_files",
                    "_coven_unreferenced_files",
                    "_coven_user_files",
                    "_coven_upload_files",
                ]
                .contains(&table.as_str())
            })
            .collect();
        // Lost values have their own ids on each device, so a name is told by
        // its file and its lost value's row.
        let named = db
            .query(
                "SELECT n.file,l.table_name,l.key,l.audience FROM _coven_lost_files n
                 JOIN _coven_lost l ON l.id=n.lost ORDER BY 1,2,3,4",
                [],
                |r| (0..4).map(|column| r.get(column)).collect(),
            )
            .unwrap();
        protected.push(("_coven_lost_files".into(), named));
        protected
    })
}

/// Each frozen lost value's stored names are the files it names.
fn assert_lost_files_named(db: &coven_database_base::sqlite::StoreSql) {
    use coven_database_domains::merge::{file_protection, loss_record};
    let lost = db
        .query(&format!("{} WHERE l.frozen=1", loss_record::SELECT), [], |r| {
            Ok((r.get::<_, i64>(12)?, loss_record::read(r)?))
        })
        .unwrap();
    for (id, loss) in lost {
        let mut files = std::collections::BTreeSet::new();
        file_protection::frozen_files(&loss, |_, _| true, &mut files);
        let stored: Vec<FileId> = db
            .query("SELECT file FROM _coven_lost_files WHERE lost=?1 ORDER BY file", [id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(stored, files.into_iter().collect::<Vec<_>>(), "{loss:?}");
    }
}

/// Bringing every row's protection up to date one row at a time, from its
/// whole merge state and losses, and taking off the list each file that has a
/// reference or whose record is gone, changes nothing an install left, and
/// each frozen lost value has its files' names.
fn assert_protection_settled(db: &StoreDatabase) {
    db.inspect_writer_schema(|writer, call, schema| {
        let db = &*writer;
        assert_lost_files_named(db);
        db.discarded_transaction(|_| {
            let writer = &db;
            let before = everything(writer);
            let keys = writer.query(
                "SELECT table_name,key FROM _coven_rows
                     UNION SELECT table_name,key FROM _coven_lost
                     UNION SELECT table_name,key FROM _coven_file_references
                     UNION SELECT table_name,key FROM _coven_row_file_refs",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?)),
            )?;
            for key in keys {
                coven_database_domains::merge::file_protection::refresh_received(
                    writer, call, schema, &key,
                )?;
            }
            coven_database_domains::merge::file_protection::settle_unreferenced(writer)?;
            assert_eq!(everything(writer), before);
            Ok::<_, coven_database_base::DbError>(())
        })
        .unwrap();
    });
}

/// The files this device lists for its own write to delete their records.
fn listed(db: &StoreDatabase) -> Vec<FileId> {
    db.inspect_writer(|db, _| {
        db.query("SELECT file FROM _coven_unreferenced_files ORDER BY file", [], |r| r.get(0))
            .unwrap()
    })
}

async fn write_sql(db: &StoreDatabase, sql: &str) {
    let sql = sql.to_owned();
    db.write(move |context| {
        context.execute_batch(&sql)?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Device 2 records a stored file, which two rows of `t` reference, one on
/// its own device, which a third references, and another stored file, which
/// a fifth references; a fourth references none. Devices 4 and 5 each record
/// one more over bytes of their own, unaware of the other, so its record
/// keeps a lost value. The source clears the third row's reference, which
/// deletes the file it named, and deletes the fourth row. Then it receives
/// two devices' writes, each deleting one of the rows referencing the first
/// file, neither seeing the other, so that file has no reference left and
/// waits for its record's delete.
///
/// A new device, and one that had the earlier rows, each install the
/// source's snapshot and protect what the source does. So does a new device
/// that installs a file of the first writes and one of what came later. The earlier device
/// had also applied device 6's write, which the source never did: it
/// recorded a file for the fifth row, which device 2's later write kept as a
/// lost value. The snapshot drops that write, and the fifth row, shown as
/// before, no longer protects that file, and a request to keep it whole
/// there ends with its record. Each device, like the source, keeps the first
/// file waiting for its record's delete: the earlier one saw its references
/// go, and the new one got its record with none.
#[tokio::test]
async fn installed_rows_protect_what_the_snapshots_device_does() {
    let ids = SequentialIds::new();
    let [a, b, c, d, e, f] = [(); 6].map(|()| TestStore::with_ids(&ids));
    let mut devices = Vec::new();
    for store in [&a, &b, &c, &d, &e, &f] {
        devices.push(store.schema(vec![files_table()], FILES).await.unwrap());
    }
    let Ok::<[StoreDatabase; 6], _>([a, b, c, d, e, f]) = devices.try_into() else {
        unreachable!("six devices opened")
    };
    let (shared, local, kept, dropped) = (file(1), file(2), file(3), file(4));
    let reference = |file: FileId| Value::Text(file.0.to_string());
    let hash = || Value::Blob(vec![3; 32]);
    let received = [
        recorded(
            2,
            2,
            &[
                (shared, stored(2, object(11), "ab"), hash()),
                (local, Value::Text("device 2".into()), Value::Null),
                (kept, stored(2, object(13), "ab"), hash()),
            ],
            &[
                ("one", reference(shared)),
                ("two", reference(shared)),
                ("three", reference(local)),
                ("four", Value::Null),
                ("five", reference(kept)),
            ],
        ),
        write(4, 3, stored(4, object(14), "cd")),
        write(5, 4, stored(5, object(15), "ef")),
    ];
    for db in [&a, &c, &d, &e] {
        for record in received.clone() {
            db.receive(record.into()).await.unwrap();
        }
    }
    c.receive(
        recorded(
            6,
            1,
            &[(dropped, stored(6, object(16), "ab"), hash())],
            &[("five", reference(dropped))],
        )
        .into(),
    )
    .await
    .unwrap();
    assert!(!a.lost_values().await.unwrap().is_empty());
    let first = file_after(&a, 0, 1).await;
    write_sql(&a, "UPDATE t SET file=NULL WHERE id='three'; DELETE FROM t WHERE id='four'").await;
    write_sql(&d, "DELETE FROM t WHERE id='one'").await;
    write_sql(&e, "DELETE FROM t WHERE id='two'").await;
    publish(&d, &[&a]).await;
    publish(&e, &[&a]).await;
    assert_eq!(listed(&a), [shared]);
    let references = |db: &StoreDatabase| {
        db.inspect_writer(|db, _| {
            db.query(
                "SELECT file FROM _coven_file_references WHERE key=?1 ORDER BY file",
                [test_support::text_key("five")],
                |r| r.get::<_, String>(0),
            )
            .unwrap()
        })
    };
    assert_eq!(references(&c), [kept.0.to_string(), dropped.0.to_string()]);
    c.inspect_writer(|db, _| {
        coven_database_domains::files::file_pins::request(db, dropped).unwrap()
    });
    assert_eq!(count(&c, "_coven_pin_requests"), 1);
    let snapshot = frames(&a, Audience::Store).await;
    for db in [&b, &c] {
        load_one(db, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
            .await
            .unwrap();
    }
    let later = file_after(&a, first.prefix.through, 2).await;
    load_files(&f, &[first, later]).await.unwrap();
    for (device, db) in [("new", &b), ("earlier", &c), ("third", &f)] {
        for ((table, installed), (_, source)) in protection(db).into_iter().zip(protection(&a)) {
            assert_eq!(installed, source, "{device} device's {table}");
        }
        assert_protection_settled(db);
    }
    assert_eq!(references(&c), [kept.0.to_string()]);
    assert_eq!(count(&c, "_coven_pin_requests"), 0);
    for db in [a, b, c, d, e, f] {
        db.close().await.unwrap();
    }
}

fn authorship() -> Arc<coven_database::test_utils::TestAuthorship> {
    Arc::new(coven_database::test_utils::TestAuthorship)
}

/// Load `source`'s store snapshot into `db`.
async fn load_store(source: &StoreDatabase, db: &StoreDatabase) {
    let snapshot = frames(source, Audience::Store).await;
    load_one(db, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
}

/// Stage a file that the rows `one` and `two` of `files` name.
async fn named_twice(db: &StoreDatabase) -> FileId {
    db.staged_write::<_, _, _, _, DbError>(
        |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
        |sql, photo| {
            sql.execute("INSERT INTO files(id,file) VALUES('one',?1),('two',?1)", [photo])?;
            Ok(photo)
        },
    )
    .await
    .unwrap()
}

/// `ana` and `ben` each delete one of the two rows naming a file, neither
/// seeing the other's delete, and then both apply both writes.
async fn delete_each_reference(ana: &StoreDatabase, ben: &StoreDatabase) {
    write_sql(ana, "DELETE FROM files WHERE id='one'").await;
    write_sql(ben, "DELETE FROM files WHERE id='two'").await;
    publish(ana, &[ana, ben]).await;
    publish(ben, &[ana, ben]).await;
}

/// Ana and Ben each remove one of a file's two references, neither seeing the
/// other's, and both devices are lost. A new device loads the snapshot, with
/// the file's record and neither row, and deletes the record.
#[tokio::test]
async fn a_new_device_deletes_a_record_that_no_row_names() {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let photo = named_twice(&a).await;
    publish(&a, &[&a, &b]).await;
    delete_each_reference(&a, &b).await;
    let c = open(&c_store, Provenance::AppProvided).await;
    load_store(&a, &c).await;
    a.close().await.unwrap();
    b.close().await.unwrap();
    assert!(has_record(&c, photo));
    assert_eq!(listed(&c), [photo]);
    assert_protection_settled(&c);
    c.settle_files().await.unwrap();
    assert!(!has_record(&c, photo));
    assert_eq!(listed(&c), []);
    let writes = records(&c);
    assert_eq!(writes.len(), 1);
    let changes: Vec<_> = writes[0]
        .parts
        .iter()
        .flat_map(|part| &part.rows)
        .map(|change| (change.row.table.as_str(), &change.change.operation))
        .collect();
    assert!(
        matches!(changes.as_slice(), [("coven_files", coven_merge::Operation::Delete)]),
        "{changes:?}"
    );
    c.close().await.unwrap();
}

/// `photos` rows name their audience and one file each.
const PHOTOS: &str =
    "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL);
    CREATE INDEX photos_file ON photos(file);";

async fn open_photos(store: &TestStore) -> StoreDatabase {
    let photos = SyncedTable::new("photos", RowIdentity::IndependentUuid)
        .audience_column("audience")
        .file_column(FileColumn::new("file"));
    store
        .builder(vec![photos], vec![Migration::addition(1, "photos", PHOTOS)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// Ben's device has the store's rows, and his member then joins Gifts, where
/// two others each removed one of a file's two references. The load of Gifts
/// lists the file.
#[tokio::test]
async fn a_circle_that_becomes_readable_lists_its_unnamed_records() {
    let ids = SequentialIds::new();
    let [a_store, b_store, d_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open_photos(&a_store).await;
    let b = open_photos(&b_store).await;
    let d = open_photos(&d_store).await;
    let gifts = CircleId(uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0002));
    let circle = Audience::Circle(gifts);
    a_store.join_circle(&a, gifts);
    d_store.join_circle(&d, gifts);
    write_sql(
        &a,
        "INSERT INTO photos(id,audience) VALUES('00000000-0000-4000-8000-000000000001','store')",
    )
    .await;
    publish(&a, &[&a, &b, &d]).await;
    let audience = circle.to_string();
    let photo = a
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"gift".to_vec(), Place::Cloud)),
            move |sql, photo| {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES
                     ('00000000-0000-4000-8000-000000000002',?1,?2),
                     ('00000000-0000-4000-8000-000000000003',?1,?2)",
                    (photo, audience),
                )?;
                Ok(photo)
            },
        )
        .await
        .unwrap();
    publish(&a, &[&a, &d]).await;
    write_sql(&a, "DELETE FROM photos WHERE id='00000000-0000-4000-8000-000000000002'").await;
    write_sql(&d, "DELETE FROM photos WHERE id='00000000-0000-4000-8000-000000000003'").await;
    publish(&a, &[&a, &d]).await;
    publish(&d, &[&a, &d]).await;
    assert!(!has_record(&b, photo));
    b_store.join_circle(&b, gifts);
    let snapshot = frames(&a, circle.clone()).await;
    load_one(&b, id(circle), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert!(has_record(&b, photo));
    assert_eq!(listed(&b), [photo]);
    assert_protection_settled(&b);
    for db in [a, b, d] {
        db.close().await.unwrap();
    }
}

/// The snapshot is from before the file. The slots that the load replays
/// after it bring the file with two rows, and then delete one row each.
#[tokio::test]
async fn slots_that_a_load_replays_leave_their_unnamed_records_listed() {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let c = open(&c_store, Provenance::AppProvided).await;
    test_support::apply_entry(&a).await;
    test_support::apply_entry(&b).await;
    let snapshot = frames(&a, Audience::Store).await;
    let photo = named_twice(&a).await;
    let mut slots = records(&a);
    publish(&a, &[&a, &b]).await;
    write_sql(&a, "DELETE FROM files WHERE id='one'").await;
    write_sql(&b, "DELETE FROM files WHERE id='two'").await;
    slots.extend(records(&a));
    slots.extend(records(&b));
    let reload = test_support::reload(
        &c,
        vec![(id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))],
        slots.iter().map(stream).collect(),
        authorship(),
    )
    .await;
    c.load_snapshots::<test_support::pending::Record, _>(reload, None).await.unwrap();
    assert_eq!(count(&c, "files"), 0);
    assert!(has_record(&c, photo));
    assert_eq!(listed(&c), [photo]);
    assert_protection_settled(&c);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// Ana and Ben each point row 7 at a new file, neither seeing the other's
/// write, so one of the two files is named by a lost value alone.
#[tokio::test]
async fn a_load_lists_no_file_that_a_lost_value_alone_names() {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    stage(&a, b"first".to_vec(), true).await.unwrap();
    publish(&a, &[&a, &b]).await;
    let ana = stage(&a, b"ana".to_vec(), false).await.unwrap();
    let ben = stage(&b, b"ben".to_vec(), false).await.unwrap();
    publish(&a, &[&a, &b]).await;
    publish(&b, &[&a, &b]).await;
    let c = open(&c_store, Provenance::AppProvided).await;
    load_store(&a, &c).await;
    assert_eq!(c.lost_values().await.unwrap().len(), 1);
    assert_eq!(listed(&c), []);
    assert!(has_record(&c, ana));
    assert!(has_record(&c, ben));
    assert_protection_settled(&c);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

/// `pics` rows name a file, and a CHECK can fail once two devices' cells merge.
const PICS: &str = "CREATE TABLE pics(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT,
    low INTEGER NOT NULL,high INTEGER NOT NULL,CHECK(low<high));
    CREATE INDEX pics_file ON pics(file);";

async fn open_pics(store: &TestStore) -> StoreDatabase {
    let pics =
        SyncedTable::new("pics", RowIdentity::SharedKey).file_column(FileColumn::new("file"));
    store
        .builder(vec![pics], vec![Migration::addition(1, "pics", PICS)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// Ana's and Ben's writes, `anas` and `bens`, each title one picture, so its
/// row has a lost title in Ana's snapshot. In a slot after the snapshot she
/// dismisses it. A new device loads both, and the picture's file is protected
/// as on Ana's device, `shown` or taken out by the CHECK.
async fn a_load_applies_a_later_dismissal(anas: &str, bens: &str, shown: i64) {
    let ids = SequentialIds::new();
    let [a_store, b_store, c_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open_pics(&a_store).await;
    let b = open_pics(&b_store).await;
    a.staged_write::<_, _, _, _, DbError>(
        |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
        |sql, photo| {
            sql.execute("INSERT INTO pics VALUES('p',?1,'first',1,10)", [photo])?;
            Ok(())
        },
    )
    .await
    .unwrap();
    publish(&a, &[&a, &b]).await;
    write_sql(&a, anas).await;
    write_sql(&b, bens).await;
    publish(&a, &[&a, &b]).await;
    publish(&b, &[&a, &b]).await;
    let snapshot = frames(&a, Audience::Store).await;
    let titles: Vec<_> = a
        .lost_values()
        .await
        .unwrap()
        .into_iter()
        .filter(|value| matches!(value.lost, coven_database_base::Lost::Cell(_)))
        .collect();
    assert_eq!(titles.len(), 1);
    a.dismiss_lost_values(&titles).await.unwrap();
    let dismissal = records(&a).pop().unwrap();
    assert_eq!(dismissal.parts[0].dismissals.len(), 1);
    publish(&a, &[&a]).await;
    let c = open_pics(&c_store).await;
    let reload = test_support::reload(
        &c,
        vec![(id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))],
        vec![stream(&dismissal)],
        authorship(),
    )
    .await;
    c.load_snapshots::<test_support::pending::Record, _>(reload, None).await.unwrap();
    assert_eq!(count(&c, "pics"), shown);
    let references = |db: &StoreDatabase| {
        protection(db).into_iter().find(|(table, _)| table == "_coven_file_references").unwrap().1
    };
    assert_eq!(references(&c).len(), 1);
    assert_eq!(references(&c), references(&a));
    assert_eq!(listed(&c), listed(&a));
    assert_eq!(c.lost_values().await.unwrap(), a.lost_values().await.unwrap());
    assert_protection_settled(&c);
    for db in [a, b, c] {
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_load_applies_a_later_dismissal;
    a_load_applies_a_dismissal_of_a_row_the_rules_take_out(
        "UPDATE pics SET title='ana',low=5",
        "UPDATE pics SET title='ben',high=3",
        0
    );
    a_load_applies_a_dismissal_of_a_row_it_shows(
        "UPDATE pics SET title='ana'",
        "UPDATE pics SET title='ben'",
        1
    );
}

/// The rows of `tree` reference rows of the same table and name files.
#[tokio::test]
async fn a_load_lists_no_file_of_a_self_referencing_table() {
    const TREE: &str = "CREATE TABLE tree(id TEXT NOT NULL PRIMARY KEY,
        parent TEXT REFERENCES tree(id) ON DELETE CASCADE,file TEXT);
        CREATE INDEX tree_parent ON tree(parent); CREATE INDEX tree_file ON tree(file);";
    async fn open_tree(store: &TestStore) -> StoreDatabase {
        let tree =
            SyncedTable::new("tree", RowIdentity::SharedKey).file_column(FileColumn::new("file"));
        store
            .builder(vec![tree], vec![Migration::addition(1, "tree", TREE)])
            .namespaces(namespaces(Provenance::AppProvided))
            .open()
            .await
            .unwrap()
    }
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = open_tree(&a_store).await;
    let photos = a
        .staged_write::<_, _, _, _, DbError>(
            |batch| {
                Ok([b"root", b"leaf"]
                    .map(|bytes| batch.put_file("files", bytes.to_vec(), Place::Cloud)))
            },
            |sql, [root, leaf]| {
                sql.execute(
                    "INSERT INTO tree(id,parent,file) VALUES('root',NULL,?1),('leaf','root',?2)",
                    [root, leaf],
                )?;
                Ok([root, leaf])
            },
        )
        .await
        .unwrap();
    publish(&a, &[&a]).await;
    let b = open_tree(&b_store).await;
    load_store(&a, &b).await;
    assert_eq!(listed(&b), []);
    for photo in photos {
        assert!(has_record(&b, photo));
    }
    assert_protection_settled(&b);
    for db in [a, b] {
        db.close().await.unwrap();
    }
}

/// Ben points row three at a file in a write that he hasn't sent. The others
/// then delete the two rows that named it. In the snapshot that he loads, row
/// three names nothing: his queued write alone names the file.
#[tokio::test]
async fn a_load_lists_no_file_that_a_queued_write_alone_names() {
    let ids = SequentialIds::new();
    let [a_store, b_store, d_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let a = open(&a_store, Provenance::AppProvided).await;
    let b = open(&b_store, Provenance::AppProvided).await;
    let d = open(&d_store, Provenance::AppProvided).await;
    let photo = named_twice(&a).await;
    write_sql(&a, "INSERT INTO files(id) VALUES('three')").await;
    publish(&a, &[&a, &b, &d]).await;
    write_sql(&b, "UPDATE files SET file=(SELECT file FROM files WHERE id='one') WHERE id='three'")
        .await;
    write_sql(&a, "DELETE FROM files WHERE id='one'").await;
    write_sql(&d, "DELETE FROM files WHERE id='two'").await;
    publish(&a, &[&a, &d]).await;
    publish(&d, &[&a, &d]).await;
    assert_eq!(listed(&a), [photo]);
    load_store(&a, &b).await;
    assert_eq!(count(&b, "files"), 1);
    assert_eq!(records(&b).len(), 1);
    assert_eq!(listed(&b), []);
    assert!(has_record(&b, photo));
    assert_protection_settled(&b);
    for db in [a, b, d] {
        db.close().await.unwrap();
    }
}
