//! Which file records settling deletes (§17.2): those that no row references,
//! in the audiences that take this device's write now. A record of any other
//! audience waits, and holds back no other delete. A migration leaves only
//! such files to settle.

use coven_database::test_support::count;
use coven_database::test_support::files::{has_record, namespaces, open, stage, tables, SCHEMA};
use coven_database::test_support::{contents, local_device, records, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::{
    DbError, FileColumn, OldWrites, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;
use coven_foundation::id_source::{CircleId, FileId, SequentialIds};
use coven_merge::Audience;

const GIFTS: &str = "00000000-0000-4000-8000-000000000002";

/// `photos` rows name their audience and one file each.
const PHOTOS: &str =
    "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL);
    CREATE INDEX photos_file ON photos(file);";

fn photos(file_column: bool) -> Vec<SyncedTable> {
    let table =
        SyncedTable::new("photos", RowIdentity::IndependentUuid).audience_column("audience");
    vec![if file_column { table.file_column(FileColumn::new("file")) } else { table }]
}

fn gifts() -> CircleId {
    CircleId(uuid::Uuid::parse_str(GIFTS).unwrap())
}

/// A device of `store`'s whose member is in Gifts.
async fn in_gifts(store: &TestStore) -> StoreDatabase {
    let db = store
        .builder(photos(true), vec![Migration::addition(1, "photos", PHOTOS)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    store.join_circle(&db, gifts());
    db
}

fn row(n: u8) -> String {
    format!("00000000-0000-4000-8000-0000000000{n:02}")
}

/// Stage a photo in `audience` with a row of each of `rows` naming it.
async fn photo(db: &StoreDatabase, audience: &'static str, rows: &'static [u8]) -> FileId {
    db.staged_write::<_, _, _, _, DbError>(
        |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
        move |sql, file| {
            for n in rows {
                sql.execute(
                    "INSERT INTO photos(id,file,audience) VALUES(?1,?2,?3)",
                    (row(*n), file, audience),
                )?;
            }
            Ok(file)
        },
    )
    .await
    .unwrap()
}

async fn delete(db: &StoreDatabase, n: u8) {
    db.write(move |sql| {
        sql.execute("DELETE FROM photos WHERE id=?1", [row(n)])?;
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
}

/// Publish each of `from`'s waiting writes in a slot of its own, and apply
/// each on `to` in the same slot, so the devices count the same slots.
async fn share(from: &StoreDatabase, to: &[&StoreDatabase]) {
    for record in records(from) {
        coven_database::test_support::publish_through(from, record.header.position.number)
            .await
            .unwrap();
        for to in to {
            to.receive(record.clone().into()).await.unwrap();
        }
    }
}

/// Ben stages a photo that two rows of `audience` name, numbered from
/// `first`. Ana and Ben each delete one of the rows, neither seeing the
/// other's delete, and then both apply both: the file has no reference and
/// waits on each device.
async fn without_a_reference(
    ana: &StoreDatabase,
    ben: &StoreDatabase,
    audience: &'static str,
    rows: &'static [u8; 2],
) -> FileId {
    let file = photo(ben, audience, rows).await;
    share(ben, &[ana]).await;
    delete(ana, rows[0]).await;
    delete(ben, rows[1]).await;
    share(ana, &[ben]).await;
    share(ben, &[ana]).await;
    for db in [ana, ben] {
        assert!(has_record(db, file));
    }
    file
}

/// Whether `file` waits for a delete of its record.
fn waits(db: &StoreDatabase, file: FileId) -> bool {
    let waiting = "SELECT EXISTS(SELECT 1 FROM _coven_unreferenced_files WHERE file=?1)";
    db.inspect_writer(|sql, _| sql.query_row(waiting, [file], |r| r.get(0)).unwrap())
}

/// Whether this device keeps coven's copy of `file`'s bytes.
fn has_copy(db: &StoreDatabase, file: FileId) -> bool {
    let copy = "SELECT EXISTS(SELECT 1 FROM _coven_device_files WHERE file=?1)";
    db.inspect_writer(|sql, _| sql.query_row(copy, [file], |r| r.get(0)).unwrap())
}

/// The audiences of each write this device's queue holds past its first
/// `before`.
fn written_since(db: &StoreDatabase, before: usize) -> Vec<Vec<Audience>> {
    records(db)
        .into_iter()
        .skip(before)
        .map(|record| record.parts.into_iter().map(|part| part.audience).collect())
        .collect()
}

/// Ben's device keeps Gifts' record once he leaves Gifts, and goes on to
/// delete the store's. Ana, still in Gifts, deletes both.
#[tokio::test]
async fn a_left_circles_record_holds_back_no_other() {
    let ids = SequentialIds::new();
    let (ana_store, ben_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let (ana, ben) = (in_gifts(&ana_store).await, in_gifts(&ben_store).await);
    let store = without_a_reference(&ana, &ben, "store", &[1, 2]).await;
    let circle = without_a_reference(&ana, &ben, GIFTS, &[3, 4]).await;
    ben_store.leave_circle(&ben, gifts());
    let before = records(&ben).len();

    ben.settle_files().await.unwrap();

    assert!(!has_record(&ben, store));
    assert!(has_record(&ben, circle));
    assert!(waits(&ben, circle));
    assert!(has_copy(&ben, circle));
    assert_eq!(written_since(&ben, before), [vec![Audience::Store]]);
    ana.settle_files().await.unwrap();
    assert!(!has_record(&ana, store));
    assert!(!has_record(&ana, circle));
    ana.close().await.unwrap();
    ben.close().await.unwrap();
}

#[tokio::test]
async fn a_left_circles_record_alone_makes_no_write() {
    let ids = SequentialIds::new();
    let (ana_store, ben_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let (ana, ben) = (in_gifts(&ana_store).await, in_gifts(&ben_store).await);
    let circle = without_a_reference(&ana, &ben, GIFTS, &[1, 2]).await;
    ben_store.leave_circle(&ben, gifts());
    let before = records(&ben).len();

    ben.settle_files().await.unwrap();

    assert!(has_record(&ben, circle));
    assert_eq!(written_since(&ben, before), Vec::<Vec<Audience>>::new());
    ana.close().await.unwrap();
    ben.close().await.unwrap();
}

#[tokio::test]
async fn a_member_added_back_deletes_the_record() {
    let ids = SequentialIds::new();
    let (ana_store, ben_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let (ana, ben) = (in_gifts(&ana_store).await, in_gifts(&ben_store).await);
    let circle = without_a_reference(&ana, &ben, GIFTS, &[1, 2]).await;
    ben_store.leave_circle(&ben, gifts());
    ben.settle_files().await.unwrap();
    assert!(has_record(&ben, circle));

    ben_store.join_circle(&ben, gifts());
    ben.settle_files().await.unwrap();

    assert!(!has_record(&ben, circle));
    assert!(!waits(&ben, circle));
    ana.close().await.unwrap();
    ben.close().await.unwrap();
}

/// Gifts loads again after Ben is added back, and its record waits for the
/// load, while the store's is deleted.
#[tokio::test]
async fn a_reloading_circles_record_waits() {
    let ids = SequentialIds::new();
    let (ana_store, ben_store) = (TestStore::with_ids(&ids), TestStore::with_ids(&ids));
    let (ana, ben) = (in_gifts(&ana_store).await, in_gifts(&ben_store).await);
    let store = without_a_reference(&ana, &ben, "store", &[1, 2]).await;
    let circle = without_a_reference(&ana, &ben, GIFTS, &[3, 4]).await;
    ben.inspect_writer(|sql, call| {
        coven_database_base::reload_gate::require_reload::<
            coven_database::test_support::pending::Record,
        >(sql, call, &Audience::Circle(gifts()))
    })
    .unwrap();

    ben.settle_files().await.unwrap();

    assert!(!has_record(&ben, store));
    assert!(has_record(&ben, circle));
    assert!(waits(&ben, circle));
    ana.close().await.unwrap();
    ben.close().await.unwrap();
}

/// Ben left Gifts and keeps its rows. A breaking migration then drops the
/// file column, so the store's files and Gifts' have no reference.
#[tokio::test]
async fn a_migration_that_drops_a_left_circles_file_column_stops_no_settling() {
    let ben_store = TestStore::new();
    let ben = in_gifts(&ben_store).await;
    let store = photo(&ben, "store", &[1]).await;
    let circle = photo(&ben, GIFTS, &[2]).await;
    ben_store.leave_circle(&ben, gifts());
    ben.close().await.unwrap();
    let ben = ben_store
        .builder(
            photos(false),
            vec![
                Migration::addition(1, "photos", PHOTOS),
                Migration::breaking(
                    2,
                    "no files",
                    "DROP INDEX photos_file; ALTER TABLE photos DROP COLUMN file",
                    OldWrites::Drop,
                    photos(true),
                ),
            ],
        )
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    assert!(waits(&ben, store));
    assert!(waits(&ben, circle));

    ben.settle_files().await.unwrap();

    assert!(!has_record(&ben, store));
    assert!(has_record(&ben, circle));
    assert!(waits(&ben, circle));
    ben.close().await.unwrap();
}

/// How a breaking migration moves row 7's reference to its file.
#[derive(Clone, Copy)]
enum Moves {
    /// To the row's new key, 8.
    Rekey,
    /// To the file column of another synced table, `covers`.
    OtherTable,
}

impl Moves {
    fn statements(self) -> &'static str {
        match self {
            Self::Rekey => "UPDATE files SET id='8'",
            Self::OtherTable => {
                "CREATE TABLE covers(id TEXT NOT NULL PRIMARY KEY,file TEXT);
                 CREATE INDEX covers_file ON covers(file);
                 INSERT INTO covers(id,file) SELECT id,file FROM files;
                 DROP INDEX files_file;
                 ALTER TABLE files DROP COLUMN file"
            }
        }
    }

    fn tables(self) -> Vec<SyncedTable> {
        match self {
            Self::Rekey => tables(),
            Self::OtherTable => vec![
                SyncedTable::new("files", RowIdentity::SharedKey),
                SyncedTable::new("covers", RowIdentity::SharedKey)
                    .file_column(FileColumn::new("file")),
            ],
        }
    }

    /// The file that the row the reference moved to names.
    fn named(self, db: &StoreDatabase) -> FileId {
        let row = match self {
            Self::Rekey => "SELECT file FROM files WHERE id='8'",
            Self::OtherTable => "SELECT file FROM covers WHERE id='7'",
        };
        db.inspect_writer(|sql, _| sql.query_row(row, [], |r| r.get(0)).unwrap())
    }
}

/// A store whose row 7 names a file, opened again with the migration that
/// moves the reference.
async fn moved(store: &TestStore, moves: Moves) -> (StoreDatabase, FileId) {
    let db = open(store, Provenance::AppProvided).await;
    let file = stage(&db, b"photo".to_vec(), true).await.unwrap();
    db.close().await.unwrap();
    let db = store
        .builder(
            moves.tables(),
            vec![
                Migration::addition(1, "files", SCHEMA),
                Migration::breaking(2, "move", moves.statements(), OldWrites::Drop, tables()),
            ],
        )
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    (db, file)
}

async fn a_migration_that_moves_a_reference_leaves_no_entry(moves: Moves) {
    let store = TestStore::new();
    let (db, file) = moved(&store, moves).await;
    assert_eq!(count(&db, "_coven_unreferenced_files"), 0);
    assert!(has_record(&db, file));
    db.close().await.unwrap();
}

async fn a_file_whose_reference_a_migration_moved_keeps_its_record(moves: Moves) {
    let store = TestStore::new();
    let (db, file) = moved(&store, moves).await;
    let before = records(&db).len();

    db.settle_files().await.unwrap();

    assert!(has_record(&db, file));
    assert_eq!(written_since(&db, before), Vec::<Vec<Audience>>::new());
    assert_eq!(moves.named(&db), file);
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_migration_that_moves_a_reference_leaves_no_entry;
    a_migration_that_gives_a_row_a_new_key_leaves_no_entry(Moves::Rekey);
    a_migration_that_moves_a_file_column_to_another_table_leaves_no_entry(Moves::OtherTable);
}

coven_foundation::test_cases! {
    tokio::test;
    a_file_whose_reference_a_migration_moved_keeps_its_record;
    a_rekeyed_rows_file_keeps_its_record(Moves::Rekey);
    a_file_moved_to_another_table_keeps_its_record(Moves::OtherTable);
}

/// A join's device isn't registered until it applies the slot that admits it.
/// What it has applied before can leave a file with no reference.
#[tokio::test]
async fn a_device_settles_no_file_before_its_registration() {
    let ids = SequentialIds::new();
    let [ana_store, carol_store, ben_store] = [(); 3].map(|()| TestStore::with_ids(&ids));
    let ana = open(&ana_store, Provenance::AppProvided).await;
    let carol = open(&carol_store, Provenance::AppProvided).await;
    let ben = ben_store
        .builder(tables(), vec![Migration::addition(1, "files", SCHEMA)])
        .namespaces(namespaces(Provenance::AppProvided))
        .loading_store()
        .open()
        .await
        .unwrap();
    ben.initialize_joined_store("Household".into(), coven_merge::slot(1)).await.unwrap();
    let file = stage(&ana, b"photo".to_vec(), true).await.unwrap();
    ana.write(|sql| {
        sql.execute("INSERT INTO files(id,file) SELECT '8',file FROM files", [])?;
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    share(&ana, &[&carol, &ben]).await;
    for (db, id) in [(&ana, "7"), (&carol, "8")] {
        db.write(move |sql| {
            sql.execute("DELETE FROM files WHERE id=?1", [id])?;
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    }
    share(&ana, &[&carol, &ben]).await;
    share(&carol, &[&ana, &ben]).await;
    assert!(has_record(&ben, file));
    assert!(waits(&ben, file));
    let before = contents(&ben);

    ben.settle_files().await.unwrap();

    assert_eq!(contents(&ben), before);
    TestStore::register(&ben, local_device(&ben), 2);
    ben.settle_files().await.unwrap();
    assert!(!has_record(&ben, file));
    for db in [ana, carol, ben] {
        db.close().await.unwrap();
    }
}
