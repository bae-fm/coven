//! A file whose id a frozen lost value contains keeps its record until that
//! lost value goes, whatever migrations did to the lost value's table and
//! column (§17.2, §18.7).

use coven_database::test_support::files::{has_record, namespaces};
use coven_database::test_support::library::publish;
use coven_database::test_support::pictures::{
    first, listed, migrated, not_migrated, notes, point, tables,
};
use coven_database::test_support::snapshots::{frames, load_raised};
use coven_database::test_support::{records, MadeStores, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::types::Value;
use coven_database_base::{
    DbError, FileColumn, Lost, LostValue, OldWrites, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_transactions::Migration;
use coven_foundation::id_source::{CircleId, IdSource};
use coven_foundation::id_source::{FileId, SequentialIds};
use coven_merge::Audience;

/// A version 2 that changes nothing a file reference uses.
const INDEXED: &str = "CREATE INDEX notes_title ON notes(title)";
const COLUMN_RENAMED: &str = "ALTER TABLE pictures RENAME COLUMN file TO image";
const TABLE_RENAMED: &str = "ALTER TABLE pictures RENAME TO photos";

/// The tables once `name`'s rows name a file in each of `columns`.
fn naming(name: &str, columns: &[&str]) -> Vec<SyncedTable> {
    let mut table = SyncedTable::new(name, RowIdentity::SharedKey);
    for column in columns {
        table = table.file_column(FileColumn::new(*column));
    }
    vec![notes(), table]
}

/// Ana's device, once it kept a late write of Ben's as a lost value.
///
/// Ben's app hasn't migrated. He stores a photo in a new row 'two' and another
/// in row 'one'. Ana's app migrates to a version 2 that drops old writes. Ben
/// then sets row 'one' to the photo of row 'two', and Ana deletes row 'two'.
struct LateValue {
    /// Gives each of the test's devices its own id.
    ids: SequentialIds,
    /// Keeps the folder of Ana's store.
    _a_store: TestStore,
    a: StoreDatabase,
    /// The file that row 'one' names on Ana's device.
    first: FileId,
    /// The file that Ben's late write names, whose last other reference Ana
    /// removed.
    photo: FileId,
}

/// Ana's and Ben's stores as [`LateValue`] leaves them, with the first and the
/// late photo, made once for each version 2.
type LateStores = MadeStores<2, [FileId; 2]>;

/// The stores of a version 2 that changes nothing a file reference uses.
static INDEXED_STORES: LateStores = MadeStores::new();
/// The stores of a version 2 that renames the file column.
static RENAMED_STORES: LateStores = MadeStores::new();

/// Make Ana's and Ben's stores, where Ana's version 2 runs `sql` and leaves it
/// syncing `after`.
async fn late_stores(
    [a_store, b_store]: &[TestStore; 2],
    sql: &'static str,
    after: Vec<SyncedTable>,
) -> ([StoreDatabase; 2], [FileId; 2]) {
    let a = not_migrated(a_store).await;
    let b = not_migrated(b_store).await;
    let first = point(&b, "INSERT INTO pictures(id,file) VALUES('one',?1)").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    let photo = point(&b, "INSERT INTO pictures(id,file) VALUES('two',?1)").await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    a.close().await.unwrap();
    let a = migrated(a_store, sql, after, OldWrites::Drop).await;
    write(&b, "UPDATE pictures SET file=(SELECT file FROM pictures WHERE id='two') WHERE id='one'")
        .await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    write(&a, "DELETE FROM pictures WHERE id='two'").await;
    assert!(has_record(&a, photo));
    assert_eq!(listed(&a), []);
    ([a, b], [first, photo])
}

impl LateValue {
    /// The setup, with Ana's store opened by the app whose migrations are
    /// `versions` and which syncs `tables`.
    async fn open(
        made: &LateStores,
        sql: &'static str,
        after: fn() -> Vec<SyncedTable>,
        versions: Vec<Migration>,
        tables: Vec<SyncedTable>,
    ) -> Self {
        let ids = SequentialIds::new();
        let ([a_store, _], [first, photo]) =
            made.copy(&ids, async |stores| late_stores(stores, sql, after()).await).await;
        let a = a_store
            .builder(tables, versions)
            .namespaces(namespaces(Provenance::AppProvided))
            .open()
            .await
            .unwrap();
        Self { ids, _a_store: a_store, a, first, photo }
    }

    /// The setup whose version 2 keeps the names.
    async fn indexed() -> Self {
        let versions = vec![first(), version_two(INDEXED)];
        Self::open(&INDEXED_STORES, INDEXED, tables, versions, tables()).await
    }

    /// The setup whose version 2 renames the file column.
    async fn renamed() -> Self {
        let versions = vec![first(), version_two(COLUMN_RENAMED)];
        Self::open(&RENAMED_STORES, COLUMN_RENAMED, image_tables, versions, image_tables()).await
    }

    /// The setup whose version 2 keeps the names, opened by the app with a
    /// breaking version 3 that runs `sql` and leaves it syncing `after`.
    async fn migrated_again(sql: &'static str, after: Vec<SyncedTable>) -> Self {
        let versions = vec![
            first(),
            version_two(INDEXED),
            Migration::breaking(3, "again", sql, OldWrites::Drop, tables()),
        ];
        Self::open(&INDEXED_STORES, INDEXED, tables, versions, after).await
    }

    async fn close(self) {
        self.a.close().await.unwrap();
    }
}

/// The breaking version 2 that runs `sql` and drops old writes.
fn version_two(sql: &'static str) -> Migration {
    Migration::breaking(2, "change", sql, OldWrites::Drop, tables())
}

/// The tables once `pictures` names its files in `image`.
fn image_tables() -> Vec<SyncedTable> {
    naming("pictures", &["image"])
}

async fn write(db: &StoreDatabase, sql: &'static str) {
    db.write(move |app| {
        app.execute_batch(sql)?;
        Ok(())
    })
    .await
    .unwrap();
}

/// The lost value of `table`.
async fn lost_of(db: &StoreDatabase, table: &str) -> LostValue {
    let lost = db.lost_values().await.unwrap();
    let mut of_table: Vec<_> = lost.into_iter().filter(|value| value.table == table).collect();
    assert_eq!(of_table.len(), 1, "{of_table:?}");
    of_table.pop().unwrap()
}

/// The text of the lost row of `pictures` in its column `file`.
async fn lost_file(db: &StoreDatabase) -> String {
    let value = lost_of(db, "pictures").await;
    assert!(value.frozen, "{value:?}");
    let Lost::Row(cells) = value.lost else { panic!("a late write is kept as a row: {value:?}") };
    match cells.into_iter().find(|cell| cell.column == "file").map(|cell| cell.value) {
        Some(Value::Text(file)) => file,
        other => panic!("{other:?}"),
    }
}

/// `db` lists nothing, and settling writes nothing and keeps `file`'s record.
async fn keeps(db: &StoreDatabase, file: FileId) {
    assert_eq!(listed(db), []);
    let writes = records(db).len();
    db.settle_files().await.unwrap();
    assert_eq!(records(db).len(), writes);
    assert!(has_record(db, file));
}

/// The app writes the lost file into `sql`'s row, which then names it.
async fn restores(db: &StoreDatabase, sql: &'static str, file: FileId) {
    let lost = lost_file(db).await;
    assert_eq!(lost, file.0.to_string());
    db.write(move |app| {
        app.execute(sql, [lost])?;
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_file_that_a_frozen_lost_value_names_outlives_its_columns_rename() {
    let setup = LateValue::migrated_again(COLUMN_RENAMED, naming("pictures", &["image"])).await;
    keeps(&setup.a, setup.photo).await;
    restores(&setup.a, "UPDATE pictures SET image=?1 WHERE id='one'", setup.photo).await;
    let named: FileId = setup.a.inspect_writer(|db, _| {
        db.query_row("SELECT image FROM pictures WHERE id='one'", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(named, setup.photo);
    setup.close().await;
}

#[tokio::test]
async fn a_file_that_a_frozen_lost_value_names_outlives_its_tables_rename() {
    let setup = LateValue::migrated_again(TABLE_RENAMED, naming("photos", &["file"])).await;
    keeps(&setup.a, setup.photo).await;
    restores(&setup.a, "UPDATE photos SET file=?1 WHERE id='one'", setup.photo).await;
    let named: FileId = setup.a.inspect_writer(|db, _| {
        db.query_row("SELECT file FROM photos WHERE id='one'", [], |r| r.get(0)).unwrap()
    });
    assert_eq!(named, setup.photo);
    setup.close().await;
}

/// Ana's and Ben's stores once each pointed row 'one' at a new photo, neither
/// seeing the other's write, with the photo the row names and the one a lost
/// value names.
async fn two_edits([a_store, b_store]: &[TestStore; 2]) -> ([StoreDatabase; 2], [FileId; 2]) {
    let a = not_migrated(a_store).await;
    let b = not_migrated(b_store).await;
    point(&a, "INSERT INTO pictures(id,file) VALUES('one',?1)").await;
    publish(&a, &[&a, &b]).await;
    let anas = point(&a, "UPDATE pictures SET file=?1 WHERE id='one'").await;
    let bens = point(&b, "UPDATE pictures SET file=?1 WHERE id='one'").await;
    publish(&a, &[&a, &b]).await;
    publish(&b, &[&a, &b]).await;
    let named: FileId = a.inspect_writer(|db, _| {
        db.query_row("SELECT file FROM pictures WHERE id='one'", [], |r| r.get(0)).unwrap()
    });
    let lost = if named == anas { bens } else { anas };
    ([a, b], [named, lost])
}

/// After two concurrent edits of a row's file, Ana's app migrates to a version
/// 2 that runs `sql` and leaves it syncing `after`.
async fn a_lost_value_keeps_its_file_past(sql: &'static str, after: Vec<SyncedTable>) {
    static MADE: MadeStores<2, [FileId; 2]> = MadeStores::new();
    let ([a_store, _], [named, lost]) = MADE.copy(&SequentialIds::new(), two_edits).await;
    let a = migrated(&a_store, sql, after, OldWrites::Drop).await;
    lists_only(&a, named, lost).await;
    a.close().await.unwrap();
}

/// `db` lists `named` alone, and settling deletes its record and keeps
/// `lost`'s.
async fn lists_only(db: &StoreDatabase, named: FileId, lost: FileId) {
    assert!(has_record(db, lost));
    assert_eq!(listed(db), [named]);
    db.settle_files().await.unwrap();
    assert!(!has_record(db, named));
    assert!(has_record(db, lost));
}

#[tokio::test]
async fn a_dropped_columns_lost_value_keeps_its_file() {
    let sql = "DROP INDEX pictures_file; ALTER TABLE pictures DROP COLUMN file";
    a_lost_value_keeps_its_file_past(sql, naming("pictures", &[])).await;
}

#[tokio::test]
async fn a_dropped_tables_lost_value_keeps_its_file() {
    a_lost_value_keeps_its_file_past("DROP TABLE pictures", vec![notes()]).await;
}

#[tokio::test]
async fn a_stopped_tables_lost_value_keeps_its_file() {
    a_lost_value_keeps_its_file_past("", vec![notes()]).await;
}

/// Ana and Ben each insert a row with a photo and the same unique caption,
/// so a rule takes one row out. A migration then drops the table.
#[tokio::test]
async fn a_taken_out_row_of_a_dropped_table_keeps_its_file() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let captions = || {
        let unique = "CREATE UNIQUE INDEX pictures_caption ON pictures(caption)";
        vec![first(), Migration::breaking(2, "one caption each", unique, OldWrites::Drop, tables())]
    };
    let mut devices = Vec::new();
    for store in [&a_store, &b_store] {
        devices.push(
            store
                .builder(tables(), captions())
                .namespaces(namespaces(Provenance::AppProvided))
                .open()
                .await
                .unwrap(),
        );
    }
    let b = devices.pop().unwrap();
    let a = devices.pop().unwrap();
    let anas = point(&a, "INSERT INTO pictures(id,file,caption) VALUES('one',?1,'same')").await;
    let bens = point(&b, "INSERT INTO pictures(id,file,caption) VALUES('two',?1,'same')").await;
    publish(&a, &[&a, &b]).await;
    publish(&b, &[&a, &b]).await;
    let shown: FileId = a.inspect_writer(|db, _| {
        db.query_row("SELECT file FROM pictures", [], |r| r.get(0)).unwrap()
    });
    let taken_out = if shown == anas { bens } else { anas };
    a.close().await.unwrap();
    let mut versions = captions();
    versions.push(Migration::breaking(
        3,
        "no pictures",
        "DROP TABLE pictures",
        OldWrites::Drop,
        tables(),
    ));
    let a = a_store
        .builder(vec![notes()], versions)
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    lists_only(&a, shown, taken_out).await;
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn an_excluded_write_under_an_old_name_keeps_its_file() {
    let setup = LateValue::renamed().await;
    keeps(&setup.a, setup.photo).await;
    setup.close().await;
}

#[tokio::test]
async fn a_load_keeps_the_file_of_a_lost_value_under_an_old_name() {
    let setup = LateValue::renamed().await;
    publish(&setup.a, &[&setup.a]).await;
    let c_store = TestStore::with_ids(&setup.ids);
    let c = c_store
        .builder(image_tables(), vec![first(), version_two(COLUMN_RENAMED)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap();
    let snapshot = frames(&setup.a, Audience::Store).await;
    load_raised(&c, &snapshot).await;
    assert!(has_record(&c, setup.photo));
    keeps(&c, setup.photo).await;
    c.close().await.unwrap();
    setup.close().await;
}

/// The dismissal's own write deletes the record: no later write has to.
#[tokio::test]
async fn dismissing_a_lost_value_under_an_old_name_deletes_its_files_record() {
    let setup = LateValue::migrated_again(TABLE_RENAMED, naming("photos", &["file"])).await;
    let lost = lost_of(&setup.a, "pictures").await;
    setup.a.dismiss_lost_values(&[lost]).await.unwrap();
    assert!(!has_record(&setup.a, setup.photo));
    assert!(has_record(&setup.a, setup.first));
    assert_eq!(listed(&setup.a), []);
    let dismissal = records(&setup.a).pop().unwrap();
    let rows: Vec<_> = dismissal
        .parts
        .iter()
        .flat_map(|part| &part.rows)
        .map(|change| (change.row.table.as_str(), &change.change.operation))
        .collect();
    assert!(
        matches!(rows.as_slice(), [("coven_files", coven_merge::Operation::Delete)]),
        "{rows:?}"
    );
    setup.close().await;
}

/// The setup, whose version 3 renames the file column and adds a new file
/// column under the old name, in which row 'one' names a third photo.
async fn a_new_file_column_under_the_old_name() -> (LateValue, FileId) {
    let sql = "ALTER TABLE pictures RENAME COLUMN file TO image;
               ALTER TABLE pictures ADD COLUMN file TEXT;
               CREATE INDEX pictures_new_file ON pictures(file)";
    let setup = LateValue::migrated_again(sql, naming("pictures", &["image", "file"])).await;
    let third = point(&setup.a, "UPDATE pictures SET file=?1 WHERE id='one'").await;
    (setup, third)
}

#[tokio::test]
async fn clearing_a_new_column_under_the_old_name_releases_its_own_file() {
    let (setup, third) = a_new_file_column_under_the_old_name().await;
    write(&setup.a, "UPDATE pictures SET file=NULL WHERE id='one'").await;
    assert!(!has_record(&setup.a, third));
    keeps(&setup.a, setup.photo).await;
    setup.close().await;
}

#[tokio::test]
async fn dismissing_under_a_new_column_of_the_old_name_releases_the_lost_values_file() {
    let (setup, third) = a_new_file_column_under_the_old_name().await;
    let lost = lost_of(&setup.a, "pictures").await;
    setup.a.dismiss_lost_values(&[lost]).await.unwrap();
    assert!(!has_record(&setup.a, setup.photo));
    keeps(&setup.a, third).await;
    setup.close().await;
}

#[tokio::test]
async fn a_new_text_column_under_the_old_name_leaves_the_file_named() {
    let sql = "ALTER TABLE pictures RENAME COLUMN file TO image;
               ALTER TABLE pictures ADD COLUMN file TEXT";
    let setup = LateValue::migrated_again(sql, naming("pictures", &["image"])).await;
    keeps(&setup.a, setup.photo).await;
    let lost = lost_of(&setup.a, "pictures").await;
    setup.a.dismiss_lost_values(&[lost]).await.unwrap();
    assert!(!has_record(&setup.a, setup.photo));
    setup.close().await;
}

/// Ben's late write also deleted the record of row 'one's first photo, and
/// Ana's device kept that delete as a lost value. A record's own lost value
/// names no file.
#[tokio::test]
async fn a_refused_delete_of_a_files_record_keeps_no_record() {
    let setup = LateValue::indexed().await;
    assert!(lost_of(&setup.a, "coven_files").await.frozen);
    write(&setup.a, "UPDATE pictures SET file=NULL WHERE id='one'").await;
    assert!(!has_record(&setup.a, setup.first));
    keeps(&setup.a, setup.photo).await;
    setup.close().await;
}

/// A frozen lost value of a circle's row has, in a text column, the id of a
/// photo of the store, under the table and key of the store row that names the
/// photo. The photo's record goes when that row stops naming it.
#[tokio::test]
async fn a_lost_value_of_a_circle_keeps_no_record_of_the_store() {
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT);
        CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,file TEXT,
            caption TEXT);
        CREATE INDEX photos_file ON photos(file)";
    let synced = || {
        let photos = SyncedTable::new("photos", RowIdentity::IndependentUuid)
            .audience_column("audience")
            .file_column(FileColumn::new("file"));
        vec![notes(), photos]
    };
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let gifts = CircleId(ids.new_id());
    let open = async |store: &TestStore, versions: Vec<Migration>| {
        let db = store
            .builder(synced(), versions)
            .namespaces(namespaces(Provenance::AppProvided))
            .open()
            .await
            .unwrap();
        store.join_circle(&db, gifts);
        db
    };
    let version_one = || vec![Migration::addition(1, "tables", SCHEMA)];
    let a = open(&a_store, version_one()).await;
    let b = open(&b_store, version_one()).await;
    let photo = a
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
            move |sql, file| {
                sql.execute(
                    "INSERT INTO photos(id,audience,file)
                     VALUES('00000000-0000-4000-8000-000000000002','store',?1)",
                    coven_database_base::params![file],
                )?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    a.write(move |sql| {
        sql.execute(
            "INSERT INTO photos(id,audience,caption)
             VALUES('00000000-0000-4000-8000-000000000001',?1,'first')",
            coven_database_base::params![gifts],
        )?;
        Ok(())
    })
    .await
    .unwrap();
    publish(&a, &[&a, &b]).await;
    a.close().await.unwrap();
    let mut versions = version_one();
    versions.push(Migration::breaking(2, "change", INDEXED, OldWrites::Drop, synced()));
    let a = open(&a_store, versions).await;
    a.exclude_later_writes(2).await;
    let applied = a.applied_slot().await.unwrap();
    a.install_schema_fixture(Audience::Circle(gifts), 2, applied).await.unwrap();
    write(
        &b,
        "UPDATE photos SET caption=(SELECT file FROM photos WHERE audience='store')
         WHERE id='00000000-0000-4000-8000-000000000001'",
    )
    .await;
    a.receive(records(&b).pop().unwrap().into()).await.unwrap();
    // The row moves to the store, where it shares the photo of the other row,
    // which then goes.
    write(
        &a,
        "UPDATE photos SET audience='store',
             file=(SELECT file FROM photos WHERE id='00000000-0000-4000-8000-000000000002')
         WHERE id='00000000-0000-4000-8000-000000000001';
         DELETE FROM photos WHERE id='00000000-0000-4000-8000-000000000002'",
    )
    .await;
    assert!(lost_of(&a, "photos").await.frozen);
    assert!(has_record(&a, photo));

    write(&a, "UPDATE photos SET file=NULL").await;
    assert!(!has_record(&a, photo));
    assert_eq!(listed(&a), []);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
