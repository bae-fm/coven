use crate::test_support::files::{
    namespaces, reaches_an_internal_table, runs_too_early, stage, tables, trigger_is_refused,
    upload_queue_agrees, writes_a_synced_table,
};
use crate::test_support::TestStore;
use crate::FileDatabase;
use coven_database_base::{DbError, Provenance};
use coven_database_transactions::Migration;

/// The app's files table, and a local table its triggers keep: how many of
/// its files wait in the queue, and the first one's place.
const FOLLOWED: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT);
     CREATE TABLE queued(id INTEGER PRIMARY KEY CHECK(id=1), files INTEGER NOT NULL, first INTEGER);
     INSERT INTO queued VALUES(1,0,NULL);
     CREATE TRIGGER file_queued AFTER INSERT ON coven_upload_queue BEGIN
         UPDATE queued SET files=files+1, first=min(coalesce(first,NEW.position),NEW.position);
     END;
     CREATE TRIGGER file_left AFTER DELETE ON coven_upload_queue BEGIN
         UPDATE queued SET files=files-1,
             first=(SELECT min(position) FROM coven_upload_queue);
     END;";

async fn open(store: &TestStore, schema: &'static str) -> crate::StoreDatabase {
    store
        .builder(tables(), vec![Migration::addition(1, "files", schema)])
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// A local trigger on `coven_upload_queue` keeps the app's own count of its
/// queued files, in the transaction that queues or retires each, and a live
/// query over that count reruns with it (§4, §9.4).
#[tokio::test]
async fn a_local_trigger_follows_each_file_into_and_out_of_the_queue() {
    let store = TestStore::new();
    let db = open(&store, FOLLOWED).await;
    let owner = FileDatabase::new(db.clone());
    let mut queued: coven_database_base::LiveQuery<_, DbError> = db.subscribe(
        crate::test_utils::LiveSql::of("SELECT files,first FROM queued", |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
        })
        .one(),
    );
    assert_eq!(queued.next_inline().await.unwrap().unwrap(), (0, None));
    stage(&db, b"take".to_vec(), true).await.unwrap();
    let first = owner.uploads().await.unwrap()[0].id;
    assert_eq!(queued.next_inline().await.unwrap().unwrap(), (1, Some(first)));
    assert!(upload_queue_agrees(&db));
    // A newer file for row 7 leaves the first with no reference, which
    // deletes its record and takes it out of the queue: one file is queued,
    // at the newer upload's place.
    stage(&db, b"retake".to_vec(), false).await.unwrap();
    let uploads = owner.uploads().await.unwrap();
    assert_eq!(uploads.len(), 1);
    let second = uploads[0].id;
    assert_ne!(second, first);
    assert_eq!(queued.next_inline().await.unwrap().unwrap(), (1, Some(second)));
    assert!(upload_queue_agrees(&db));
    owner.complete_upload(second, ()).await.unwrap();
    assert_eq!(queued.next_inline().await.unwrap().unwrap(), (0, None));
    assert!(upload_queue_agrees(&db));
    db.close().await.unwrap();
}

/// The app's files table, and a local table its triggers fill with each
/// change of the queue they hear: whether the file's record is there, or for a
/// change of `stored` its new value. A before-commit function that follows
/// only that table counts its runs.
const HEARD: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT);
     CREATE TABLE heard(step INTEGER PRIMARY KEY, change TEXT NOT NULL, value INTEGER NOT NULL);
     CREATE TABLE ran(id INTEGER PRIMARY KEY);
     CREATE TRIGGER file_queued AFTER INSERT ON coven_upload_queue BEGIN
         INSERT INTO heard(change,value)
         VALUES('queued',EXISTS(SELECT 1 FROM coven_files WHERE id=NEW.file));
     END;
     CREATE TRIGGER file_stored AFTER UPDATE OF stored ON coven_upload_queue BEGIN
         INSERT INTO heard(change,value) VALUES('stored',NEW.stored);
     END;
     CREATE TRIGGER file_left AFTER DELETE ON coven_upload_queue BEGIN
         INSERT INTO heard(change,value)
         VALUES('left',EXISTS(SELECT 1 FROM coven_files WHERE id=OLD.file));
     END;";

/// Every change the triggers of `HEARD` heard since the last call, in order.
async fn heard(db: &crate::StoreDatabase) -> Vec<(String, i64)> {
    let heard = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT change,value FROM heard ORDER BY step",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )?)
        })
        .await
        .unwrap();
    crate::write::tests::sql(db, "DELETE FROM heard").await.unwrap();
    heard
}

fn changes(changes: &[(&str, i64)]) -> Vec<(String, i64)> {
    changes.iter().map(|(change, value)| (change.to_string(), *value)).collect()
}

/// What a trigger on the queue can count on (§9.4): a file's record is there
/// as the file is queued, a file whose record a write deletes leaves the queue
/// after the record went and before the write's new files are queued, the
/// trigger hears the bytes being stored, and a before-commit function that
/// follows a table the trigger writes runs.
#[tokio::test]
async fn a_queue_trigger_hears_each_file_queued_stored_and_leaving() {
    let store = TestStore::new();
    let db = store
        .builder(tables(), vec![Migration::addition(1, "files", HEARD)])
        .namespaces(namespaces(Provenance::AppProvided))
        .before_commit(&["heard"], |sql| {
            sql.execute("INSERT INTO ran DEFAULT VALUES", [])?;
            Ok(())
        })
        .open()
        .await
        .unwrap();
    let owner = FileDatabase::new(db.clone());
    let ran = || async {
        db.read(|sql| {
            Ok::<_, DbError>(sql.query_row("SELECT count(*) FROM ran", [], |r| r.get::<_, i64>(0))?)
        })
        .await
        .unwrap()
    };
    let before = ran().await;
    stage(&db, b"take".to_vec(), true).await.unwrap();
    assert_eq!(ran().await - before, 1, "the write that queued the file ran the function");
    assert_eq!(heard(&db).await, changes(&[("queued", 1)]));
    stage(&db, b"retake".to_vec(), false).await.unwrap();
    assert_eq!(heard(&db).await, changes(&[("left", 0), ("queued", 1)]));
    let second = owner.uploads().await.unwrap()[0].id;
    owner.complete_upload(second, ()).await.unwrap();
    assert_eq!(heard(&db).await, changes(&[("stored", 1), ("left", 1)]));
    db.close().await.unwrap();
}

const FILES: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT)";

// A trigger on `coven_upload_queue` is the app's local trigger, as one on
// `coven_pins` is: it runs after the change, writes only local tables, and
// reads only what app SQL may. Coven refuses any other as the migration
// declaring it ends, and the app still can't write the table (§9.4).
coven_foundation::test_cases! {
    tokio::test;
    trigger_is_refused;
    a_queue_trigger_before_the_change_is_refused(
        FILES,
        "CREATE TRIGGER skip BEFORE INSERT ON coven_upload_queue BEGIN SELECT RAISE(IGNORE); END",
        runs_too_early("coven_upload_queue")
    );
    a_queue_trigger_writing_a_synced_table_is_refused(
        FILES,
        "CREATE TRIGGER title AFTER INSERT ON coven_upload_queue BEGIN UPDATE files SET title='queued'; END",
        writes_a_synced_table("title")
    );
    a_queue_trigger_reading_the_queues_bookkeeping_is_refused(
        FILES,
        "CREATE TABLE sources(original BLOB NOT NULL PRIMARY KEY);
             CREATE TRIGGER copy AFTER INSERT ON coven_upload_queue BEGIN
                 INSERT INTO sources SELECT original FROM _coven_file_uploads WHERE id=NEW.position;
             END",
        reaches_an_internal_table("_coven_file_uploads")
    );
}

/// The app follows `coven_upload_queue` and writes none of its rows (§9.4).
#[tokio::test]
async fn the_app_writes_no_queue_entry() {
    let store = TestStore::new();
    let db = open(&store, FOLLOWED).await;
    for statement in
        ["INSERT INTO coven_upload_queue VALUES('f',1,0)", "DELETE FROM coven_upload_queue"]
    {
        let error = crate::write::tests::sql(&db, statement).await.unwrap_err();
        assert!(
            matches!(&error, DbError::InternalTable { table } if table == "coven_upload_queue"),
            "{statement}: {error:?}"
        );
    }
    db.close().await.unwrap();
}
