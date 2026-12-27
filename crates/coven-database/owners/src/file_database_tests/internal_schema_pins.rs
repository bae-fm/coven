use crate::test_support::count;
use crate::test_support::files::{
    complete_uploads, namespaces, pins_agree, reaches_an_internal_table, runs_too_early, stage,
    tables, trigger_is_refused, writes_a_synced_table,
};
use crate::test_support::TestStore;
use crate::FileDatabase;
use coven_database_base::{DbError, Provenance};
use coven_database_transactions::Migration;

/// The app's files table, and a local table its triggers keep: the rows
/// whose file this device has pinned.
const FOLLOWED: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT);
     CREATE TABLE pinned_files(id TEXT NOT NULL PRIMARY KEY);
     CREATE TRIGGER file_pinned AFTER INSERT ON coven_pins BEGIN
         INSERT INTO pinned_files SELECT id FROM files WHERE file=NEW.file;
     END;
     CREATE TRIGGER file_unpinned AFTER DELETE ON coven_pins BEGIN
         DELETE FROM pinned_files WHERE id IN (SELECT id FROM files WHERE file=OLD.file);
     END;";

async fn open(store: &TestStore, migrations: Vec<Migration>) -> crate::StoreDatabase {
    store
        .builder(tables(), migrations)
        .namespaces(namespaces(Provenance::AppProvided))
        .open()
        .await
        .unwrap()
}

/// Stage row 7's file and store it, then pin a whole copy of it.
async fn pin_stored(db: &crate::StoreDatabase) -> coven_database_domains::FileRef {
    let file = stage(db, b"take".to_vec(), true).await.unwrap();
    // Queued, the file is on this device only: it can't be pinned yet.
    let owner = FileDatabase::new(db.clone());
    assert!(owner.kept(&db.file_ref(file).await.unwrap()).await.is_err());
    complete_uploads(db).await;
    let file = db.file_ref(file).await.unwrap();
    crate::database::file_database::tests::pin_whole(db, &file, "whole").await.unwrap();
    file
}

/// A local trigger on `coven_pins` keeps the app's own table of pinned
/// files, in the transaction that changes the pin, and a live query over
/// that table reruns with it (§9.4, §17.8). The unpin is a step of the
/// app's write, beside its own change to the row: the trigger follows it in
/// that write, the row and the pin change together, and a live query over
/// `coven_pins` runs once for the write. The namespace's budget then holds
/// nothing, so the same write evicts the copy, whose name's removal is
/// settled once it has committed.
#[tokio::test]
async fn a_local_trigger_follows_each_pin_as_it_changes() {
    let store = TestStore::new();
    let db = open(&store, vec![Migration::addition(1, "files", FOLLOWED)]).await;
    let mut pinned: coven_database_base::LiveQuery<_, DbError> = db.subscribe(
        crate::test_utils::LiveSql::of("SELECT id FROM pinned_files ORDER BY id", |r| {
            r.get::<_, String>(0)
        }),
    );
    let mut pins: coven_database_base::LiveQuery<_, DbError> = db
        .subscribe(crate::test_utils::LiveSql::of("SELECT file FROM coven_pins", |r| {
            r.get::<_, String>(0)
        }))
        .process(Ok);
    assert!(pinned.next_inline().await.unwrap().unwrap().is_empty());
    assert!(pins.next_inline().await.unwrap().unwrap().is_empty());
    let file = pin_stored(&db).await;
    assert_eq!(pinned.next_inline().await.unwrap().unwrap(), ["7"]);
    assert_eq!(pins.next_inline().await.unwrap().unwrap(), [file.id().to_string()]);
    assert!(pins_agree(&db));
    let writes = pins.runs().writes();
    let id = file.id();
    assert_eq!(count(&db, "_coven_cache"), 1);
    db.write(|sql| sql.set_cache_budget("files", 0)).await.unwrap();
    db.write(move |sql| {
        sql.execute("UPDATE files SET title='kept elsewhere' WHERE id='7'", [])?;
        // The write's later SQL sees the step: the trigger already ran.
        assert_eq!(
            sql.query_row("SELECT count(*) FROM pinned_files", [], |r| r.get::<_, i64>(0))?,
            1
        );
        sql.unpin(&[id])?;
        assert_eq!(
            sql.query_row("SELECT count(*) FROM pinned_files", [], |r| r.get::<_, i64>(0))?,
            0
        );
        Ok(())
    })
    .await
    .unwrap();
    assert!(pinned.next_inline().await.unwrap().unwrap().is_empty());
    assert!(pins.next_inline().await.unwrap().unwrap().is_empty());
    assert_eq!(pins.runs().writes(), writes + 1);
    assert!(pins_agree(&db));
    assert_eq!(count(&db, "_coven_cache"), 0);
    assert_eq!(count(&db, "_coven_file_removals"), 0);
    let title = db
        .read(|sql| {
            Ok::<_, DbError>(
                sql.query_row("SELECT title FROM files WHERE id='7'", [], |r| {
                    r.get::<_, String>(0)
                })?,
            )
        })
        .await
        .unwrap();
    assert_eq!(title, "kept elsewhere");
    db.close().await.unwrap();
}

/// Evicting a pinned file is a step of the app's write too: its copy and
/// its pin go in that write, beside the app's change, which a local trigger
/// on `coven_pins` follows. A write that evicts and then fails keeps both.
#[tokio::test]
async fn an_eviction_goes_with_its_write() {
    let store = TestStore::new();
    let db = open(&store, vec![Migration::addition(1, "files", FOLLOWED)]).await;
    let id = pin_stored(&db).await.id();
    let failed = db
        .write(move |sql| {
            sql.evict_file(id)?;
            Err::<(), _>(DbError::Invariant { what: "the app gives up" })
        })
        .await;
    assert!(matches!(failed, Err(DbError::Invariant { .. })));
    assert_eq!(count(&db, "_coven_cache"), 1);
    db.write(move |sql| {
        sql.execute("UPDATE files SET title='not kept' WHERE id='7'", [])?;
        sql.evict_file(id)?;
        assert_eq!(
            sql.query_row("SELECT count(*) FROM pinned_files", [], |r| r.get::<_, i64>(0))?,
            0
        );
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(count(&db, "_coven_cache"), 0);
    assert_eq!(count(&db, "_coven_file_removals"), 0);
    assert_eq!(db.files_pinned(vec![id]).await.unwrap(), vec![Some(false)]);
    assert!(pins_agree(&db));
    db.close().await.unwrap();
}

/// A migration leaves a pin that stayed the same alone: the app's triggers
/// see no change.
#[tokio::test]
async fn a_migration_leaves_each_unchanged_pin_alone() {
    let store = TestStore::new();
    let migrations = |extra: bool| {
        let mut migrations = vec![Migration::addition(
            1,
            "files",
            "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT);
             CREATE TABLE pin_changes(id INTEGER PRIMARY KEY, kind TEXT NOT NULL);
             CREATE TRIGGER pin_added AFTER INSERT ON coven_pins BEGIN
                 INSERT INTO pin_changes(kind) VALUES('added');
             END;
             CREATE TRIGGER pin_removed AFTER DELETE ON coven_pins BEGIN
                 INSERT INTO pin_changes(kind) VALUES('removed');
             END;",
        )];
        if extra {
            migrations.push(Migration::addition(
                2,
                "notes",
                "ALTER TABLE files ADD COLUMN note TEXT",
            ));
        }
        migrations
    };
    let db = open(&store, migrations(false)).await;
    pin_stored(&db).await;
    async fn changes(db: &crate::StoreDatabase) -> Result<Vec<String>, DbError> {
        db.read(|sql| {
            Ok(sql
                .query("SELECT kind FROM pin_changes ORDER BY id", [], |r| r.get::<_, String>(0))?)
        })
        .await
    }
    let pinned = changes(&db).await.unwrap();
    assert_eq!(pinned, ["added"]);
    db.close().await.unwrap();
    let db = open(&store, migrations(true)).await;
    assert_eq!(changes(&db).await.unwrap(), pinned);
    assert!(pins_agree(&db));
    db.close().await.unwrap();
}

const FILES: &str = "CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,file TEXT,title TEXT)";

// A trigger on `coven_pins` is the app's local trigger: it runs after the
// change, writes only local tables, itself or through the triggers it
// fires, and reads and calls only what app SQL may. Coven refuses any
// other as the migration declaring it ends, and the app still can't write
// the table (§9.4).
coven_foundation::test_cases! {
    tokio::test;
    trigger_is_refused;
    a_pin_trigger_before_the_change_is_refused(
        FILES,
        "CREATE TRIGGER skip BEFORE INSERT ON coven_pins BEGIN SELECT RAISE(IGNORE); END",
        runs_too_early("coven_pins")
    );
    a_pin_trigger_naming_no_time_is_refused(
        FILES,
        "CREATE TRIGGER skip INSERT ON coven_pins BEGIN SELECT 1; END",
        runs_too_early("coven_pins")
    );
    a_pin_trigger_writing_a_synced_table_is_refused(
        FILES,
        "CREATE TRIGGER title AFTER INSERT ON coven_pins BEGIN UPDATE files SET title='pinned'; END",
        writes_a_synced_table("title")
    );
    a_pin_trigger_reaching_a_synced_table_through_another_is_refused(
        FILES,
        "CREATE TABLE seen(file TEXT NOT NULL PRIMARY KEY);
             CREATE TRIGGER seen AFTER DELETE ON coven_pins BEGIN INSERT INTO seen VALUES(OLD.file); END;
             CREATE TRIGGER titled AFTER INSERT ON seen BEGIN UPDATE files SET title='unpinned'; END",
        writes_a_synced_table("titled")
    );
    a_pin_trigger_deleting_the_cache_is_refused(
        FILES,
        coven_database_base::internal_schema::pins::TRIGGER_DELETING_THE_CACHE,
        reaches_an_internal_table("_coven_cache")
    );
    a_pin_trigger_reading_the_cache_is_refused(
        FILES,
        "CREATE TABLE cached(path TEXT NOT NULL PRIMARY KEY);
             CREATE TRIGGER copy AFTER INSERT ON coven_pins BEGIN
                 INSERT INTO cached SELECT path FROM _coven_cache;
             END",
        reaches_an_internal_table("_coven_cache")
    );
    a_pin_trigger_reading_what_uploads_is_refused(
        FILES,
        "CREATE TABLE sending(files TEXT NOT NULL PRIMARY KEY);
             CREATE TRIGGER sent AFTER DELETE ON coven_pins BEGIN
                 INSERT INTO sending SELECT object FROM _coven_sending;
             END",
        reaches_an_internal_table("_coven_sending")
    );
}

/// The app follows `coven_pins` and writes none of its rows (§9.4).
#[tokio::test]
async fn the_app_writes_no_pin() {
    let store = TestStore::new();
    let db = open(&store, vec![Migration::addition(1, "files", FOLLOWED)]).await;
    for statement in ["INSERT INTO coven_pins VALUES('file')", "DELETE FROM coven_pins"] {
        let error = crate::write::tests::sql(&db, statement).await.unwrap_err();
        assert!(
            matches!(&error, DbError::InternalTable { table } if table == "coven_pins"),
            "{statement}: {error:?}"
        );
    }
    db.close().await.unwrap();
}
