//! A change or a snapshot row of a table that the app doesn't declare and that
//! no migration of the device stopped: the device passes nothing of it by.

use super::*;

/// The error that names `table`.
fn names(error: DbError, table: &str) {
    let error = match error {
        DbError::Snapshot(coven_database_base::SnapshotError::Body { error, .. }) => *error,
        error => error,
    };
    assert!(
        matches!(&error, DbError::UndeclaredTable { table: found } if found == table),
        "{error:?}"
    );
}

/// How a device came to have `rows` without declaring it.
#[derive(Clone, Copy)]
enum Install {
    /// A new install of an app that leaves the table out.
    New,
    /// One that skipped the release that created the table.
    Skipped,
}

/// A store whose app leaves `rows` and `pins` out, installed as `install`
/// says, which has no migration that stopped them.
async fn leaving_out(store: &TestStore, install: Install) -> StoreDatabase {
    if let Install::Skipped = install {
        let first = vec![migrations().remove(0)];
        store.builder(notes(), first).open().await.unwrap().close().await.unwrap();
    }
    let db = synced_with(store, stopped()).await;
    assert_eq!(count(&db, "SELECT count(*) FROM rows"), 0);
    db
}

/// The device stops at a received change of the table, applying nothing of its
/// write, and goes on with an app that declares the table, which syncs its rows
/// both ways.
async fn a_received_change_stops_the_device_until_its_app_declares_the_table(install: Install) {
    let store = TestStore::new();
    let db = leaving_out(&store, install).await;
    let applied = db.applied_slot().await.unwrap();
    let change = insert_with_note();
    names(db.receive(change.clone().into()).await.unwrap_err(), "rows");
    assert_eq!(db.applied_slot().await.unwrap(), applied);
    assert_eq!(count(&db, "SELECT count(*) FROM notes"), 0);
    db.close().await.unwrap();
    let db = open(&store, all()).await;
    db.receive(change.into()).await.unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM rows WHERE b='one'"), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM notes WHERE title='ben'"), 1);
    write(&db, row(2, Audience::Store, "two", None)).await;
    let sent = coven_database::test_support::records(&db);
    assert_eq!(sent.last().unwrap().parts[0].rows[0].row.table, "rows");
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_received_change_stops_the_device_until_its_app_declares_the_table;
    on_a_new_install(Install::New);
    on_a_device_that_skipped_the_release_that_created_it(Install::Skipped);
}

/// A new install of a release that leaves out `rows`, which one migration stops
/// and a later one, breaking by its change of `notes` too, starts again: a
/// change made after the start stops it, and a release that declares `rows`
/// opens with no migration and applies the change.
#[tokio::test]
async fn a_release_may_declare_a_restarted_table_after_one_that_left_it_out() {
    let store = TestStore::new();
    let restarting = || {
        let mut later = stopping();
        let statement = "UPDATE notes SET title=title";
        later.push(Migration::breaking(4, "sync again", statement, OldWrites::Drop, stopped()));
        later
    };
    let db = store.builder(stopped(), restarting()).open().await.unwrap();
    connect(&db).await;
    for device in [store.device(), DeviceId(101)] {
        TestStore::register(&db, device, 1);
    }
    let mut change = insert_with_note();
    change.header.schema_version = 4;
    names(db.receive(change.clone().into()).await.unwrap_err(), "rows");
    db.close().await.unwrap();
    let db = store.builder(all(), restarting()).open().await.unwrap();
    db.receive(change.into()).await.unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM rows WHERE b='one'"), 1);
    db.close().await.unwrap();
}

/// Version 3 drops `rows`, and version 4 creates a table of that name, which the
/// app leaves out: the drop is of the table before, so a change of the new one
/// stops the device.
#[tokio::test]
async fn a_drop_says_nothing_of_a_table_created_under_its_name() {
    let store = TestStore::new();
    let mut later = migrations();
    later.push(Migration::breaking(3, "drop", "DROP TABLE rows", OldWrites::Drop, all()));
    later.push(Migration::addition(
        4,
        "rows again",
        "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER,b TEXT,parent TEXT)",
    ));
    let db = store.builder(stopped(), later).open().await.unwrap();
    connect(&db).await;
    for device in [store.device(), DeviceId(101)] {
        TestStore::register(&db, device, 1);
    }
    let mut change = insert_with_note();
    change.header.schema_version = 4;
    names(db.receive(change.into()).await.unwrap_err(), "rows");
    db.close().await.unwrap();
}

/// A removal leaves the removed device's later writes out on each device, so a
/// change of the table among them passes.
#[tokio::test]
async fn a_change_that_a_removal_leaves_out_passes() {
    let store = TestStore::new();
    let db = leaving_out(&store, Install::New).await;
    let change = insert_with_note();
    remove_device(&db, change.header.position.device).await;
    let applied = db.applied_slot().await.unwrap();
    db.receive(change.into()).await.unwrap();
    assert_eq!(db.applied_slot().await.unwrap(), applied + 1);
    assert_eq!(count(&db, "SELECT count(*) FROM notes"), 0);
    db.close().await.unwrap();
}

/// A new install whose app leaves the table out loads a snapshot with rows of
/// it: the load stops, naming the table, and passes once the app declares it.
#[tokio::test]
async fn a_snapshot_with_a_row_of_the_table_stops_the_load_until_the_app_declares_it() {
    let ids = SequentialIds::new();
    let [a_store, b_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = synced(&a_store).await;
    write(&a, row(1, Audience::Store, "one", None)).await;
    let b = leaving_out(&b_store, Install::New).await;
    publish(&a, &[&a]).await;
    names(load(&b, frames(&a, Audience::Store).await).await.unwrap_err(), "rows");
    assert_eq!(count(&b, "SELECT count(*) FROM rows"), 0);
    b.close().await.unwrap();
    let b = open(&b_store, all()).await;
    load(&b, frames(&a, Audience::Store).await).await.unwrap();
    assert_eq!(count(&b, "SELECT count(*) FROM rows WHERE b='one'"), 1);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A row that the app wrote in the table while it didn't declare it has no merge
/// record: an app that declares the table is refused, commits nothing, and the
/// row stays.
#[tokio::test]
async fn a_row_written_while_undeclared_keeps_the_table_from_starting() {
    let store = TestStore::new();
    let db = leaving_out(&store, Install::New).await;
    names(db.receive(insert_with_note().into()).await.unwrap_err(), "rows");
    write(&db, row(7, Audience::Store, "seven", None)).await;
    db.close().await.unwrap();
    let error = store.builder(all(), migrations()).open().await.err().expect("refused");
    assert!(
        matches!(
            &error,
            coven_database_base::OpenError::Database(DbError::Schema(
                SchemaError::SyncStartsWithoutMigration { table },
            )) if table == "rows"
        ),
        "{error:?}"
    );
    let db = open(&store, stopped()).await;
    assert_eq!(count(&db, "SELECT count(*) FROM rows"), 1);
    db.close().await.unwrap();
}
