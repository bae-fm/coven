//! Coven checks a received change's foreign keys statement by statement, and
//! defers them to the commit where the order of its changes can't satisfy one
//! (§8.4), as with the device-local keys that only the app's triggers know of.

use coven_database::test_support::snapshots::{frames, id, load_one};
use coven_database::test_support::{count, records, sql, TestStore};
use coven_database::{RowIdentity, StoreDatabase, SyncedTable};
use coven_merge::Audience;

/// Each row of `a` marks the row of `b` it names, which no synced key tells
/// coven: it puts `a` first, by name.
const MARKED: &str = "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY, b TEXT NOT NULL);
    CREATE TABLE b(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE marks(b TEXT NOT NULL PRIMARY KEY REFERENCES b(id) ON DELETE CASCADE);
    CREATE TRIGGER marked AFTER INSERT ON a BEGIN INSERT INTO marks VALUES(NEW.b); END;";

/// The app's triggers keep a device-local row for each row of `a`, and for
/// each row of `b` one that restricts deleting it: coven takes out `a` first,
/// by name.
const RESTRICTED: &str = "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE b(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE kept(id TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE holds(kept TEXT NOT NULL PRIMARY KEY REFERENCES kept(id) ON DELETE RESTRICT);
    CREATE TRIGGER a_added AFTER INSERT ON a BEGIN INSERT INTO kept VALUES(NEW.id); END;
    CREATE TRIGGER b_added AFTER INSERT ON b BEGIN INSERT INTO holds VALUES(NEW.id); END;
    CREATE TRIGGER a_gone AFTER DELETE ON a BEGIN DELETE FROM kept WHERE id=OLD.id; END;
    CREATE TRIGGER b_gone AFTER DELETE ON b BEGIN DELETE FROM holds WHERE kept=OLD.id; END;";

async fn device(store: &TestStore, schema: &'static str) -> StoreDatabase {
    let tables = ["a", "b"].map(|table| SyncedTable::new(table, RowIdentity::SharedKey));
    store.schema(tables.into(), schema).await.unwrap()
}

/// Apply each of `from`'s queued writes to `to`, one a slot.
async fn deliver(from: &StoreDatabase, to: &StoreDatabase) {
    for record in records(from) {
        to.receive(record.into()).await.unwrap();
    }
}

#[tokio::test]
async fn a_slot_applies_when_a_local_trigger_names_a_row_the_slot_adds_later() {
    let [from, to] = [(); 2].map(|()| TestStore::new());
    let [a, b] = [device(&from, MARKED).await, device(&to, MARKED).await];
    sql(&a, "INSERT INTO b VALUES('1'); INSERT INTO a VALUES('1','1')").await.unwrap();
    deliver(&a, &b).await;
    assert_eq!(["a", "b", "marks"].map(|table| count(&b, table)), [1, 1, 1]);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn a_slot_applies_when_a_later_change_releases_what_a_restrict_key_holds() {
    let [from, to] = [(); 2].map(|()| TestStore::new());
    let [a, b] = [device(&from, RESTRICTED).await, device(&to, RESTRICTED).await];
    sql(&a, "INSERT INTO a VALUES('1'); INSERT INTO b VALUES('1')").await.unwrap();
    sql(&a, "DELETE FROM b; DELETE FROM a").await.unwrap();
    deliver(&a, &b).await;
    assert_eq!(["a", "b", "kept", "holds"].map(|table| count(&b, table)), [0, 0, 0, 0]);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn a_snapshot_installs_when_a_local_trigger_names_a_row_it_inserts_later() {
    let [from, to] = [(); 2].map(|()| TestStore::new());
    let [a, b] = [device(&from, MARKED).await, device(&to, MARKED).await];
    sql(&a, "INSERT INTO b VALUES('1'); INSERT INTO a VALUES('1','1')").await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    load_one(
        &b,
        id(Audience::Store),
        snapshot.prefix.clone(),
        std::io::Cursor::new(snapshot.concat()),
    )
    .await
    .unwrap();
    assert_eq!(["a", "b", "marks"].map(|table| count(&b, table)), [1, 1, 1]);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// Each renamed row of `a` names a device-local row that renaming `b`'s row
/// makes, and coven renames `a`'s rows first, by name.
const RENAMED: &str = "CREATE TABLE a(id TEXT NOT NULL PRIMARY KEY, n TEXT NOT NULL);
    CREATE TABLE b(id TEXT NOT NULL PRIMARY KEY, n TEXT NOT NULL);
    CREATE TABLE made(n TEXT NOT NULL PRIMARY KEY);
    CREATE TABLE needs(a TEXT NOT NULL PRIMARY KEY, n TEXT NOT NULL REFERENCES made(n));
    CREATE TRIGGER a_renamed AFTER UPDATE ON a BEGIN INSERT INTO needs VALUES(NEW.id, NEW.n); END;
    CREATE TRIGGER b_renamed AFTER UPDATE ON b BEGIN INSERT INTO made VALUES(NEW.n); END;";

#[tokio::test]
async fn a_snapshot_updates_later_rows_after_one_whose_key_had_to_wait() {
    let [from, to] = [(); 2].map(|()| TestStore::new());
    let [a, b] = [device(&from, RENAMED).await, device(&to, RENAMED).await];
    sql(&a, "INSERT INTO a VALUES('1',''),('2',''); INSERT INTO b VALUES('1','')").await.unwrap();
    deliver(&a, &b).await;
    sql(&a, "UPDATE b SET n='new'; UPDATE a SET n='new'").await.unwrap();
    let snapshot = frames(&a, Audience::Store).await;
    load_one(
        &b,
        id(Audience::Store),
        snapshot.prefix.clone(),
        std::io::Cursor::new(snapshot.concat()),
    )
    .await
    .unwrap();
    assert_eq!(count(&b, "needs"), 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
