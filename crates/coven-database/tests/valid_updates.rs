//! A valid update on one device applies on the others (spec §2.2, §8.4): a write
//! that no order of single-row statements could apply, because its rows wait
//! for each other, leaves the receiving device showing what the writing one
//! shows, with the device-local rows below them, and the next slot applies.

use coven_database::test_support::judging::deliver;
use coven_database::test_support::library::{assert_rules_settled, publish};
use coven_database::test_support::snapshots::{frames, id, load_one};
use coven_database::test_support::{records, sql, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::lean_test_utils::run_lean;
use coven_database_base::types::Value;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_foundation::id_source::{CircleId, SequentialIds};
use coven_merge::Audience;
use serde_json::{json, Value as Json};
use sqlive::random_scopes::Rng;
use std::io::Cursor;

fn shared(names: &[&str]) -> Vec<SyncedTable> {
    names.iter().map(|name| SyncedTable::new(*name, RowIdentity::SharedKey)).collect()
}

/// Ana's and Ben's devices on `schema`, each knowing both members.
async fn two_devices(
    tables: &dyn Fn() -> Vec<SyncedTable>,
    schema: &'static str,
) -> (StoreDatabase, StoreDatabase, [TestStore; 2]) {
    let ids = SequentialIds::new();
    let stores = [TestStore::with_ids(&ids), TestStore::with_ids(&ids)];
    let ana = stores[0].schema(tables(), schema).await.unwrap();
    let ben = stores[1].schema(tables(), schema).await.unwrap();
    for db in [&ana, &ben] {
        TestStore::register(db, stores[0].device(), 1);
        TestStore::register(db, stores[1].device(), 2);
    }
    (ana, ben, stores)
}

/// The rows of `query` on `db`.
fn rows(db: &StoreDatabase, query: &str) -> Vec<Vec<Value>> {
    db.inspect_writer(|db, _| {
        db.query(query, [], |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect()).unwrap()
    })
}

/// The rows of `query` on `db`, each row's columns joined by a space.
fn lines(db: &StoreDatabase, query: &str) -> Vec<String> {
    let text = |value: &Value| match value {
        Value::Null => "-".to_owned(),
        Value::Integer(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        value => format!("{value:?}"),
    };
    rows(db, query).iter().map(|row| row.iter().map(text).collect::<Vec<_>>().join(" ")).collect()
}

/// Both devices show the same rows of `tables`, in valid tables.
fn assert_same(ana: &StoreDatabase, ben: &StoreDatabase, tables: &[SyncedTable]) {
    for table in tables {
        let query = format!("SELECT * FROM {} ORDER BY 1", table.name());
        assert_eq!(rows(ben, &query), rows(ana, &query), "{}", table.name());
    }
    for db in [ana, ben] {
        assert_eq!(lines(db, "PRAGMA foreign_key_check"), [""; 0]);
        assert_eq!(lines(db, "PRAGMA integrity_check"), ["ok"]);
    }
    assert_rules_settled(ben);
}

/// Ana writes `seed`, and Ben's device `local` once it has applied it. Then
/// Ana writes `update` and `later`. Ben's device shows what hers does after
/// each. Returns Ben's device.
async fn applies(
    names: &[&str],
    schema: &'static str,
    seed: &'static str,
    local: &'static str,
    update: &'static str,
    later: &'static str,
) -> (StoreDatabase, [TestStore; 2]) {
    let (ana, ben, stores) = two_devices(&|| shared(names), schema).await;
    sql(&ana, seed).await.unwrap();
    deliver(&ana, &ben).await;
    sql(&ben, local).await.unwrap();
    for statement in [update, later] {
        sql(&ana, statement).await.unwrap();
        deliver(&ana, &ben).await;
        assert_same(&ana, &ben, &shared(names));
    }
    ana.close().await.unwrap();
    (ben, stores)
}

/// Releases, their tracks, and what one device keeps of each track: a pin,
/// the track it plays, and the shelf label its position has.
const TRACKS: &str = "
CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, code TEXT UNIQUE);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
  release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
  position INTEGER NOT NULL CHECK(position BETWEEN 1 AND 9), title TEXT NOT NULL,
  UNIQUE(release_id, position));
CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,
  track_id TEXT NOT NULL REFERENCES tracks(id) ON DELETE CASCADE);
CREATE TABLE pins(track_id TEXT NOT NULL PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE);
CREATE TABLE playing(id INTEGER PRIMARY KEY, track_id TEXT REFERENCES tracks(id) ON DELETE SET NULL);
CREATE TABLE labels(id TEXT NOT NULL PRIMARY KEY,
  code TEXT UNIQUE REFERENCES releases(code) ON DELETE CASCADE ON UPDATE CASCADE);
CREATE TABLE title_index(track_id TEXT NOT NULL PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE,
  position INTEGER NOT NULL);
CREATE TRIGGER track_added AFTER INSERT ON tracks BEGIN
  INSERT INTO title_index VALUES(new.id, new.position); END;
CREATE TRIGGER track_moved AFTER UPDATE OF position ON tracks BEGIN
  UPDATE title_index SET position = new.position WHERE track_id = new.id; END;";
const LIBRARY: [&str; 3] = ["releases", "tracks", "files"];
const THREE_TRACKS: &str = "
INSERT INTO releases VALUES('r1','one'),('r2','two');
INSERT INTO tracks VALUES('t1','r1',1,'a'),('t2','r1',2,'b'),('t3','r1',3,'c');
INSERT INTO files VALUES('f1','t1'),('f2','t2'),('f3','t3');";
const LOCAL: &str = "
INSERT INTO pins VALUES('t1'),('t2'),('t3');
INSERT INTO playing VALUES(1,'t1'),(2,'t2'),(3,'t3');
INSERT INTO labels VALUES('first','one'),('second','two');";

/// What Ben's device keeps of its own is as he left it, and follows the
/// tracks.
fn assert_local_rows(ben: &StoreDatabase) {
    assert_eq!(lines(ben, "SELECT track_id FROM pins ORDER BY 1"), ["t1", "t2", "t3"]);
    assert_eq!(lines(ben, "SELECT id,track_id FROM playing ORDER BY 1"), ["1 t1", "2 t2", "3 t3"]);
    assert_eq!(
        lines(ben, "SELECT * FROM title_index ORDER BY 1"),
        lines(ben, "SELECT id,position FROM tracks ORDER BY 1")
    );
}

#[tokio::test]
async fn two_tracks_trade_positions() {
    let (ben, _stores) = applies(
        &LIBRARY,
        TRACKS,
        THREE_TRACKS,
        LOCAL,
        "UPDATE tracks SET position=9 WHERE id='t1';
         UPDATE tracks SET position=1 WHERE id='t2';
         UPDATE tracks SET position=2, title='a again' WHERE id='t1';",
        "UPDATE tracks SET title='later' WHERE id='t1';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT id,position FROM tracks ORDER BY 1"), ["t1 2", "t2 1", "t3 3"]);
    assert_local_rows(&ben);
    ben.close().await.unwrap();
}

#[tokio::test]
async fn three_tracks_rotate_positions() {
    let (ben, _stores) = applies(
        &LIBRARY,
        TRACKS,
        THREE_TRACKS,
        LOCAL,
        "UPDATE tracks SET position=9 WHERE id='t1';
         UPDATE tracks SET position=1 WHERE id='t3';
         UPDATE tracks SET position=3 WHERE id='t2';
         UPDATE tracks SET position=2 WHERE id='t1';",
        "DELETE FROM tracks WHERE id='t2';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT id,position FROM tracks ORDER BY 1"), ["t1 2", "t3 1"]);
    ben.close().await.unwrap();
}

/// The labels name the codes that the releases trade, so each follows its
/// release, as it does when a release changes its code alone.
#[tokio::test]
async fn local_rows_follow_the_value_their_row_trades() {
    let (ben, _stores) = applies(
        &LIBRARY,
        TRACKS,
        THREE_TRACKS,
        LOCAL,
        "UPDATE releases SET code='-' WHERE id='r1';
         UPDATE releases SET code='one' WHERE id='r2';
         UPDATE releases SET code='two' WHERE id='r1';",
        "UPDATE releases SET code='three' WHERE id='r1';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT id,code FROM labels ORDER BY 1"), ["first three", "second one"]);
    assert_local_rows(&ben);
    ben.close().await.unwrap();
}

/// A device that already shows the tracks loads a snapshot in which two have
/// traded positions.
#[tokio::test]
async fn a_reload_applies_a_trade() {
    let ids = SequentialIds::new();
    let [a_store, c_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = a_store.schema(shared(&LIBRARY), TRACKS).await.unwrap();
    let c = c_store.schema(shared(&LIBRARY), TRACKS).await.unwrap();
    sql(&a, THREE_TRACKS).await.unwrap();
    publish(&a, &[&a, &c]).await;
    sql(&c, LOCAL).await.unwrap();
    sql(
        &a,
        "UPDATE tracks SET position=9 WHERE id='t1';
         UPDATE tracks SET position=1 WHERE id='t2';
         UPDATE tracks SET position=2 WHERE id='t1';",
    )
    .await
    .unwrap();
    publish(&a, &[&a]).await;
    let snapshot = frames(&a, Audience::Store).await;
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_same(&a, &c, &shared(&LIBRARY));
    assert_local_rows(&c);
    for db in [a, c] {
        db.close().await.unwrap();
    }
}

const NODES: &str = "
CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY, name TEXT UNIQUE,
  parent TEXT REFERENCES nodes(id) ON DELETE CASCADE);
CREATE TABLE marks(node TEXT NOT NULL PRIMARY KEY REFERENCES nodes(id) ON DELETE CASCADE);";

/// C leaves P, P is deleted, and C takes the name P had: P's delete would
/// cascade to C before it leaves, and C can't take the name before P's delete.
#[tokio::test]
async fn a_row_takes_the_name_of_the_parent_it_leaves() {
    let (ben, _stores) = applies(
        &["nodes"],
        NODES,
        "INSERT INTO nodes VALUES('p','plan',NULL),('c','child','p'),('d','below','c');",
        "INSERT INTO marks VALUES('c'),('d');",
        "UPDATE nodes SET parent=NULL WHERE id='c';
         DELETE FROM nodes WHERE id='p';
         UPDATE nodes SET name='plan' WHERE id='c';",
        "INSERT INTO nodes VALUES('e','later','c');",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT node FROM marks ORDER BY 1"), ["c", "d"]);
    ben.close().await.unwrap();
}

/// Two nodes under each other are deleted, once the node under one of them
/// has left it.
#[tokio::test]
async fn a_row_leaves_parents_that_are_each_others_child() {
    let (ben, _stores) = applies(
        &["nodes"],
        NODES,
        "INSERT INTO nodes VALUES('a','a',NULL),('d','d','a'),('b','b','a'),('c','c','d');
         UPDATE nodes SET parent='d' WHERE id='a';",
        "INSERT INTO marks VALUES('b'),('c');",
        "UPDATE nodes SET parent=NULL WHERE id IN ('b','c');
         DELETE FROM nodes WHERE id='a';",
        "UPDATE nodes SET name='later' WHERE id='c';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT node FROM marks ORDER BY 1"), ["b", "c"]);
    ben.close().await.unwrap();
}

/// Two nodes point at each other with SET NULL, and a node with no parent has
/// to be a root. The write makes them roots before it deletes them.
#[tokio::test]
async fn rows_that_set_each_other_null_are_deleted() {
    let (ben, _stores) = applies(
        &["nodes"],
        "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL,
           parent TEXT REFERENCES nodes(id) ON DELETE SET NULL,
           CHECK(parent IS NOT NULL OR kind='root'));",
        "INSERT INTO nodes VALUES('a','root',NULL),('b','leaf','a'),('c','root',NULL);
         UPDATE nodes SET parent='b', kind='leaf' WHERE id='a';",
        "",
        "UPDATE nodes SET kind='root' WHERE id IN ('a','b');
         DELETE FROM nodes WHERE id IN ('a','b');",
        "DELETE FROM nodes WHERE id='c';",
    )
    .await;
    ben.close().await.unwrap();
}

/// Two nodes point at each other, and a trigger writes a table with a CHECK,
/// so coven keeps CHECKs on. One refuses a parent of another length, and
/// `b` with no parent. `b`'s delete alone leaves rows that pass theirs.
#[tokio::test]
async fn a_row_goes_after_the_one_that_can_lose_it() {
    let (ben, _stores) = applies(
        &["nodes"],
        "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY, kind TEXT NOT NULL,
           parent TEXT REFERENCES nodes(id) ON DELETE SET NULL,
           CHECK(parent IS NULL OR length(parent)=1),
           CHECK(parent IS NOT NULL OR kind='root'));
         CREATE TABLE log(n INTEGER PRIMARY KEY, kind TEXT CHECK(kind<>''));
         CREATE TRIGGER changed AFTER UPDATE ON nodes BEGIN
           INSERT INTO log(kind) VALUES(new.kind); END;",
        "INSERT INTO nodes VALUES('a','root',NULL),('b','leaf','a'),('c','root',NULL);
         UPDATE nodes SET parent='b' WHERE id='a';",
        "",
        "UPDATE nodes SET kind='root';
         DELETE FROM nodes WHERE id IN ('a','b');",
        "DELETE FROM nodes WHERE id='c';",
    )
    .await;
    ben.close().await.unwrap();
}

/// Artists, their releases and tracks, and what one device keeps of each: an
/// index of the tracks, numbered entries and replies to them.
const ARTISTS: &str = "
CREATE TABLE artists(id TEXT NOT NULL PRIMARY KEY, side TEXT NOT NULL);
CREATE UNIQUE INDEX one_left ON artists(side='left');
CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY,
  artist TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE);
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
  release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE);
CREATE TABLE track_index(track TEXT NOT NULL PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE,
  release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE);
CREATE TABLE entries(n INTEGER PRIMARY KEY,
  release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE);
CREATE TABLE replies(id TEXT NOT NULL PRIMARY KEY, entry INTEGER REFERENCES entries(n) ON DELETE CASCADE,
  other INTEGER REFERENCES entries(n) ON DELETE SET NULL,
  release_id TEXT REFERENCES releases(id) ON DELETE CASCADE);
CREATE TRIGGER track_added AFTER INSERT ON tracks BEGIN
  INSERT INTO track_index VALUES(new.id, new.release_id); END;
CREATE TRIGGER track_moved AFTER UPDATE OF release_id ON tracks BEGIN
  UPDATE track_index SET release_id = new.release_id WHERE track = new.id; END;
CREATE TRIGGER release_added AFTER INSERT ON releases BEGIN
  INSERT INTO entries(release_id) VALUES(new.id); END;";

/// The artists trade sides, so one leaves with its releases. A track moves to
/// a release of each, and one is added to each, before the release is back.
#[tokio::test]
async fn a_row_moves_below_one_that_has_left() {
    let (ben, _stores) = applies(
        &["artists", "releases", "tracks"],
        ARTISTS,
        "INSERT INTO artists VALUES('a','left'),('b','right');
         INSERT INTO releases VALUES('ra','a'),('rb','b');
         INSERT INTO tracks VALUES('ta','ra'),('tb','rb');",
        "",
        "DELETE FROM artists;
         INSERT INTO artists VALUES('a','right'),('b','left');
         INSERT INTO releases VALUES('ra','a'),('rb','b');
         INSERT INTO tracks VALUES('ta','rb'),('tb','ra'),('tc','ra'),('td','rb');",
        "DELETE FROM tracks WHERE id='ta';",
    )
    .await;
    assert_eq!(
        lines(&ben, "SELECT * FROM track_index ORDER BY 1"),
        lines(&ben, "SELECT * FROM tracks ORDER BY 1")
    );
    ben.close().await.unwrap();
}

/// The releases of the artists that trade sides go, and new ones' entries get
/// their numbers. The replies to the old entries go with them or name none.
#[tokio::test]
async fn a_row_names_no_new_row_with_its_parents_number() {
    let (ben, _stores) = applies(
        &["artists", "releases", "tracks"],
        ARTISTS,
        "INSERT INTO artists VALUES('a','left'),('b','right');
         INSERT INTO releases VALUES('ka','a'),('kb','b');
         INSERT INTO releases VALUES('ra','a');
         INSERT INTO releases VALUES('rb','b');",
        "INSERT INTO replies SELECT 'to ' || e.release_id, e.n, NULL, NULL FROM entries e;
         INSERT INTO replies SELECT 'by ' || k.id || ' of ' || e.release_id, NULL, e.n, k.id
           FROM entries e, releases k WHERE k.id IN ('ka','kb') AND e.release_id IN ('ra','rb');",
        "DELETE FROM artists;
         INSERT INTO artists VALUES('a','right'),('b','left');
         INSERT INTO releases VALUES('ka','a'),('kb','b'),('sa','a'),('sb','b');",
        "DELETE FROM releases WHERE id='sa';",
    )
    .await;
    assert_eq!(
        lines(&ben, "SELECT id,entry IS NULL,other IS NULL FROM replies ORDER BY 1"),
        [
            "by ka of ra 1 1",
            "by ka of rb 1 1",
            "by kb of ra 1 1",
            "by kb of rb 1 1",
            "to ka 0 1",
            "to kb 0 1"
        ]
    );
    ben.close().await.unwrap();
}

/// A side is left or right, and the index's expression has two values, both
/// taken: no other value of the column gives a third.
#[tokio::test]
async fn rows_trade_the_only_values_their_index_has() {
    let (ben, _stores) = applies(
        &["seats", "coats"],
        "CREATE TABLE seats(id TEXT NOT NULL PRIMARY KEY, side TEXT NOT NULL,
           code TEXT UNIQUE);
         CREATE UNIQUE INDEX one_left ON seats(side='left');
         CREATE TABLE coats(id TEXT NOT NULL PRIMARY KEY, seat TEXT REFERENCES seats(id));
         CREATE TABLE marks(seat TEXT NOT NULL PRIMARY KEY REFERENCES seats(id) ON DELETE CASCADE);
         CREATE TABLE guests(id TEXT NOT NULL PRIMARY KEY, seat TEXT REFERENCES seats(id) ON DELETE SET NULL);
         CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, mark TEXT REFERENCES marks(seat) ON DELETE CASCADE);
         CREATE TABLE tags(id TEXT NOT NULL PRIMARY KEY, code TEXT REFERENCES seats(code) ON DELETE CASCADE ON UPDATE CASCADE);
         CREATE TABLE racks(code TEXT NOT NULL PRIMARY KEY REFERENCES seats(code) ON DELETE CASCADE ON UPDATE CASCADE);
         CREATE TABLE hooks(id TEXT NOT NULL PRIMARY KEY, rack TEXT NOT NULL REFERENCES racks(code) ON DELETE CASCADE ON UPDATE CASCADE);
         CREATE TABLE seen(seat TEXT NOT NULL PRIMARY KEY REFERENCES seats(id) ON DELETE CASCADE);
         CREATE TRIGGER seat_added AFTER INSERT ON seats BEGIN INSERT INTO seen VALUES(new.id); END;",
        "INSERT INTO seats VALUES('a','left','x'),('b','right','y');
         INSERT INTO coats VALUES('ca','a'),('cb','b');",
        "INSERT INTO marks VALUES('a'),('b');
         INSERT INTO guests VALUES('ga','a'),('gb','b');
         INSERT INTO notes VALUES('na','a'),('nb','b');
         INSERT INTO tags VALUES('ta','x'),('tb','y');
         INSERT INTO racks VALUES('x'),('y');
         INSERT INTO hooks VALUES('ha','x'),('hb','y');",
        "DELETE FROM coats;
         DELETE FROM seats;
         INSERT INTO seats VALUES('a','right','z'),('b','left','y');
         INSERT INTO coats VALUES('ca','a'),('cb','b');",
        "UPDATE seats SET code='w' WHERE id='b';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT seat FROM marks ORDER BY 1"), ["a", "b"]);
    assert_eq!(lines(&ben, "SELECT * FROM guests ORDER BY 1"), ["ga a", "gb b"]);
    assert_eq!(lines(&ben, "SELECT * FROM notes ORDER BY 1"), ["na a", "nb b"]);
    assert_eq!(lines(&ben, "SELECT * FROM tags ORDER BY 1"), ["ta z", "tb w"]);
    assert_eq!(lines(&ben, "SELECT * FROM hooks ORDER BY 1"), ["ha z", "hb w"]);
    assert_eq!(lines(&ben, "SELECT seat FROM seen ORDER BY 1"), ["a", "b"]);
    ben.close().await.unwrap();
}

/// This device logs each seat as it is added, and SQLite numbers the log. A
/// seat that leaves and comes back keeps its entry, and a seat that is new
/// keeps its own, though a number was free for it.
#[tokio::test]
async fn rows_that_come_back_take_no_number_from_a_new_row() {
    let (ben, _stores) = applies(
        &["seats"],
        "CREATE TABLE seats(id TEXT NOT NULL PRIMARY KEY, side TEXT NOT NULL);
         CREATE UNIQUE INDEX one_of_four ON seats(
           CASE side WHEN 'left' THEN 0 WHEN 'right' THEN 1 WHEN 'front' THEN 2 ELSE 3 END);
         CREATE TABLE entries(n INTEGER PRIMARY KEY, note TEXT NOT NULL,
           seat TEXT NOT NULL REFERENCES seats(id) ON DELETE CASCADE);
         CREATE TABLE replies(id TEXT NOT NULL PRIMARY KEY,
           entry INTEGER NOT NULL REFERENCES entries(n) ON DELETE CASCADE);
         CREATE TRIGGER seat_added AFTER INSERT ON seats BEGIN
           INSERT INTO entries(note,seat) VALUES('added',new.id); END;",
        "INSERT INTO seats VALUES('z','back');
         INSERT INTO seats VALUES('b','right');
         INSERT INTO seats VALUES('a','left');",
        "UPDATE entries SET note='first ' || seat;
         INSERT INTO replies SELECT 'to ' || seat, n FROM entries;",
        "UPDATE seats SET side='-' WHERE id='z';
         DELETE FROM seats WHERE id IN ('a','b');
         INSERT INTO seats VALUES('a','right'),('b','left'),('c','front');",
        "UPDATE seats SET side='rear' WHERE id='z';",
    )
    .await;
    assert_eq!(
        lines(&ben, "SELECT seat,note FROM entries ORDER BY 1"),
        ["a first a", "b first b", "c added", "z first z"]
    );
    assert_eq!(
        lines(&ben, "SELECT id,seat FROM replies JOIN entries ON n=entry ORDER BY 1"),
        ["to a a", "to b b", "to z z"]
    );
    ben.close().await.unwrap();
}

/// Rows of one shelf trade slots. A mark names a row's shelf by the row's name
/// and is unlinked when either changes, and neither does. It names the row, or
/// a label that follows the row.
async fn a_mark_keeps_its_row(unique: &str, marked: &str, update: &'static str) {
    let schema = format!(
        "CREATE TABLE items(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL,
           shelf TEXT NOT NULL, slot TEXT NOT NULL, UNIQUE(name,shelf));
         CREATE UNIQUE INDEX one_for_each_slot ON items({unique});
         CREATE TABLE marks(id TEXT NOT NULL PRIMARY KEY, name TEXT, shelf TEXT,
           FOREIGN KEY(name,shelf) REFERENCES {marked}(name,shelf) ON DELETE CASCADE ON UPDATE SET NULL);
         CREATE TABLE labels(name TEXT NOT NULL, shelf TEXT NOT NULL, PRIMARY KEY(name,shelf),
           FOREIGN KEY(name,shelf) REFERENCES items(name,shelf) ON DELETE CASCADE ON UPDATE CASCADE);"
    );
    let (ben, _stores) = applies(
        &["items"],
        schema.leak(),
        "INSERT INTO items VALUES('1','a','s','x'),('2','b','s','y');",
        "INSERT INTO labels VALUES('a','s'),('b','s');
         INSERT INTO marks VALUES('m1','a','s'),('m2','b','s');",
        update,
        "UPDATE items SET slot='later' WHERE id='1';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT * FROM marks ORDER BY 1"), ["m1 a s", "m2 b s"]);
    ben.close().await.unwrap();
}

const TRADE_SLOTS: &str = "
UPDATE items SET slot='-', shelf='-' WHERE id='1';
UPDATE items SET slot='x' WHERE id='2';
UPDATE items SET slot='y', shelf='s' WHERE id='1';";

coven_foundation::test_cases! {
    tokio::test;
    a_mark_keeps_its_row;
    a_row_stands_aside_through_a_column_that_changes("shelf,slot", "items", TRADE_SLOTS);
    a_row_leaves_before_it_unlinks_a_local_row("shelf,slot='x'", "items", TRADE_SLOTS);
    a_row_leaves_before_it_unlinks_a_row_below_one("shelf,slot='x'", "labels", TRADE_SLOTS);
}

/// A trigger logs each position in a table with a CHECK, which the value of a
/// track that stands aside would fail, so the track leaves and comes back.
#[tokio::test]
async fn a_trigger_writes_no_row_that_fails_its_check() {
    let (ben, _stores) = applies(
        &["tracks"],
        "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
           position INTEGER NOT NULL UNIQUE CHECK(position BETWEEN 1 AND 9));
         CREATE TABLE pins(track TEXT NOT NULL PRIMARY KEY REFERENCES tracks(id) ON DELETE CASCADE);
         CREATE TABLE moves(n INTEGER PRIMARY KEY, track TEXT NOT NULL,
           position INTEGER CHECK(position < 10));
         CREATE TRIGGER track_moved AFTER UPDATE OF position ON tracks BEGIN
           INSERT INTO moves(track,position) VALUES(new.id,new.position); END;",
        "INSERT INTO tracks VALUES('t1',1),('t2',2);",
        "INSERT INTO pins VALUES('t1'),('t2');",
        "UPDATE tracks SET position=9 WHERE id='t1';
         UPDATE tracks SET position=1 WHERE id='t2';
         UPDATE tracks SET position=2 WHERE id='t1';",
        "UPDATE tracks SET position=3 WHERE id='t1';",
    )
    .await;
    assert_eq!(lines(&ben, "SELECT track,position FROM moves ORDER BY n"), ["t2 1", "t1 3"]);
    assert_eq!(lines(&ben, "SELECT track FROM pins ORDER BY 1"), ["t1", "t2"]);
    ben.close().await.unwrap();
}

/// The trigger's own error reaches the caller, and CHECKs are on again though
/// the trigger ended the transaction that ignored them.
#[tokio::test]
async fn a_trigger_that_ends_a_trade_leaves_checks_on() {
    let schema = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
       position INTEGER NOT NULL UNIQUE CHECK(position BETWEEN 1 AND 9));";
    let (ana, ben, _stores) = two_devices(&|| shared(&["tracks"]), schema).await;
    sql(&ana, "INSERT INTO tracks VALUES('t1',1),('t2',2)").await.unwrap();
    deliver(&ana, &ben).await;
    sql(
        &ana,
        "UPDATE tracks SET position=9 WHERE id='t1';
         UPDATE tracks SET position=1 WHERE id='t2';
         UPDATE tracks SET position=2 WHERE id='t1';",
    )
    .await
    .unwrap();
    ben.inspect_writer(|sql, _| {
        sql.batch(
            "CREATE TRIGGER refuse AFTER UPDATE ON tracks BEGIN
               SELECT RAISE(ROLLBACK,'refused here'); END",
        )
        .unwrap();
    });
    let record = records(&ana).pop().unwrap();
    let error = ben.receive(record.into()).await.unwrap_err();
    assert!(error.to_string().contains("refused here"), "{error}");
    assert_eq!(lines(&ben, "PRAGMA ignore_check_constraints"), ["0"]);
    assert_eq!(lines(&ben, "SELECT id,position FROM tracks ORDER BY 1"), ["t1 1", "t2 2"]);
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
}

/// Another store's release takes the code of a release that is gone, whose
/// track moved to a third one. The reload deletes the gone release, and the
/// track keeps the rows this device has below it.
#[tokio::test]
async fn a_reload_deletes_the_parent_a_row_left() {
    let ids = SequentialIds::new();
    let [a_store, c_store] = [(); 2].map(|()| TestStore::with_ids(&ids));
    let a = a_store.schema(shared(&LIBRARY), TRACKS).await.unwrap();
    let c = c_store.schema(shared(&LIBRARY), TRACKS).await.unwrap();
    sql(&a, THREE_TRACKS).await.unwrap();
    publish(&a, &[&a, &c]).await;
    sql(&c, LOCAL).await.unwrap();
    sql(
        &a,
        "UPDATE tracks SET release_id='r2';
         DELETE FROM releases WHERE id='r1';
         INSERT INTO releases VALUES('r0','one');",
    )
    .await
    .unwrap();
    publish(&a, &[&a]).await;
    let snapshot = frames(&a, Audience::Store).await;
    load_one(&c, id(Audience::Store), snapshot.prefix.clone(), Cursor::new(snapshot.concat()))
        .await
        .unwrap();
    assert_same(&a, &c, &shared(&LIBRARY));
    assert_local_rows(&c);
    for db in [a, c] {
        db.close().await.unwrap();
    }
}

const GIFTS: CircleId = CircleId(uuid::Uuid::from_u128(10));
const CIRCLES: &str = "
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL, title TEXT NOT NULL,
  UNIQUE(audience, title));
CREATE TABLE attachments(id TEXT NOT NULL PRIMARY KEY,
  note TEXT NOT NULL REFERENCES notes(id) ON DELETE CASCADE);
CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL,
  note TEXT NOT NULL REFERENCES notes(id) ON DELETE CASCADE);
CREATE TABLE pins(note TEXT NOT NULL PRIMARY KEY REFERENCES notes(id) ON DELETE CASCADE);
CREATE TABLE selected(id INTEGER PRIMARY KEY, attachment TEXT REFERENCES attachments(id) ON DELETE SET NULL);";

const N1: &str = "00000000-0000-4000-8000-000000000001";
const N2: &str = "00000000-0000-4000-8000-000000000002";
const ATTACHMENT: &str = "00000000-0000-4000-8000-000000000008";

fn circle_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
        SyncedTable::new("attachments", RowIdentity::IndependentUuid).audience_from("note"),
        SyncedTable::new("links", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}

/// Ana moves a store note into Gifts, where a link points at it already. Ben
/// reads both, so his device shows the same note before and after, with his
/// pin on it, its attachment and the link.
#[tokio::test]
async fn a_moved_row_keeps_its_children() {
    let (ana, ben, stores) = two_devices(&circle_tables, CIRCLES).await;
    for (store, db) in stores.iter().zip([&ana, &ben]) {
        store.join_circle(db, GIFTS);
    }
    sql(
        &ana,
        "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store','one'),('00000000-0000-4000-8000-000000000002','store','two');
         INSERT INTO attachments VALUES('00000000-0000-4000-8000-000000000008','00000000-0000-4000-8000-000000000001');
         INSERT INTO links VALUES('00000000-0000-4000-8000-000000000009','00000000-0000-0000-0000-00000000000a','00000000-0000-4000-8000-000000000001');",
    )
    .await
    .unwrap();
    deliver(&ana, &ben).await;
    sql(&ben, "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001'),('00000000-0000-4000-8000-000000000002'); INSERT INTO selected VALUES(1,'00000000-0000-4000-8000-000000000008');")
        .await
        .unwrap();
    for statement in [
        "UPDATE notes SET audience='00000000-0000-0000-0000-00000000000a' WHERE id='00000000-0000-4000-8000-000000000001';",
        "UPDATE notes SET title='-' WHERE id='00000000-0000-4000-8000-000000000001';
         UPDATE notes SET audience='00000000-0000-0000-0000-00000000000a', title='one' WHERE id='00000000-0000-4000-8000-000000000002';
         UPDATE notes SET title='two' WHERE id='00000000-0000-4000-8000-000000000001';",
    ] {
        sql(&ana, statement).await.unwrap();
        deliver(&ana, &ben).await;
        assert_same(&ana, &ben, &circle_tables());
        assert_eq!(lines(&ben, "SELECT note FROM pins ORDER BY 1"), [N1, N2]);
        assert_eq!(lines(&ben, "SELECT attachment FROM selected"), [ATTACHMENT]);
    }
    assert!(!records(&ana).is_empty());
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
}

/// A reload of the store and Gifts, once a note has moved between them, shows
/// the same note with what this device has below it.
#[tokio::test]
async fn a_reload_moves_a_row() {
    let (ana, ben, stores) = two_devices(&circle_tables, CIRCLES).await;
    for (store, db) in stores.iter().zip([&ana, &ben]) {
        store.join_circle(db, GIFTS);
    }
    sql(
        &ana,
        "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store','one');
         INSERT INTO attachments VALUES('00000000-0000-4000-8000-000000000008','00000000-0000-4000-8000-000000000001');",
    )
    .await
    .unwrap();
    publish(&ana, &[&ana, &ben]).await;
    sql(
        &ben,
        "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001');
         INSERT INTO selected VALUES(1,'00000000-0000-4000-8000-000000000008');",
    )
    .await
    .unwrap();
    sql(&ana, "UPDATE notes SET audience='00000000-0000-0000-0000-00000000000a'").await.unwrap();
    publish(&ana, &[&ana]).await;
    ben.load_snapshots::<coven_database::test_support::pending::Record, std::io::Empty>(
        coven_database::test_support::reload(
            &ben,
            vec![
                frames(&ana, Audience::Store).await.input(),
                frames(&ana, Audience::Circle(GIFTS)).await.input(),
            ],
            vec![],
            std::sync::Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    assert_same(&ana, &ben, &circle_tables());
    assert_eq!(lines(&ben, "SELECT note FROM pins"), [N1]);
    assert_eq!(lines(&ben, "SELECT attachment FROM selected"), [ATTACHMENT]);
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
}

/// Nodes with a unique value, a parent and a generated NOT NULL column, what
/// one device has below each node, and a log of the statements that change
/// them.
fn logged_nodes(action: &str) -> &'static str {
    format!(
        "CREATE TABLE nodes(id TEXT NOT NULL PRIMARY KEY,
           value INTEGER NOT NULL UNIQUE CHECK(value<{LIMIT}),
           parent TEXT REFERENCES nodes(id) ON DELETE {action},
           stored INTEGER AS (nullif(value, {UNSTORED})) NOT NULL);
         CREATE TABLE marks(node TEXT NOT NULL PRIMARY KEY REFERENCES nodes(id) ON DELETE CASCADE,
           value INTEGER REFERENCES nodes(value) ON DELETE CASCADE ON UPDATE CASCADE);
         CREATE TABLE log(n INTEGER PRIMARY KEY, kind TEXT NOT NULL, node TEXT NOT NULL,
           value INTEGER, parent TEXT);
         CREATE TRIGGER node_added AFTER INSERT ON nodes BEGIN
           INSERT INTO log(kind,node,value,parent) VALUES('put',new.id,new.value,new.parent); END;
         CREATE TRIGGER node_changed AFTER UPDATE ON nodes BEGIN
           INSERT INTO log(kind,node,value,parent) VALUES('put',new.id,new.value,new.parent); END;
         CREATE TRIGGER node_gone AFTER DELETE ON nodes BEGIN
           INSERT INTO log(kind,node) VALUES('delete',old.id); END;"
    )
    .leak()
}

const LIMIT: i64 = 200;

/// The value that the generated column can't take, which no write gives.
const UNSTORED: i64 = 199;

/// `query`'s rows of nodes, as the model reads them.
fn nodes(db: &StoreDatabase, query: &str) -> Vec<Json> {
    let number = |value: &Value| match value {
        Value::Text(text) => json!(text.parse::<u64>().unwrap()),
        Value::Integer(number) => json!(number),
        Value::Null => Json::Null,
        value => panic!("{value:?}"),
    };
    rows(db, query)
        .iter()
        .map(|row| json!({"id": number(&row[0]), "value": number(&row[1]), "parent": number(&row[2])}))
        .collect()
}

/// One write that makes the nodes random ones, some with the values and
/// parents that others had. It deletes and inserts again the ones that stay
/// when `again`, and otherwise updates them.
fn random_write(rng: &mut Rng, again: bool) -> String {
    let shown: Vec<_> = (0..6).filter(|_| rng.chance(80)).collect();
    let mut values: Vec<_> = (0..6).collect();
    let mut write = "UPDATE nodes SET parent=NULL, value=value+60;".to_owned();
    let kept = shown.iter().map(|node| format!("'{node}'")).collect::<Vec<_>>().join(",");
    write += &match again {
        true => "DELETE FROM nodes;".to_owned(),
        false => format!("DELETE FROM nodes WHERE id NOT IN ({kept});"),
    };
    for node in &shown {
        let value = values.remove(rng.below(values.len()));
        write += &format!(
            "INSERT INTO nodes VALUES('{node}',{value},NULL)
               ON CONFLICT(id) DO UPDATE SET value=excluded.value;"
        );
    }
    for node in &shown {
        if rng.chance(70) {
            let parent = rng.pick(&shown);
            write += &format!("UPDATE nodes SET parent='{parent}' WHERE id='{node}';");
        }
    }
    write
}

/// Ben's device applies Ana's random writes, and a node that two writes in a
/// row show keeps what his device has below it. Returns each write with the
/// nodes his device showed before and after it, and the statements between.
async fn random_writes(
    action: &str,
    index: &str,
    again: bool,
    seed: u64,
    writes: usize,
) -> Vec<Json> {
    let tables = || shared(&["nodes"]);
    const NODES: &str = "SELECT id,value,parent FROM nodes ORDER BY id";
    let mut rng = Rng::seeded(seed);
    let schema = format!("{}{index}", logged_nodes(action)).leak();
    let (ana, ben, _stores) = two_devices(&tables, schema).await;
    let mut cases = Vec::new();
    for _ in 0..writes {
        let before = nodes(&ben, NODES);
        sql(&ben, "DELETE FROM log; INSERT OR REPLACE INTO marks SELECT id,value FROM nodes;")
            .await
            .unwrap();
        sql(&ana, random_write(&mut rng, again).leak()).await.unwrap();
        deliver(&ana, &ben).await;
        assert_same(&ana, &ben, &tables());
        let target = nodes(&ben, NODES);
        let kept: Vec<_> = target
            .iter()
            .filter(|node| before.iter().any(|old| old["id"] == node["id"]))
            .map(|node| format!("{} {}", node["id"], node["value"]))
            .collect();
        assert_eq!(lines(&ben, "SELECT node,value FROM marks ORDER BY node"), kept);
        let mut statements = nodes(&ben, "SELECT node,value,parent FROM log ORDER BY n");
        for (statement, kind) in
            statements.iter_mut().zip(lines(&ben, "SELECT kind FROM log ORDER BY n"))
        {
            statement["kind"] = json!(kind);
        }
        cases.push(json!({"action": action, "limit": LIMIT, "unstored": UNSTORED,
            "before": before, "target": target, "statements": statements}));
    }
    for db in [ana, ben] {
        db.close().await.unwrap();
    }
    cases
}

/// SQLite runs the statements of random valid writes on a second device, and
/// the model accepts each of them and commits the same rows.
async fn statements_match_the_model(action: &str, seed: u64) {
    let runner = std::env::var_os("COVEN_MERGE_LEAN").expect("built mergeRunner");
    let cases = random_writes(action, "", false, seed, 60).await;
    let aside = |node: &Json| node["value"].as_i64().is_some_and(|value| value >= LIMIT);
    let waiting = |case: &&Json| case["statements"].as_array().unwrap().iter().any(aside);
    let waiting = cases.iter().filter(waiting).count();
    assert!(waiting >= 10, "{waiting} writes with rows that wait for each other");
    let answers = run_lean(&runner, &json!({"mode": "statements", "cases": cases}));
    for (case, answer) in cases.iter().zip(answers.as_array().unwrap()) {
        assert_eq!(answer, &json!({"refused": null, "commits": true}), "{case}");
    }
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN; lean_differential_test supplies the merge runner"]
async fn cascade_statements_match_the_model() {
    statements_match_the_model("CASCADE", 1).await;
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN; lean_differential_test supplies the merge runner"]
async fn set_null_statements_match_the_model() {
    statements_match_the_model("SET NULL", 2).await;
}

#[tokio::test]
#[ignore = "requires COVEN_MERGE_LEAN; lean_differential_test supplies the merge runner"]
async fn no_action_statements_match_the_model() {
    statements_match_the_model("NO ACTION", 3).await;
}

/// An index's expression has six values for six nodes, so a node often has no
/// value that no other shows, and leaves with the nodes below it.
async fn rows_with_no_other_value_leave_and_come_back(action: &str, seed: u64) {
    let index = "CREATE UNIQUE INDEX one_of_six ON nodes(value % 6);";
    let cases = random_writes(action, index, true, seed, 12).await;
    let came_back = |case: &Json| {
        let target = case["target"].as_array().unwrap();
        case["statements"].as_array().unwrap().iter().any(|statement| {
            statement["kind"] == "delete" && target.iter().any(|node| node["id"] == statement["id"])
        })
    };
    assert!(cases.iter().any(came_back), "no node left");
}

coven_foundation::test_cases! {
    tokio::test;
    rows_with_no_other_value_leave_and_come_back;
    nodes_leave_with_the_nodes_that_cascade("CASCADE", 1);
    nodes_leave_with_the_nodes_set_to_null("SET NULL", 2);
    nodes_leave_with_the_nodes_of_no_action("NO ACTION", 3);
}
