//! Two members' devices that deliver each other's writes, and the schema they share.

use crate::test_support::snapshots::stream;
use crate::test_support::{records, sql, TestStore};
use crate::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_foundation::id_source::{MemberId, SequentialIds};

/// Ben's tracks and Ana's reviews of them, all owned by their creators.
/// Reviews cascade from a track, comments from a review; a pin restricts a
/// track's deletion; a label's key reference is set NULL when its key
/// changes. Two shared triggers write Ana's rows from Ben's changes.
pub const SCHEMA: &str = "CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY, title TEXT);
CREATE TABLE reviews(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE CASCADE, body TEXT);
CREATE TABLE comments(id TEXT NOT NULL PRIMARY KEY, review TEXT REFERENCES reviews(id) ON DELETE CASCADE);
CREATE TABLE pins(id TEXT NOT NULL PRIMARY KEY, track TEXT REFERENCES tracks(id) ON DELETE RESTRICT);
CREATE TABLE keys(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE labels(id TEXT NOT NULL PRIMARY KEY, key TEXT REFERENCES keys(id) ON UPDATE SET NULL, slot TEXT);
CREATE UNIQUE INDEX label_slots ON labels(coalesce(key, slot));
CREATE TABLE albums(id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE logs(id TEXT NOT NULL PRIMARY KEY, n INTEGER NOT NULL);
CREATE TRIGGER album_gone AFTER DELETE ON albums WHEN NOT coven_applying()
  BEGIN UPDATE reviews SET body='album gone' WHERE id='r'; END;
CREATE TRIGGER review_gone AFTER DELETE ON reviews WHEN NOT coven_applying() AND old.id='watched'
  BEGIN UPDATE logs SET n=n+1 WHERE id='log'; END;";

pub fn tables() -> Vec<SyncedTable> {
    ["tracks", "reviews", "comments", "pins", "keys", "labels", "albums", "logs"]
        .into_iter()
        .map(|table| {
            let declared = SyncedTable::new(table, RowIdentity::SharedKey).owner_only();
            match table {
                "albums" => declared.shared_trigger("album_gone"),
                "reviews" => declared.shared_trigger("review_gone"),
                _ => declared,
            }
        })
        .collect()
}

pub struct Pair {
    pub ana: StoreDatabase,
    pub ben: StoreDatabase,
    stores: (TestStore, TestStore),
}

pub const ANA: u8 = 1;
pub const BEN: u8 = 2;

pub fn member(seed: u8) -> MemberId {
    crate::test_support::member(seed)
}

/// Deliver every write `from` has queued that `to` has not applied.
pub async fn deliver(from: &StoreDatabase, to: &StoreDatabase) {
    for record in records(from) {
        from.receive_stream(stream(&record), || Ok(())).await.unwrap();
        to.receive_stream(stream(&record), || Ok(())).await.unwrap();
    }
}

impl Pair {
    /// Ana's and Ben's devices, each knowing both members.
    pub async fn new() -> Self {
        Self::with(tables(), SCHEMA).await
    }

    pub async fn with(tables: Vec<SyncedTable>, schema: &'static str) -> Self {
        let ids = SequentialIds::new();
        let ana_store = TestStore::with_ids(&ids);
        let ben_store = TestStore::with_ids(&ids);
        let ana = ana_store.schema(tables.clone(), schema).await.unwrap();
        let ben = ben_store.schema(tables, schema).await.unwrap();
        for db in [&ana, &ben] {
            TestStore::register(db, ana_store.device(), ANA);
            TestStore::register(db, ben_store.device(), BEN);
        }
        Self { ana, ben, stores: (ana_store, ben_store) }
    }

    pub fn circle(&self, circle: coven_foundation::id_source::CircleId) {
        self.stores.0.join_circle(&self.ana, circle);
        self.stores.1.join_circle(&self.ben, circle);
    }

    /// Ben's tracks, keys and album; Ana's reviews, comments, pin, labels
    /// and log; both devices hold all of them.
    pub async fn seeded() -> Self {
        let pair = Self::new().await;
        sql(
            &pair.ben,
            "INSERT INTO tracks VALUES('t','Song'),('s','Other'),('w','Watched'),('p','Pinned');
             INSERT INTO keys VALUES('7'),('9');
             INSERT INTO albums VALUES('a');",
        )
        .await
        .unwrap();
        deliver(&pair.ben, &pair.ana).await;
        sql(
            &pair.ana,
            "INSERT INTO reviews VALUES('r','t','good'),('q','s','fine'),('watched','w','seen');
             INSERT INTO comments VALUES('c','r');
             INSERT INTO pins VALUES('pin','p');
             INSERT INTO labels VALUES('l7','7','free'),('l9','9','nine'),('m9',NULL,'other');
             INSERT INTO logs VALUES('log',0);",
        )
        .await
        .unwrap();
        deliver(&pair.ana, &pair.ben).await;
        pair
    }

    pub async fn close(self) {
        self.ana.close().await.unwrap();
        self.ben.close().await.unwrap();
    }
}

pub fn value(db: &StoreDatabase, sql: &'static str) -> Option<String> {
    db.inspect_writer(|c, _| c.query_row(sql, [], |r| r.get::<_, Option<String>>(0)).unwrap())
}
