//! A music library and circle notes on stores that exchange writes and
//! snapshots, and what a store holds once a snapshot is installed.

use crate::test_support::snapshots::{decode, encode, frames, SnapshotFrames};
use crate::test_support::{records, sql, MadeStores, TestStore};
use crate::StoreDatabase;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::snapshot::{SnapshotHeader, SnapshotRecord};
use coven_foundation::id_source::{CircleId, IdSource};
use coven_merge::Audience;
use std::collections::BTreeMap;

/// A music library: releases, their tracks and the tracks' files, with
/// references, unique values, CHECKs, a default and a generated column. A
/// track's cover names a release, and reads NULL once that release is gone.
pub const LIBRARY: &str = "
CREATE TABLE releases(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL,
  first INTEGER, last INTEGER, CHECK(first IS NULL OR last IS NULL OR first <= last));
CREATE TABLE tracks(id TEXT NOT NULL PRIMARY KEY,
  release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
  position INTEGER NOT NULL CHECK(position > 0), title TEXT NOT NULL,
  label TEXT GENERATED ALWAYS AS (title || ' #' || position) VIRTUAL,
  cover TEXT REFERENCES releases(id) ON DELETE SET NULL,
  UNIQUE(release_id, position));
CREATE INDEX tracks_release ON tracks(release_id);
CREATE TABLE files(id TEXT NOT NULL PRIMARY KEY,
  track_id TEXT NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
  path TEXT NOT NULL UNIQUE, size INTEGER NOT NULL DEFAULT 0);
CREATE INDEX files_track ON files(track_id);";

pub const TABLES: [&str; 3] = ["releases", "tracks", "files"];

pub fn library() -> Vec<SyncedTable> {
    TABLES.iter().map(|table| SyncedTable::new(*table, RowIdentity::SharedKey)).collect()
}

pub async fn open(store: &TestStore) -> StoreDatabase {
    store.schema(library(), LIBRARY).await.unwrap()
}

/// Apply `writer`'s queued writes on each of `devices`, in their order.
pub async fn publish(writer: &StoreDatabase, devices: &[&StoreDatabase]) {
    let writes = records(writer);
    crate::test_support::upload::empty_queue(writer);
    for write in writes {
        for device in devices {
            device.receive(write.clone().into()).await.unwrap();
        }
    }
}

/// Every app row of the library's tables.
pub fn app_rows(
    db: &StoreDatabase,
) -> BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>> {
    let contents = crate::test_support::contents(db);
    TABLES.iter().map(|table| (table.to_string(), contents[*table].clone())).collect()
}

/// What the removal rules recorded, by row identity rather than local id:
/// unique claims and written values.
pub fn recorded(db: &StoreDatabase) -> Vec<Vec<coven_database_base::types::Value>> {
    db.inspect_writer(|db, _| {
        db.query(
                "SELECT 'claim',r.table_name,r.key,r.audience,k.identity,c.value FROM _coven_claims c
                 JOIN _coven_rows r ON r.id=c.row_id JOIN _coven_constraints k ON k.id=c.constraint_id
                 UNION ALL
                 SELECT 'written',r.table_name,r.key,r.audience,l.column_name,v.value FROM _coven_written_values v
                 JOIN _coven_rows r ON r.id=v.row_id JOIN _coven_columns l ON l.id=v.column_id
                 ORDER BY 1,2,3,4,5",
                [],
                |r| (0..6).map(|i| r.get(i)).collect(),
            )
        .unwrap()
    })
}

/// Every table's rows, ordered.
pub fn everything(db: &StoreSql) -> Vec<(String, Vec<Vec<coven_database_base::types::Value>>)> {
    let tables = db
        .query(
            "SELECT name FROM main.sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap();
    tables
        .into_iter()
        .map(|table| {
            let rows = db
                .query(
                    &format!("SELECT * FROM main.{} ORDER BY 1", sqlive::sql::identifier(&table)),
                    [],
                    |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect(),
                )
                .unwrap();
            (table, rows)
        })
        .collect()
}

/// What a store has: its schema, and every table's rows.
#[derive(Debug, PartialEq)]
pub struct Held {
    schema: Vec<(String, String, Option<String>)>,
    tables: BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
}

impl Held {
    /// All that `db` has but the sizes of its own files, which a checkpoint
    /// changes.
    pub fn of(db: &StoreDatabase) -> Self {
        db.inspect_writer(|db, _| {
            let schema = db
                .query(
                    "SELECT type,name,sql FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*'
                     ORDER BY type,name",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            let mut tables: BTreeMap<_, _> = everything(db).into_iter().collect();
            tables.remove("coven_library_bytes");
            Self { schema, tables }
        })
    }

    /// Assert that the two stores have the same schema and rows, naming the table
    /// whose rows differ.
    #[track_caller]
    pub fn assert_same(&self, other: &Self) {
        assert_eq!(self.schema, other.schema);
        for (table, rows) in &self.tables {
            assert_eq!(rows, &other.tables[table], "{table}");
        }
    }

    /// The rows of each of `tables`.
    pub fn rows(&self, tables: &[&str]) -> Vec<&[Vec<coven_database_base::types::Value>]> {
        tables.iter().map(|table| self.tables[*table].as_slice()).collect()
    }

    /// The writes that wait to be sent.
    pub fn queued(&self) -> Vec<&[Vec<coven_database_base::types::Value>]> {
        self.tables
            .iter()
            .filter(|(name, _)| name.starts_with("_coven_write_queue"))
            .map(|(_, rows)| rows.as_slice())
            .collect()
    }
}

/// Running the removal rules over every row of every audience changes
/// nothing an install left: the rows the rules didn't reach show what the
/// rules give them, with their losses, claims and written values.
pub fn assert_rules_settled(db: &StoreDatabase) {
    db.inspect_writer_schema(|writer, call, schema| {
        let db = &*writer;
        db
            .discarded_transaction(|_| {
                let writer = &db;
                let before = everything(writer);
                coven_database_domains::staging::staged_rows::begin(writer)?;
                let rows = writer.query(
                    "SELECT table_name,key,audience FROM _coven_rows UNION SELECT table_name,key,audience FROM _coven_lost",
                    [],
                    coven_database_base::row_queries::read_identity,
                )?;
                let deleted = coven_database_domains::store::store_state_tables::deleted_circles(writer)?;
                coven_database_transactions::slots::download_stage::rules(writer, call, writer, call, schema, &deleted, rows.into_iter().collect(), coven_database_transactions::slots::download_stage::Judging::All)?;
                coven_database_transactions::slots::download_stage::finish(writer)?;
                assert_eq!(everything(writer), before);
                Ok::<_, coven_database_base::DbError>(())
            })
            .unwrap();
    });
}

/// The loading device holds what the source device holds.
pub async fn assert_installed(
    source: &StoreDatabase,
    loaded: &StoreDatabase,
    audiences: &[Audience],
) {
    assert_rules_settled(loaded);
    assert_eq!(app_rows(loaded), app_rows(source));
    assert_eq!(recorded(loaded), recorded(source));
    for audience in audiences {
        assert_eq!(
            crate::test_support::data(loaded, audience.clone()),
            crate::test_support::data(source, audience.clone())
        );
        assert_eq!(frames(loaded, audience.clone()).await, frames(source, audience.clone()).await);
    }
}

/// A local log of every app row change, for the order and count of what the
/// app's triggers see.
pub fn log_changes(db: &StoreDatabase) {
    let mut sql = String::from(
        "CREATE TABLE changes(id INTEGER PRIMARY KEY, kind TEXT NOT NULL, tbl TEXT NOT NULL, row TEXT NOT NULL);",
    );
    for table in TABLES {
        for (kind, row) in [("INSERT", "NEW"), ("UPDATE", "NEW"), ("DELETE", "OLD")] {
            sql.push_str(&format!(
                "CREATE TRIGGER {table}_{kind} AFTER {kind} ON {table} BEGIN \
                 INSERT INTO changes(kind,tbl,row) VALUES('{kind}','{table}',{row}.id); END;"
            ));
        }
    }
    db.inspect_writer(|db, _| db.batch(&sql).unwrap());
}

pub fn changes(db: &StoreDatabase) -> Vec<(String, String, String)> {
    db.inspect_writer(|db, _| {
        db.query("SELECT kind,tbl,row FROM changes ORDER BY id", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap()
    })
}

/// The app row changes that turn `before` into `after`: each row deleted,
/// inserted or changed once.
pub fn expected_changes(
    before: &BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
    after: &BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
) -> Vec<(String, String, String)> {
    let mut expected = Vec::new();
    for table in TABLES {
        let by_key = |rows: &[Vec<coven_database_base::types::Value>]| {
            rows.iter()
                .map(|row| (format!("{:?}", row[0]), row.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        let old = by_key(&before[table]);
        let new = by_key(&after[table]);
        for (key, row) in &old {
            match new.get(key) {
                None => expected.push(("DELETE".into(), table.into(), key.clone())),
                Some(changed) if changed != row => {
                    expected.push(("UPDATE".into(), table.into(), key.clone()))
                }
                Some(_) => {}
            }
        }
        for key in new.keys().filter(|key| !old.contains_key(*key)) {
            expected.push(("INSERT".into(), table.into(), key.clone()));
        }
    }
    expected.sort();
    expected
}

/// The logged changes, sorted, with keys printed as `expected_changes` does.
pub fn logged(db: &StoreDatabase) -> Vec<(String, String, String)> {
    let mut logged: Vec<_> = changes(db)
        .into_iter()
        .map(|(kind, table, row)| {
            (kind, table, format!("{:?}", coven_database_base::types::Value::Text(row)))
        })
        .collect();
    logged.sort();
    logged
}

/// Each logged insert or update of a track or file comes after its parent's
/// change, and each delete of one before its parent's delete (§8.4).
pub fn assert_parents_first(
    db: &StoreDatabase,
    before: &BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>>,
) {
    let log = changes(db);
    let after = app_rows(db);
    let mut pairs = Vec::new();
    for rows in [before, &after] {
        for (table, column) in [("tracks", 1), ("files", 1)] {
            for row in &rows[table] {
                if let (
                    coven_database_base::types::Value::Text(child),
                    coven_database_base::types::Value::Text(parent),
                ) = (&row[0], &row[column])
                {
                    pairs.push((child.clone(), parent.clone()));
                }
            }
        }
    }
    let at = |kinds: &[&str], row: &str| {
        log.iter().position(|(kind, _, r)| kinds.contains(&kind.as_str()) && r == row)
    };
    for (child, parent) in pairs {
        if let (Some(child_at), Some(parent_at)) =
            (at(&["INSERT", "UPDATE"], &child), at(&["INSERT", "UPDATE"], &parent))
        {
            assert!(parent_at < child_at, "{parent} changes before {child}: {log:?}");
        }
        if let (Some(child_at), Some(parent_at)) =
            (at(&["DELETE"], &child), at(&["DELETE"], &parent))
        {
            assert!(child_at < parent_at, "{child} is deleted before {parent}: {log:?}");
        }
    }
}

/// Two devices writing the library concurrently, so the merged state has a
/// unique value held twice, a reference to a deleted release, a failing
/// CHECK with the rows it takes out, a lost cell, and a cover whose release
/// is gone, which SQLite reads as NULL though its cell keeps the release.
async fn concurrent_library(a: &StoreDatabase, b: &StoreDatabase) {
    sql(
        a,
        "INSERT INTO releases VALUES('r1','One',NULL,NULL),('r2','Two',NULL,NULL),('r3','Three',1,5);
         INSERT INTO tracks(id,release_id,position,title) VALUES('t1','r1',1,'a'),('t2','r1',2,'b'),('t6','r3',1,'c'),('t7','r2',1,'d');
         INSERT INTO files(id,track_id,path) VALUES('f1','t1','/one'),('f2','t2','/two'),('f6','t6','/six')",
    )
    .await
    .unwrap();
    publish(a, &[a, b]).await;
    sql(a, "INSERT INTO tracks(id,release_id,position,title) VALUES('t3','r1',3,'from a')")
        .await
        .unwrap();
    sql(a, "DELETE FROM releases WHERE id='r2'").await.unwrap();
    sql(a, "UPDATE releases SET first=4 WHERE id='r3'").await.unwrap();
    sql(a, "UPDATE tracks SET title='a on a' WHERE id='t1'").await.unwrap();
    sql(a, "UPDATE tracks SET title='b on a' WHERE id='t2'").await.unwrap();
    sql(b, "INSERT INTO tracks(id,release_id,position,title) VALUES('t4','r1',3,'from b')")
        .await
        .unwrap();
    sql(b, "INSERT INTO tracks(id,release_id,position,title) VALUES('t5','r2',2,'late')")
        .await
        .unwrap();
    sql(b, "UPDATE releases SET last=3 WHERE id='r3'").await.unwrap();
    sql(b, "UPDATE tracks SET title='a on b' WHERE id='t1'").await.unwrap();
    sql(b, "UPDATE tracks SET cover='r2' WHERE id='t1'").await.unwrap();
    sql(b, "UPDATE tracks SET position=7 WHERE id='t2'").await.unwrap();
    publish(a, &[a]).await;
    publish(b, &[a]).await;
}

/// The next two devices of `ids`, holding what `concurrent_library` writes on
/// them, open.
pub async fn concurrent_devices(ids: &dyn IdSource) -> ([TestStore; 2], [StoreDatabase; 2]) {
    static MADE: MadeStores<2> = MadeStores::new();
    let (stores, ()) = MADE
        .copy(ids, async |[a, b]| {
            let (a, b) = (open(a).await, open(b).await);
            concurrent_library(&a, &b).await;
            ([a, b], ())
        })
        .await;
    let databases = [open(&stores[0]).await, open(&stores[1]).await];
    (stores, databases)
}

pub const CIRCLE_NOTES: &str = "
CREATE TABLE folders(id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, audience TEXT NOT NULL,
  folder TEXT REFERENCES folders(id) ON DELETE CASCADE, title TEXT NOT NULL,
  UNIQUE(audience, title));
CREATE INDEX notes_folder ON notes(folder);";

pub fn circle_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("folders", RowIdentity::SharedKey),
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}

pub const GIFTS: CircleId = CircleId(uuid::Uuid::from_u128(10));

pub async fn circle_device(store: &TestStore) -> StoreDatabase {
    let db = store
        .builder(circle_tables(), vec![Migration::addition(1, "notes", CIRCLE_NOTES)])
        .open()
        .await
        .unwrap();
    store.join_circle(&db, GIFTS);
    db
}

pub fn circle_rows(
    db: &StoreDatabase,
) -> BTreeMap<String, Vec<Vec<coven_database_base::types::Value>>> {
    let contents = crate::test_support::contents(db);
    ["folders", "notes"].iter().map(|table| (table.to_string(), contents[*table].clone())).collect()
}

pub async fn assert_circles_installed(source: &StoreDatabase, loaded: &StoreDatabase) {
    assert_rules_settled(loaded);
    assert_eq!(circle_rows(loaded), circle_rows(source));
    assert_eq!(recorded(loaded), recorded(source));
    for audience in [Audience::Store, Audience::Circle(GIFTS)] {
        assert_eq!(
            crate::test_support::data(loaded, audience.clone()),
            crate::test_support::data(source, audience)
        );
    }
}

/// Circle notes in store folders: a note taken out with its deleted folder,
/// a moved note, one key in both audiences, and a title two circle notes
/// hold at once.
pub async fn circle_history(a: &StoreDatabase, b: &StoreDatabase, outside: &StoreDatabase) {
    sql(
        a,
        "INSERT INTO folders VALUES('home','Home'),('old','Old');
         INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store','home','store note'),('00000000-0000-4000-8000-000000000002','00000000-0000-0000-0000-00000000000a','home','gift'),('00000000-0000-4000-8000-000000000003','00000000-0000-0000-0000-00000000000a','old','old gift')",
    )
    .await
    .unwrap();
    publish(a, &[a, b, outside]).await;
    sql(a, "DELETE FROM folders WHERE id='old'").await.unwrap();
    sql(a, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000004','00000000-0000-0000-0000-00000000000a','home','same')").await.unwrap();
    // Moving n1 into the circle deletes the store's n1. Meanwhile n6 is
    // made in the circle on one device and in the store on another.
    sql(a, "UPDATE notes SET audience='00000000-0000-0000-0000-00000000000a' WHERE id='00000000-0000-4000-8000-000000000001'").await.unwrap();
    sql(a, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000006','00000000-0000-0000-0000-00000000000a','home','circle six')").await.unwrap();
    sql(b, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000005','00000000-0000-0000-0000-00000000000a','home','same')").await.unwrap();
    sql(b, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000007','00000000-0000-0000-0000-00000000000a','old','in old')").await.unwrap();
    sql(outside, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000006','store','home','store six')").await.unwrap();
    publish(a, &[a]).await;
    publish(b, &[a]).await;
    publish(outside, &[a]).await;
}

/// Re-encode a snapshot after `edit` changes its records.
pub fn edited(
    snapshot: &SnapshotFrames,
    edit: impl FnOnce(&mut SnapshotHeader, &mut Vec<SnapshotRecord>),
) -> Vec<u8> {
    let (mut header, mut records) = decode(snapshot);
    edit(&mut header, &mut records);
    encode(header, records).concat()
}
