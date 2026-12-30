//! `rows`, whose circle a row names in its audience column, synced until the
//! app stopped declaring it, and synced again.

use super::*;
use coven_database::test_support::delete_circle;
use coven_database::test_support::migrations::{
    circle_id, migration_insert, migration_tables, MIGRATION_SCHEMA,
};
use coven_database_base::{OldWrites, SyncedTable};
use coven_format::write::WriteRecord;
use coven_foundation::id_source::DeviceId;
use coven_merge::Operation;
use std::collections::{BTreeMap, BTreeSet};

/// How the update starts syncing `rows`.
#[derive(Clone, Copy)]
enum Way {
    /// Its first pending breaking migration starts it.
    Starts,
    /// One run takes the breaking migration that stops it and the one
    /// that starts it.
    StopsAndStarts,
}

fn all() -> Vec<SyncedTable> {
    let mut tables = notes();
    tables.extend(migration_tables());
    tables
}

fn old() -> Vec<Migration> {
    vec![initial(), Migration::addition(2, "rows", MIGRATION_SCHEMA)]
}

fn breaking(version: u32, sql: &'static str, starts_from: Vec<SyncedTable>) -> Migration {
    Migration::breaking(version, "change", sql, OldWrites::Drop, starts_from)
}

impl Way {
    fn migrations(self) -> Vec<Migration> {
        let mut migrations = old();
        match self {
            Way::Starts => migrations.push(breaking(3, "", notes())),
            Way::StopsAndStarts => {
                migrations.extend([breaking(3, "", all()), breaking(4, "", notes())])
            }
        }
        migrations
    }
}

async fn write(db: &StoreDatabase, statement: String) {
    db.write(move |context| {
        context.execute_batch(&statement)?;
        Ok(())
    })
    .await
    .unwrap();
}

async fn open(
    store: &TestStore,
    tables: Vec<SyncedTable>,
    migrations: Vec<Migration>,
) -> StoreDatabase {
    store.builder(tables, migrations).open().await.unwrap()
}

/// The key that `migration_insert` gives row `number`.
fn id(number: u128) -> String {
    uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 + number + 1).to_string()
}

fn circle() -> Audience {
    Audience::Circle(circle_id())
}

fn insert(number: u128, audience: Audience, value: i64, name: &str) -> String {
    format!(
        "INSERT INTO rows(id,audience,a,b) VALUES('{}','{audience}',{value},'{name}')",
        id(number)
    )
}

/// Another device's row `key` with the unique value `name`.
fn claim(number: u64, key: usize, name: &str) -> WriteRecord {
    let mut write = migration_insert(number, key, Audience::Store);
    write.header.schema_version = 2;
    let Operation::Insert(columns) = &mut write.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.get_mut("b").unwrap().value = Value::Text(name.into());
    write
}

async fn shown(db: &StoreDatabase) -> Shown {
    db.read(|sql| {
        Ok::<_, DbError>(sql.query("SELECT id,audience,a,b FROM rows", [], |r| {
            Ok((r.get(0)?, (r.get(1)?, r.get(2)?, r.get(3)?)))
        })?)
    })
    .await
    .unwrap()
    .into_iter()
    .collect()
}

/// The key and audience of each row recorded as present.
fn recorded(db: &StoreDatabase) -> BTreeSet<(Vec<u8>, String)> {
    db.inspect_writer(|db, _| {
        db.query(
            "SELECT r.key,r.audience,r.generation FROM _coven_rows r WHERE r.table_name='rows' AND NOT EXISTS(SELECT 1 FROM _coven_rows newer WHERE newer.table_name=r.table_name AND newer.key=r.key AND newer.audience=r.audience AND newer.generation>r.generation)",
            [],
            |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    r.get::<_, String>(1)?,
                    coven_database_base::write_encoding::counter(r.get(2)?)?,
                ))
            },
        )
        .unwrap()
    })
    .into_iter()
    .filter(|(_, _, generation)| generation % 2 == 1)
    .map(|(key, audience, _)| (key, audience))
    .collect()
}

/// A store's device, a member of the circle, after its app synced `rows`.
async fn synced(store: &TestStore, other: DeviceId) -> StoreDatabase {
    let db = open(store, all(), old()).await;
    connect(&db).await;
    store.join_circle(&db, circle_id());
    for device in
        [store.device(), other, DeviceId(101), DeviceId(102), DeviceId(103), DeviceId(104)]
    {
        TestStore::register(&db, device, 1);
    }
    db
}

/// Each row the app shows, by key: its audience, `a` and `b`.
type Shown = BTreeMap<String, (String, i64, String)>;

/// Two devices whose app synced `rows` and then stopped declaring it, and
/// has since written it: the first changed, deleted, inserted and moved
/// rows, and the second has other rows. With what the first one's app
/// shows.
async fn diverged() -> ([TestStore; 2], Shown) {
    static MADE: MadeStores<2, Shown> = MadeStores::new();
    MADE.copy(&SequentialIds::new(), async |[a_store, b_store]| {
        let a = synced(a_store, b_store.device()).await;
        for (number, audience, value, name) in [
            (1, Audience::Store, 1, "one"),
            (2, Audience::Store, 2, "two"),
            (3, Audience::Store, 3, "three"),
            (5, circle(), 5, "five"),
        ] {
            write(&a, insert(number, audience, value, name)).await;
        }
        // Two pairs of rows claim one value each, so a rule hides one of
        // each.
        for (number, key, name) in [(1, 10, "c"), (2, 11, "c"), (3, 12, "d"), (4, 13, "d")] {
            a.receive(claim(number, key, name).into()).await.unwrap();
        }
        let before = shown(&a).await;
        let hidden: Vec<u128> =
            [10, 11, 12, 13].into_iter().filter(|key| !before.contains_key(&id(*key))).collect();
        assert_eq!(hidden.len(), 2, "{before:?}");
        a.close().await.unwrap();
        let a = open(a_store, notes(), old()).await;
        for statement in [
            format!("UPDATE rows SET a=10 WHERE id='{}'", id(1)),
            format!("DELETE FROM rows WHERE id='{}'", id(2)),
            insert(4, Audience::Store, 4, "four"),
            format!("UPDATE rows SET audience='{}' WHERE id='{}'", circle(), id(3)),
            format!("UPDATE rows SET audience='store' WHERE id='{}'", id(5)),
            // Inserted again; the other hidden row stays gone.
            insert(hidden[0], Audience::Store, 7, "again"),
        ] {
            write(&a, statement).await;
        }
        let written = shown(&a).await;

        synced(b_store, a_store.device()).await.close().await.unwrap();
        let b = open(b_store, notes(), old()).await;
        for (number, audience, value, name) in
            [(1, Audience::Store, 100, "mine"), (9, Audience::Store, 9, "nine")]
        {
            write(&b, insert(number, audience, value, name)).await;
        }
        ([a, b], written)
    })
    .await
}

async fn rows_are_recorded_as_the_app_shows_them(way: Way) {
    let ([a_store, b_store], written) = diverged().await;
    let a = open(&a_store, all(), way.migrations()).await;
    assert_eq!(shown(&a).await, written);
    let present: BTreeSet<_> =
        written.iter().map(|(id, (audience, _, _))| (text_key(id), audience.clone())).collect();
    assert_eq!(recorded(&a), present);
    // The hidden row that stayed gone is kept as a lost value.
    let lost = a.lost_values().await.unwrap();
    assert!(
        matches!(
            lost.as_slice(),
            [loss] if matches!(loss.replaced_by, coven_database_base::Replacement::SchemaChange { .. })
        ),
        "{lost:?}"
    );
    let version = way.migrations().len() as u32;
    let store_raise = raise_frames(&a, 1, version).await.0;
    // A circle's raise waits until the device has the store's.
    coven_database::test_support::snapshots::load_raised(&a, &store_raise).await;
    let circle_raise = audience_raise_frames(&a, circle(), 2, version).await.0;

    // A second device, with other rows in its table.
    let b = open(&b_store, all(), way.migrations()).await;
    coven_database::test_support::snapshots::load_raised(&b, &store_raise).await;
    coven_database::test_support::snapshots::load_raised(&b, &circle_raise).await;
    assert_eq!(shown(&b).await, written);
    assert_eq!(recorded(&b), present);

    // A later breaking migration runs on both.
    for (store, db) in [(&a_store, a), (&b_store, b)] {
        db.close().await.unwrap();
        let mut later = way.migrations();
        later.push(breaking(version + 1, "CREATE INDEX rows_a ON rows(a)", all()));
        let db = open(store, all(), later).await;
        assert_eq!(shown(&db).await, written);
        db.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    rows_are_recorded_as_the_app_shows_them;
    when_the_first_breaking_migration_starts_it(Way::Starts);
    when_one_run_stops_and_starts_it(Way::StopsAndStarts);
}

/// A run that drops the table and creates it again leaves no record of an
/// old row present, not even of one that the app deleted while it didn't
/// declare the table.
#[tokio::test]
async fn a_table_dropped_and_created_again_shows_no_old_row() {
    let ([a_store, b_store], _) = diverged().await;
    let migrations = || {
        let mut migrations = old();
        migrations.extend([
            breaking(3, "DROP TABLE rows", notes()),
            Migration::addition(4, "rows again", MIGRATION_SCHEMA),
        ]);
        migrations
    };
    let a = open(&a_store, all(), migrations()).await;
    assert!(shown(&a).await.is_empty());
    assert!(recorded(&a).is_empty());
    let store_raise = raise_frames(&a, 1, 4).await.0;
    coven_database::test_support::snapshots::load_raised(&a, &store_raise).await;
    let circle_raise = audience_raise_frames(&a, circle(), 2, 4).await.0;

    let b = open(&b_store, all(), migrations()).await;
    coven_database::test_support::snapshots::load_raised(&b, &store_raise).await;
    coven_database::test_support::snapshots::load_raised(&b, &circle_raise).await;
    assert!(shown(&b).await.is_empty());
    assert!(recorded(&b).is_empty());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A deleted circle's row, which its deletion took out while the table was
/// declared, starts to sync with no record left present.
#[tokio::test]
async fn a_row_of_a_deleted_circle_leaves_no_record() {
    let store = TestStore::new();
    let db = synced(&store, DeviceId(101)).await;
    write(&db, insert(5, circle(), 5, "five")).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    open(&store, notes(), old()).await.close().await.unwrap();
    let db = open(&store, all(), Way::Starts.migrations()).await;
    assert!(shown(&db).await.is_empty());
    assert!(recorded(&db).is_empty());
    db.close().await.unwrap();
}
