//! `rows`, whose circle a row names in its audience column, synced until a
//! breaking migration stopped syncing it, and synced again by a later one.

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

/// The migrations once a breaking one stops syncing `rows`, which the
/// database keeps.
fn stopping() -> Vec<Migration> {
    let mut migrations = old();
    migrations.push(breaking(3, "", all()));
    migrations
}

/// The same, and then one that syncs it again.
fn syncing_again() -> Vec<Migration> {
    let mut migrations = stopping();
    migrations.push(breaking(4, "", notes()));
    migrations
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

/// The snapshots of `db`'s raises to `version`, of the store and then of the
/// circle. The circle's raise waits for the store's to land (§18.3).
async fn raises(db: &StoreDatabase, version: u32) -> (SnapshotFrames, SnapshotFrames) {
    let store = raise_frames(db, 1, version).await.0;
    coven_database::test_support::snapshots::load_raised(db, &store).await;
    let circle = audience_raise_frames(db, circle(), 2, version).await.0;
    (store, circle)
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

/// Two devices whose app synced `rows` and then stopped syncing it, and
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
        let a = open(a_store, notes(), stopping()).await;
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
        let b = open(b_store, notes(), stopping()).await;
        for (number, audience, value, name) in
            [(1, Audience::Store, 100, "mine"), (9, Audience::Store, 9, "nine")]
        {
            write(&b, insert(number, audience, value, name)).await;
        }
        ([a, b], written)
    })
    .await
}

#[tokio::test]
async fn rows_are_recorded_as_the_app_shows_them() {
    let ([a_store, b_store], written) = diverged().await;
    let a = open(&a_store, all(), syncing_again()).await;
    assert_eq!(shown(&a).await, written);
    let present: BTreeSet<_> =
        written.iter().map(|(id, (audience, _, _))| (text_key(id), audience.clone())).collect();
    assert_eq!(recorded(&a), present);
    // The two rows that a rule hid when the table stopped syncing stay lost.
    let lost = a.lost_values().await.unwrap();
    assert!(
        matches!(
            lost.as_slice(),
            [first, second] if [first, second].iter().all(|loss| {
                matches!(loss.replaced_by, coven_database_base::Replacement::Rules(_))
            })
        ),
        "{lost:?}"
    );
    let (store_raise, circle_raise) = raises(&a, 4).await;

    // A second device, with other rows in its table.
    let b = open(&b_store, all(), syncing_again()).await;
    coven_database::test_support::snapshots::load_raised(&b, &store_raise).await;
    coven_database::test_support::snapshots::load_raised(&b, &circle_raise).await;
    assert_eq!(shown(&b).await, written);
    assert_eq!(recorded(&b), present);

    // A later breaking migration runs on both.
    for (store, db) in [(&a_store, a), (&b_store, b)] {
        db.close().await.unwrap();
        let mut later = syncing_again();
        later.push(breaking(5, "CREATE INDEX rows_a ON rows(a)", all()));
        let db = open(store, all(), later).await;
        assert_eq!(shown(&db).await, written);
        db.close().await.unwrap();
    }
}

/// A run that drops the table and creates it again leaves no record of an
/// old row present, not even of one that the app deleted while the table
/// didn't sync.
#[tokio::test]
async fn a_table_dropped_and_created_again_shows_no_old_row() {
    let ([a_store, b_store], _) = diverged().await;
    let migrations = || {
        let mut migrations = stopping();
        migrations.extend([
            breaking(4, "DROP TABLE rows", notes()),
            Migration::addition(5, "rows again", MIGRATION_SCHEMA),
        ]);
        migrations
    };
    let a = open(&a_store, all(), migrations()).await;
    assert!(shown(&a).await.is_empty());
    assert!(recorded(&a).is_empty());
    let (store_raise, circle_raise) = raises(&a, 5).await;

    let b = open(&b_store, all(), migrations()).await;
    coven_database::test_support::snapshots::load_raised(&b, &store_raise).await;
    coven_database::test_support::snapshots::load_raised(&b, &circle_raise).await;
    assert!(shown(&b).await.is_empty());
    assert!(recorded(&b).is_empty());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

/// A deleted circle's row, which its deletion took out while the table
/// synced, has no record left present once the table syncs again.
#[tokio::test]
async fn a_row_of_a_deleted_circle_leaves_no_record() {
    let store = TestStore::new();
    let db = synced(&store, DeviceId(101)).await;
    write(&db, insert(5, circle(), 5, "five")).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    open(&store, notes(), stopping()).await.close().await.unwrap();
    let db = open(&store, all(), syncing_again()).await;
    assert!(shown(&db).await.is_empty());
    assert!(recorded(&db).is_empty());
    db.close().await.unwrap();
}
