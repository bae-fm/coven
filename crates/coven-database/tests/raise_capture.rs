//! What a breaking migration captures of the writes waiting in the queue, and how a
//! device judges, reloads and republishes them (§18).

use coven_crypto::AuthorshipHasher;
use coven_database::test_support::migrations::connect;
use coven_database::test_support::snapshots::{decode, load_one_by, prefix, SnapshotFrames};
use coven_database::test_support::{notes, records, sql, text_key, MadeStores, TestStore, NOTES};
use coven_database::test_utils::TestAuthorship;
use coven_database::{AttestingRaise, Authorship, StoreDatabase};
use coven_database_base::{DbError, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::admin::SnapshotId;
use coven_format::authorship::WriteEvidence;
use coven_format::snapshot::{SnapshotEncoder, SnapshotRecord};
use coven_format::value::Value;
use coven_format::write::WriteDisposition;
use coven_format::write_stream::WriteHeaderFrame;
use coven_foundation::id_source::{KeyId, SequentialIds};
use coven_merge::{Audience, WriteId};
use std::io::Cursor;
use std::sync::{Arc, Mutex};

/// The audience key a raise's signer attests with.
const KEY: KeyId = KeyId(uuid::Uuid::from_u128(1));

fn hasher() -> coven_crypto::AuthorshipHasher {
    coven_database::test_utils::TestAuthorship::key().derive().authorship_hasher()
}

fn initial() -> Migration {
    Migration::addition(1, "notes", NOTES)
}

fn index(version: u32, old_writes: coven_database_base::OldWrites) -> Migration {
    Migration::breaking(
        version,
        "index",
        if version == 2 {
            "CREATE INDEX titles ON notes(title)"
        } else {
            "CREATE INDEX bodies ON notes(body)"
        },
        old_writes,
        notes(),
    )
}

fn queue(db: &StoreDatabase) -> Vec<(u64, Vec<u8>, Option<Vec<u8>>)> {
    db.inspect_writer(|db, _| {
        db.query("SELECT u.number,u.record,k.sealing_keys FROM _coven_uploads u LEFT JOIN _coven_upload_keys k USING(device,number) ORDER BY u.number", [], |r| {
            Ok((coven_database_base::write_encoding::counter(r.get(0)?)?, r.get(1)?, r.get(2)?))
        })
        .unwrap()
    })
}

/// The raise's snapshot, and what its announcement signs of it.
async fn raise_frames(
    db: &StoreDatabase,
    number: u64,
    version: u32,
) -> (SnapshotFrames, Option<[u8; 32]>) {
    audience_raise_frames(db, Audience::Store, number, version).await
}

/// [`raise_frames`] of `audience`.
async fn audience_raise_frames(
    db: &StoreDatabase,
    audience: Audience,
    number: u64,
    version: u32,
) -> (SnapshotFrames, Option<[u8; 32]>) {
    let through = db.raise_captures().await.unwrap()[0].through.number;
    coven_database::test_support::publish_through(db, through).await.unwrap();
    db.prepare_raise_capture(audience.clone(), version).await.unwrap();
    let frames = Arc::new(Mutex::new(Vec::new()));
    let metadata = Arc::new(Mutex::new(None));
    let (output, start) = (frames.clone(), metadata.clone());
    let device = coven_database::test_support::local_device(db);
    let written = db
        .write_raise_snapshot(
            SnapshotId { audience, device, number },
            version,
            KEY,
            hasher(),
            move |header| {
                *start.lock().unwrap() = Some(prefix(header));
                Ok::<_, std::convert::Infallible>(())
            },
            move |frame| {
                output.lock().unwrap().push(frame);
                Ok(())
            },
        )
        .await
        .unwrap();
    let prefix = metadata.lock().unwrap().take().unwrap();
    let frames = std::mem::take(&mut *frames.lock().unwrap());
    (SnapshotFrames { prefix, frames }, written.attests)
}

#[tokio::test]
async fn attempted_and_untried_records_survive_successive_migrations() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    connect(&db).await;
    sql(&db, "INSERT INTO notes VALUES('9','attempted','body')").await.unwrap();
    coven_database::test_support::upload::attempt(&db, 9).await.unwrap();
    sql(&db, "UPDATE notes SET title='untried'").await.unwrap();
    let original = queue(&db);
    assert!(original[0].2.is_some() && original[1].2.is_none());
    db.close().await.unwrap();
    let mut migrations = vec![initial(), index(2, coven_database_base::OldWrites::Drop)];
    for version in [2, 3] {
        if version == 3 {
            migrations.push(index(3, coven_database_base::OldWrites::Drop));
        }
        let db = store.builder(notes(), migrations.clone()).open().await.unwrap();
        // Every original record keeps its bytes and fixed keys; each
        // migration appends only its own empty marker (§18.5).
        let queued = queue(&db);
        assert_eq!(queued[..2], original[..]);
        let markers = records(&db)[2..]
            .iter()
            .map(|r| (r.header.position.number, r.header.disposition, r.parts.len()))
            .collect::<Vec<_>>();
        let expected: Vec<_> = (3..=version as u64 + 1)
            .map(|number| (number, WriteDisposition::Migration, 0))
            .collect();
        assert_eq!(markers, expected);
        // The newest migration's capture replaces the unpublished one.
        let captures = db.raise_captures().await.unwrap();
        assert_eq!(captures.len(), 1);
        assert_eq!(captures[0].version, version);
        assert_eq!(captures[0].through.number, version as u64 + 1);
        assert_eq!(db.raise_captures().await.unwrap().first().map_or(0, |c| c.version), version);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn the_capture_stops_at_the_marker_and_later_app_writes_stay_outside() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    connect(&db).await;
    sql(&db, "INSERT INTO notes VALUES('n','old title','body')").await.unwrap();
    db.close().await.unwrap();
    let db = store
        .builder(notes(), vec![initial(), index(2, coven_database_base::OldWrites::Drop)])
        .open()
        .await
        .unwrap();
    let device = coven_database::test_support::local_device(&db);
    sql(&db, "UPDATE notes SET title='after the marker'").await.unwrap();
    let capture = db.raise_captures().await.unwrap().remove(0);
    assert_eq!(capture.audience, Audience::Store);
    assert_eq!(capture.through, WriteId { device, number: 2 });
    assert_eq!(capture.covers, 1);
    // Sealing names the published identity; the rows are the captured ones.
    let (header, records) = decode(&raise_frames(&db, 7, 2).await.0);
    assert_eq!(header.id.number, 7);
    assert_eq!(header.covers, db.applied_slot().await.unwrap());
    let titles: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Merge(row) => Some(row.state.cells()["title"].value.value.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(titles, [Value::Text("old title".into())]);
    // A raise captured at another version cannot be sealed under this one.
    assert!(db
        .write_raise_snapshot(
            SnapshotId { audience: Audience::Store, device, number: 8 },
            3,
            KEY,
            hasher(),
            |_| Ok::<_, std::convert::Infallible>(()),
            |_| Ok(())
        )
        .await
        .is_err());
    db.discard_raise_capture(Audience::Store, 2).await.unwrap();
    assert!(db.raise_captures().await.unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test]
async fn the_unconfirmed_prefix_names_each_own_write_through_the_marker() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    connect(&db).await;
    sql(&db, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    db.close().await.unwrap();
    let db = store
        .builder(notes(), vec![initial(), index(2, coven_database_base::OldWrites::Drop)])
        .open()
        .await
        .unwrap();
    sql(&db, "UPDATE notes SET title='later'").await.unwrap();
    let through = db.raise_captures().await.unwrap()[0].through;
    for number in [1, 2] {
        assert_eq!(
            db.unconfirmed_own_prefix(through).await.unwrap(),
            Some(WriteId { device: through.device, number })
        );
        coven_database::test_support::publish_through(&db, number).await.unwrap();
    }
    // The later app write is still queued; it is not part of the prefix.
    assert_eq!(db.unconfirmed_own_prefix(through).await.unwrap(), None);
    assert_eq!(queue(&db).len(), 1);
    db.close().await.unwrap();
}

/// Index version 2 with a converter that keeps an old write's changes.
fn converted_index() -> Migration {
    index(2, coven_database_base::OldWrites::Convert(std::sync::Arc::new(|_| Ok(()))))
}

/// A store with one note that its app then migrated by `converted_index`.
async fn migrated() -> (TestStore, StoreDatabase) {
    static MADE: MadeStores<1> = MadeStores::new();
    let migrate = async |store: &TestStore| {
        store.builder(notes(), vec![initial(), converted_index()]).open().await.unwrap()
    };
    let ([store], ()) = MADE
        .copy(&SequentialIds::new(), async |[store]| {
            let db = store.schema(notes(), NOTES).await.unwrap();
            connect(&db).await;
            sql(&db, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
            db.close().await.unwrap();
            ([migrate(store).await], ())
        })
        .await;
    let db = migrate(&store).await;
    (store, db)
}

async fn title(db: &StoreDatabase) -> String {
    db.read(|sql| {
        Ok::<_, DbError>(sql.query_row("SELECT title FROM notes WHERE id='n'", [], |r| r.get(0))?)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_migrated_device_judges_received_writes_under_its_capture() {
    let (_store, db) = migrated().await;
    let capture = db.raise_captures().await.unwrap().remove(0);
    // An old-schema write from a peer that has not updated converts as the
    // kept raise will judge it, instead of waiting for that raise (§18.5).
    let outcome = coven_database::test_support::try_remote_update_at(
        &db,
        "notes",
        "n",
        &[("title", Value::Text("remote".into()))],
        Some(1),
    )
    .await
    .unwrap();
    assert_eq!(outcome, coven_database_base::ApplyOutcome::Applied);
    assert_eq!(title(&db).await, "remote");
    let remote = db.applied_slot().await.unwrap();
    assert!(capture.covers < remote);
    let again = db.prepare_raise_capture(Audience::Store, 2).await.unwrap().unwrap();
    assert_eq!(again.covers, remote);
    assert_eq!(again.through, capture.through);
    let (header, records) = decode(&raise_frames(&db, 3, 2).await.0);
    assert_eq!(header.covers, again.covers);
    assert!(records.iter().any(|record| matches!(
        record,
        SnapshotRecord::Merge(row)
            if row.state.cells()["title"].value.value == Value::Text("remote".into())
    )));
    db.close().await.unwrap();
}

#[tokio::test]
async fn refreshing_coverage_preserves_the_original_captured_prefix() {
    let (_store, db) = migrated().await;
    let capture = db.raise_captures().await.unwrap().remove(0);
    sql(&db, "UPDATE notes SET title='after the marker'").await.unwrap();
    coven_database::test_support::publish_through(&db, capture.through.number).await.unwrap();
    let again = db.prepare_raise_capture(Audience::Store, 2).await.unwrap().unwrap();
    assert_eq!(again.through, capture.through);
    assert_eq!(again.covers, db.applied_slot().await.unwrap());
    assert_eq!(db.sendable_through().await.unwrap(), Some(capture.through.number));
    assert_eq!(queue(&db).len(), 1);
    assert_eq!(db.unconfirmed_own_prefix(again.through).await.unwrap(), None);
    assert_eq!(db.prepare_raise_capture(Audience::Store, 3).await.unwrap(), None);
    let (_, records) = decode(&raise_frames(&db, 3, 2).await.0);
    assert!(records.iter().any(|r|matches!(r,SnapshotRecord::Merge(row) if row.state.cells()["title"].value.value==Value::Text("title".into()))));
    assert_eq!(title(&db).await, "after the marker");
    db.close().await.unwrap();
}

/// Write 1, a migration (marker 2), write 3, a second migration (marker 4),
/// then write 5: the one capture runs through marker 4 and takes the writes
/// between the markers too, the first marker goes out with them and replaces
/// nothing as a lost value, and write 5 waits for the raise, also across a
/// reopen (§18.5).
#[tokio::test]
async fn a_second_breaking_migration_captures_the_writes_between_its_markers() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    connect(&db).await;
    sql(&db, "INSERT INTO notes VALUES('n','one','body')").await.unwrap();
    db.close().await.unwrap();
    let mut migrations = vec![initial(), index(2, coven_database_base::OldWrites::Drop)];
    let db = store.builder(notes(), migrations.clone()).open().await.unwrap();
    sql(&db, "UPDATE notes SET title='three'").await.unwrap();
    db.close().await.unwrap();
    migrations.push(index(3, coven_database_base::OldWrites::Drop));
    let db = store.builder(notes(), migrations.clone()).open().await.unwrap();
    sql(&db, "UPDATE notes SET title='five'").await.unwrap();
    let device = coven_database::test_support::local_device(&db);
    let positions = |db: &StoreDatabase| {
        records(db)
            .iter()
            .map(|r| (r.header.position.number, r.header.disposition))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        positions(&db),
        [
            (1, WriteDisposition::Apply),
            (2, WriteDisposition::Migration),
            (3, WriteDisposition::Apply),
            (4, WriteDisposition::Migration),
            (5, WriteDisposition::Apply),
        ]
    );
    db.close().await.unwrap();

    // Reopening keeps the same queued writes, captured version and wait.
    let db = store.builder(notes(), migrations).open().await.unwrap();
    let captures = db.raise_captures().await.unwrap();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].version, 3);
    assert_eq!(captures[0].through, WriteId { device, number: 4 });
    let through = captures[0].through;
    for number in 1..=4 {
        assert_eq!(
            db.unconfirmed_own_prefix(through).await.unwrap(),
            Some(WriteId { device, number })
        );
        coven_database::test_support::publish_through(&db, number).await.unwrap();
    }
    assert_eq!(db.unconfirmed_own_prefix(through).await.unwrap(), None);
    assert_eq!(queue(&db).len(), 1);
    assert_eq!(queue(&db)[0].0, 5);
    assert_eq!(db.sendable_through().await.unwrap(), Some(4));
    let (header, _) = decode(&raise_frames(&db, 6, 3).await.0);
    assert_eq!(header.schema_version, 3);
    assert!(db.lost_values().await.unwrap().is_empty());
    db.close().await.unwrap();
}

/// A raise's snapshot is refused once another slot has applied since its
/// capture covered the applied prefix; capturing again covers the new slot
/// (§18.5).
#[tokio::test]
async fn a_raise_snapshot_after_another_slot_applies_fails_as_capture_changed() {
    let (_store, db) = migrated().await;
    let capture = db.raise_captures().await.unwrap().remove(0);
    let outcome = coven_database::test_support::try_remote_update_at(
        &db,
        "notes",
        "n",
        &[("title", Value::Text("remote".into()))],
        Some(1),
    )
    .await
    .unwrap();
    assert_eq!(outcome, coven_database_base::ApplyOutcome::Applied);
    assert!(capture.covers < db.applied_slot().await.unwrap());
    coven_database::test_support::publish_through(&db, capture.through.number).await.unwrap();
    let device = coven_database::test_support::local_device(&db);
    let id = SnapshotId { audience: Audience::Store, device, number: 3 };
    let refused = db
        .write_raise_snapshot(
            id,
            2,
            KEY,
            hasher(),
            |_| Ok::<_, std::convert::Infallible>(()),
            |_| Ok(()),
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(coven_database_transactions::SnapshotWriteError::Database(DbError::CaptureChanged))
        ),
        "{refused:?}"
    );
    db.close().await.unwrap();
}

/// An addition-only update while a raise waits moves that raise to the
/// update's version, captured again at its schema so the snapshot's header
/// names the version it raises to; once no capture waits, an addition raises
/// nothing (§18.5; sequence `RaiseQueue.addition_raises_its_version`).
#[tokio::test]
async fn an_addition_moves_a_waiting_raise_to_its_version() {
    let (store, db) = migrated().await;
    let before = db.raise_captures().await.unwrap().remove(0);
    db.close().await.unwrap();
    let color = Migration::addition(3, "color", "ALTER TABLE notes ADD COLUMN color TEXT");
    let three = vec![initial(), converted_index(), color];
    let db = store.builder(notes(), three.clone()).open().await.unwrap();
    let moved = db.raise_captures().await.unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!((moved[0].version, moved[0].through), (3, before.through));
    assert_eq!(db.raise_captures().await.unwrap().first().map_or(0, |c| c.version), 3);
    let (header, _) = decode(&raise_frames(&db, 1, 3).await.0);
    assert_eq!(header.schema_version, 3);
    // Its raise published, a later addition raises nothing.
    db.discard_raise_capture(Audience::Store, 3).await.unwrap();
    db.close().await.unwrap();
    let mut four = three;
    four.push(Migration::addition(4, "size", "ALTER TABLE notes ADD COLUMN size INTEGER"));
    let db = store.builder(notes(), four).open().await.unwrap();
    assert!(db.raise_captures().await.unwrap().is_empty());
    assert_eq!(db.raise_captures().await.unwrap().first().map_or(0, |c| c.version), 0);
    db.close().await.unwrap();
}

/// Another device's established raise replaces what this device's own
/// unpublished migration computed: its marker sets nothing here, so a later
/// write names the raise's migration write as the setter, a source every
/// receiver holds (§18.6).
#[tokio::test]
async fn an_adopted_raise_replaces_an_unpublished_migrations_setters() {
    let ids = coven_foundation::id_source::SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let a = a_store.schema(notes(), NOTES).await.unwrap();
    let b = b_store.schema(notes(), NOTES).await.unwrap();
    connect(&a).await;
    connect(&b).await;
    for db in [&a, &b] {
        TestStore::register(db, a_store.device(), 1);
        TestStore::register(db, b_store.device(), 1);
    }
    sql(&a, "INSERT INTO notes VALUES('n','title','body')").await.unwrap();
    b.receive(records(&a).remove(0).into()).await.unwrap();
    let fill = || {
        Migration::breaking(
            2,
            "fill",
            "UPDATE notes SET body='migrated'",
            coven_database_base::OldWrites::Drop,
            notes(),
        )
    };
    let mut migrated = Vec::new();
    for (store, db) in [(&a_store, a), (&b_store, b)] {
        db.close().await.unwrap();
        migrated.push(store.builder(notes(), vec![initial(), fill()]).open().await.unwrap());
    }
    let (a, b) = (&migrated[0], &migrated[1]);
    let marker = records(a).pop().unwrap().header.position;
    let raise = raise_frames(a, 1, 2).await.0;
    let own = records(b).pop().unwrap().header;
    assert_eq!(own.disposition, WriteDisposition::Migration);
    assert_ne!(own.position, marker);
    coven_database::test_support::snapshots::load_one(
        b,
        decode(&raise).0.id,
        raise.prefix.clone(),
        std::io::Cursor::new(raise.concat()),
    )
    .await
    .unwrap();
    sql(b, "UPDATE notes SET body='later'").await.unwrap();
    let later = records(b).pop().unwrap();
    assert_eq!(later.parts[0].rows[0].sources.setters["body"].change.write, marker);
    for db in migrated {
        db.close().await.unwrap();
    }
}

/// An audience's snapshot at the applied slot, leaving the queue unpublished.
async fn unpublished_frames(db: &StoreDatabase, audience: Audience) -> SnapshotFrames {
    let frames = Arc::new(Mutex::new(Vec::new()));
    let metadata = Arc::new(Mutex::new(None));
    let (output, start) = (frames.clone(), metadata.clone());
    db.write_snapshot(
        coven_database::test_support::snapshots::id(audience),
        move |header| {
            *start.lock().unwrap() = Some(prefix(header));
            Ok::<_, std::convert::Infallible>(())
        },
        move |frame| {
            output.lock().unwrap().push(frame);
            Ok(())
        },
    )
    .await
    .unwrap();
    let prefix = metadata.lock().unwrap().take().unwrap();
    let frames = std::mem::take(&mut *frames.lock().unwrap());
    SnapshotFrames { prefix, frames }
}

/// A reload replays its slots only into the audiences it loads. This
/// device's own write in its captured prefix stays applied once in the store
/// audience the reload keeps, while the reload loads a circle (§16.5, §18.5).
#[tokio::test]
async fn a_reload_replays_a_captured_write_only_into_the_audiences_it_loads() {
    use coven_database_base::{RowIdentity, SyncedTable};
    const SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,value INTEGER NOT NULL)";
    let tables = || {
        vec![SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience")]
    };
    let schema = || Migration::addition(1, "notes", SCHEMA);
    let circle = coven_foundation::id_source::CircleId(uuid::Uuid::from_u128(10));
    let store = TestStore::new();
    let db = store.builder(tables(), vec![schema()]).open().await.unwrap();
    connect(&db).await;
    store.join_circle(&db, circle);
    sql(&db, "INSERT INTO notes VALUES('00000000-0000-4000-8000-000000000001','store',1)")
        .await
        .unwrap();
    let written = records(&db).remove(0);
    db.close().await.unwrap();
    let index = Migration::breaking(
        2,
        "index",
        "CREATE INDEX values_index ON notes(value)",
        coven_database_base::OldWrites::Drop,
        tables(),
    );
    let db = store.builder(tables(), vec![schema(), index]).open().await.unwrap();
    // Another member raised the circle to version 2, so this device keeps no
    // capture of it, and the circle's snapshot, at version 2, covers the
    // slots before the write's (§16.2, §18.3).
    db.discard_raise_capture(Audience::Circle(circle), 2).await.unwrap();
    let circle_snapshot = unpublished_frames(&db, Audience::Circle(circle)).await;
    coven_database::test_support::publish_through(&db, written.header.position.number)
        .await
        .unwrap();
    db.load_snapshots::<coven_database::test_support::pending::Record, _>(
        coven_database::test_support::reload(
            &db,
            vec![circle_snapshot.input()],
            vec![coven_database::test_support::snapshots::stream(&written)],
            Arc::new(coven_database::test_utils::TestAuthorship),
        )
        .await,
        None,
    )
    .await
    .unwrap();
    let values = db
        .read(|sql| {
            Ok::<_, DbError>(sql.query("SELECT audience,value FROM notes", [], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?)
        })
        .await
        .unwrap();
    assert_eq!(values, [("store".to_string(), 1)]);
    db.close().await.unwrap();
}

/// Ana stages a file and sends the write, then migrates; Ben migrates too and
/// his raise is established first. Her upload completed after her marker, so
/// the write completing it waits behind the raise. Her migration left the
/// file's record as it was, so that write names the write that staged the
/// file, which Ben's snapshot holds, and loading his raise keeps it (§18.4,
/// §18.5).
#[tokio::test]
async fn a_file_write_after_the_marker_survives_another_devices_raise() {
    use coven_database::test_support::files::{
        complete_uploads, namespaces, stage, tables, SCHEMA,
    };
    let ids = coven_foundation::id_source::SequentialIds::new();
    let a_store = TestStore::with_ids(&ids);
    let b_store = TestStore::with_ids(&ids);
    let open = |store: &TestStore, migrations: Vec<Migration>| {
        store
            .builder(tables(), migrations)
            .namespaces(namespaces(coven_database_base::Provenance::AppProvided))
            .open()
    };
    let initial = || Migration::addition(1, "files", SCHEMA);
    let titles = || {
        Migration::breaking(
            2,
            "titles",
            "CREATE INDEX files_title ON files(title)",
            coven_database_base::OldWrites::Drop,
            tables(),
        )
    };
    let a = open(&a_store, vec![initial()]).await.unwrap();
    let b = open(&b_store, vec![initial()]).await.unwrap();
    connect(&a).await;
    connect(&b).await;
    for db in [&a, &b] {
        TestStore::register(db, a_store.device(), 1);
        TestStore::register(db, b_store.device(), 1);
    }
    stage(&a, b"cover".to_vec(), true).await.unwrap();
    let staged = records(&a).remove(0);
    coven_database::test_support::publish(&a).await.unwrap();
    b.receive(staged.clone().into()).await.unwrap();
    let mut migrated = Vec::new();
    for (store, db) in [(&a_store, a), (&b_store, b)] {
        db.close().await.unwrap();
        migrated.push(open(store, vec![initial(), titles()]).await.unwrap());
    }
    let (a, b) = (&migrated[0], &migrated[1]);
    complete_uploads(a).await;
    let completion = records(a).pop().unwrap();
    let raise = raise_frames(b, 1, 2).await.0;
    coven_database::test_support::snapshots::load_one(
        a,
        decode(&raise).0.id,
        raise.prefix.clone(),
        std::io::Cursor::new(raise.concat()),
    )
    .await
    .unwrap();
    let file = &completion.parts[0].rows[0];
    assert_eq!(file.row.table, "coven_files");
    assert_eq!(
        file.sources.generation.as_ref().map(|source| source.write),
        Some(staged.header.position)
    );
    assert_eq!(records(a).pop().unwrap().header, completion.header);
    for db in migrated {
        db.close().await.unwrap();
    }
}

/// Version 2 of the app declares that notes have owners.
fn owned_at_two() -> Vec<Migration> {
    let declare = Migration::breaking(
        2,
        "owners",
        "CREATE INDEX titles ON notes(title)",
        coven_database_base::OldWrites::Drop,
        notes(),
    );
    vec![initial(), declare]
}

fn owned_notes() -> Vec<SyncedTable> {
    notes().into_iter().map(SyncedTable::owner_only).collect()
}

/// A history that holds the announcement of the raise snapshot `snapshot`.
struct Announced {
    snapshot: SnapshotId,
    raise: AttestingRaise,
}

impl Authorship for Announced {
    fn header(&self, evidence: &WriteEvidence) -> Result<WriteHeaderFrame, DbError> {
        TestAuthorship.header(evidence)
    }

    fn hasher(&self, audience: &Audience, key: KeyId) -> Result<AuthorshipHasher, DbError> {
        TestAuthorship.hasher(audience, key)
    }

    fn raise(&self, snapshot: &SnapshotId) -> Result<Option<AttestingRaise>, DbError> {
        Ok((*snapshot == self.snapshot).then_some(self.raise))
    }
}

/// Load `bytes` of the snapshot `frames` into a new install of version 2, whose
/// history is `announced`.
async fn load_attested(
    frames: &SnapshotFrames,
    bytes: Vec<u8>,
    announced: Announced,
) -> (TestStore, StoreDatabase, Result<(), DbError>) {
    // Its own migration marker is not the snapshot's writer's.
    let ids = SequentialIds::new();
    ids.skip_to(500);
    let store = TestStore::with_ids(&ids);
    let target = store.builder(owned_notes(), owned_at_two()).open().await.unwrap();
    let (id, prefix, _) = frames.input();
    let result = load_one_by(&target, id, prefix, Cursor::new(bytes), Arc::new(announced)).await;
    (store, target, result)
}

fn refused(result: Result<(), DbError>) -> &'static str {
    match result {
        Err(DbError::Snapshot(coven_database_base::SnapshotError::Inconsistent(reason))) => reason,
        other => panic!("expected an inconsistent snapshot, got {other:?}"),
    }
}

/// The raise that gives notes their owners attests who made each one. A
/// loader takes that statement against the root its raise announced, for the
/// tables that raise gave owners, and only for the write it names; in a later
/// snapshot, only once the raise has applied (D7.5).
#[tokio::test]
async fn an_attestation_counts_only_as_its_raise_announced_it() {
    let store = TestStore::new();
    let db = store.schema(notes(), NOTES).await.unwrap();
    connect(&db).await;
    sql(&db, "INSERT INTO notes VALUES('m','first','body')").await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','second','body')").await.unwrap();
    db.close().await.unwrap();
    let db = store.builder(owned_notes(), owned_at_two()).open().await.unwrap();
    let (frames, attests) = raise_frames(&db, 7, 2).await;
    let snapshot = decode(&frames).0.id;
    let raise = AttestingRaise { root: attests.unwrap(), version: 2, after: 1, applied: true };
    let announced = |raise| Announced { snapshot: snapshot.clone(), raise };
    let (_store, target, loaded) = load_attested(&frames, frames.concat(), announced(raise)).await;
    loaded.unwrap();
    // The device that loaded it passes the statement on.
    let later = coven_database::test_support::snapshots::capture(
        &target,
        coven_database::test_support::snapshots::id(Audience::Store),
    )
    .await;
    let unproven = "snapshot claims an owned row's authorship without evidence of it";
    let cases = [
        (
            &frames,
            AttestingRaise { root: [0; 32], ..raise },
            Some("attestation differs from the root its raise announced"),
        ),
        // Notes had their owners before a raise from 2.
        (&frames, AttestingRaise { after: 2, ..raise }, Some(unproven)),
        // The raise's own snapshot, which the raise entry names.
        (&frames, AttestingRaise { applied: false, ..raise }, None),
        (&later, raise, None),
        (
            &later,
            AttestingRaise { applied: false, ..raise },
            Some("attestation names no applied raise"),
        ),
    ];
    for (frames, raise, refusal) in cases {
        let (_store, loader, loaded) =
            load_attested(frames, frames.concat(), announced(raise)).await;
        match refusal {
            Some(reason) => assert_eq!(refused(loaded), reason),
            None => loaded.unwrap(),
        }
        loader.close().await.unwrap();
    }
    // The statement names the write that made each note: claiming the other
    // one is claiming what nobody stated.
    let (header, mut records) = decode(&frames);
    let written: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            SnapshotRecord::Creation(creation) => Some(creation.write),
            _ => None,
        })
        .collect();
    for record in &mut records {
        if let SnapshotRecord::Creation(creation) = record {
            creation.write = written[1];
            creation.creator.write = written[1];
        }
    }
    let (mut encoder, mut bytes) = SnapshotEncoder::start(header).unwrap();
    for record in records {
        bytes.extend(encoder.record(record).unwrap());
    }
    bytes.extend(encoder.finish().unwrap());
    let (_store, loader, loaded) = load_attested(&frames, bytes, announced(raise)).await;
    assert_eq!(refused(loaded), unproven);
    for db in [db, target, loader] {
        db.close().await.unwrap();
    }
}

/// `rows`, whose circle a row names in its audience column, synced until the
/// app stopped declaring it, and synced again.
mod a_table_the_last_open_did_not_declare {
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
            let hidden: Vec<u128> = [10, 11, 12, 13]
                .into_iter()
                .filter(|key| !before.contains_key(&id(*key)))
                .collect();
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
}
