use super::*;
use crate::test_support::pending::Record;
use crate::test_support::{notes, MadeStore, Migrated, MigrationStore, NOTES};
use crate::Migration;
use coven_database_base::OldWrites;
use coven_format::write::WriteDisposition;
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;

fn applied_slot(db: &Migrated) -> u64 {
    db.store.on_writer(|connection, _| coven_database_base::sequence::applied(connection).unwrap())
}

fn rebuilds_waiting(
    db: &Migrated,
) -> std::collections::BTreeMap<Audience, Option<coven_merge::WriteId>> {
    db.store.on_writer(|connection, _| {
        coven_database_base::reload_gate::rebuilding(connection).unwrap()
    })
}

fn reloading_audiences(db: &Migrated) -> std::collections::BTreeSet<Audience> {
    db.store.on_writer(|connection, _| {
        coven_database_base::reload_gate::reloading_audiences(connection).unwrap()
    })
}

fn raise_captures(db: &Migrated) -> Vec<crate::RaiseCapture> {
    db.store.on_writer(|connection, call| {
        crate::migrations::raise_capture::captures(connection, call.local_device().unwrap())
            .unwrap()
    })
}

fn pending_records(db: &Migrated) -> Vec<Record> {
    db.store.on_writer(|connection, _| coven_database_base::pending::read(connection).unwrap())
}

fn circle(number: u128) -> CircleId {
    CircleId(uuid::Uuid::from_u128(number))
}

fn garden() -> Audience {
    Audience::Circle(circle(1))
}

fn index() -> Migration {
    Migration::breaking(2, "index", "CREATE INDEX titles ON notes(title)", OldWrites::Drop, notes())
}

/// This device after its app migrated: a store raise captured through its
/// migration marker, which is the third write.
fn migrated() -> (MigrationStore, Migrated) {
    static MADE: MadeStore = MadeStore::new();
    let migrate = |store: &MigrationStore| {
        store
            .migrate(notes(), vec![Migration::addition(1, "notes", NOTES), index()])
            .open()
            .unwrap()
    };
    let store = MADE.copy(|store| {
        let db = store.schema(notes(), NOTES).unwrap();
        db.connect();
        db.sql("INSERT INTO notes VALUES('n','title','body')").unwrap();
        db.close();
        migrate(store)
    });
    let db = migrate(&store);
    (store, db)
}

#[test]
fn beginning_a_wait_queues_a_marker_read_through_the_applied_slot_and_gates_the_circle() {
    let (_store, db) = migrated();
    let before = db.records();
    let applied = applied_slot(&db);
    let newest = before.iter().map(|r| r.header.timestamp).max().unwrap();
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden()],
        )
        .unwrap();
    });
    let queued = db.records();
    assert_eq!(queued.len(), before.len() + 1);
    let marker = queued.last().unwrap();
    assert_eq!(marker.header.disposition, WriteDisposition::Migration);
    assert!(marker.parts.is_empty());
    assert_eq!(marker.header.read_through, applied);
    assert_eq!(marker.header.schema_version, 2);
    assert!(marker.header.timestamp > newest, "newer than every write the device holds");
    assert_eq!(marker.header.position.number, before.last().unwrap().header.position.number + 1);
    let waiting = rebuilds_waiting(&db);
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[&garden()], Some(marker.header.position));
    assert_eq!(reloading_audiences(&db), [garden()].into());
    assert_eq!(pending_records(&db).len(), 1, "the circle's wait is recorded as a pending record");
    db.close();
}

#[test]
fn a_waiting_raise_captures_the_marker_too() {
    let (_store, db) = migrated();
    let before = raise_captures(&db);
    assert!(!before.is_empty(), "the migration captured the store");
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden()],
        )
        .unwrap();
    });
    let marker = db.records().last().unwrap().header.position;
    for capture in raise_captures(&db) {
        assert_eq!(capture.through, marker, "no raise goes out ahead of the rebuild's marker");
    }
    db.close();
}

#[test]
fn beginning_the_stores_wait_drops_the_capture_the_migration_made_of_it() {
    let (_store, db) = migrated();
    assert!(raise_captures(&db).iter().any(|c| c.audience == Audience::Store));
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[Audience::Store],
        )
        .unwrap();
    });
    assert!(
        raise_captures(&db).iter().all(|c| c.audience != Audience::Store),
        "the rebuild's install makes the store's capture"
    );
    assert!(rebuilds_waiting(&db).contains_key(&Audience::Store));
    db.close();
}

#[test]
fn a_reload_replaces_a_rebuild_wait() {
    let (_store, db) = migrated();
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden()],
        )
        .unwrap();
        coven_database_base::reload_gate::require_reload::<Record>(connection, call, &garden())
            .unwrap();
    });
    assert!(rebuilds_waiting(&db).is_empty());
    assert_eq!(reloading_audiences(&db), [garden()].into());
    db.close();
}

#[test]
fn a_breaking_migration_points_a_waiting_rebuild_at_its_own_marker() {
    let (store, db) = migrated();
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden()],
        )
        .unwrap();
    });
    let first = rebuilds_waiting(&db)[&garden()];
    db.close();
    let third = Migration::breaking(
        3,
        "bodies",
        "CREATE INDEX bodies ON notes(body)",
        OldWrites::Drop,
        notes(),
    );
    let db = store
        .migrate(notes(), vec![Migration::addition(1, "notes", NOTES), index(), third])
        .open()
        .unwrap();
    let marker = db.records().last().unwrap().clone();
    assert_eq!(marker.header.schema_version, 3);
    let waiting = rebuilds_waiting(&db);
    assert_eq!(waiting[&garden()], Some(marker.header.position));
    assert_ne!(waiting[&garden()], first);
    db.close();
}

#[test]
fn restarting_points_a_waiting_rebuild_at_a_new_marker_read_through_the_applied_slot() {
    let (_store, db) = migrated();
    db.store.on_writer(|connection, call| {
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden()],
        )
        .unwrap();
    });
    let first = rebuilds_waiting(&db)[&garden()].unwrap();
    db.store.on_writer(|connection, call| {
        connection
            .transaction(|connection| {
                restart(connection, call, &db.store.schema, std::time::SystemTime::now())
            })
            .unwrap()
    });
    let marker = db.records().last().unwrap().clone();
    assert_eq!(marker.header.disposition, WriteDisposition::Migration);
    assert_eq!(marker.header.position.number, first.number + 1);
    assert_eq!(marker.header.read_through, applied_slot(&db));
    assert_eq!(rebuilds_waiting(&db)[&garden()], Some(marker.header.position));
    assert_eq!(reloading_audiences(&db), [garden()].into());
    db.close();
}
