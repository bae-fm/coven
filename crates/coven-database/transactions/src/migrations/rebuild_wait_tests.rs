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

fn rebuilds_waiting(db: &Migrated) -> std::collections::BTreeMap<Audience, RebuildWait> {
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

/// Garden waits for its rebuild as a circle that the device starts to read below
/// its version.
fn begin_reading_garden(db: &Migrated) {
    db.store.on_writer(|connection, call| {
        let garden = Below { audience: garden(), newly_readable: true };
        begin::<Record>(
            connection,
            call,
            &db.store.schema,
            std::time::SystemTime::now(),
            &[garden],
        )
        .unwrap();
    });
}

#[test]
fn beginning_a_wait_queues_a_marker_read_through_the_applied_slot_and_gates_the_circle() {
    let (_store, db) = migrated();
    let before = db.records();
    let applied = applied_slot(&db);
    let newest = before.iter().map(|r| r.header.timestamp).max().unwrap();
    begin_reading_garden(&db);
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
    assert_eq!(
        waiting[&garden()],
        RebuildWait { marker: Some(marker.header.position), failed: None }
    );
    assert_eq!(reloading_audiences(&db), [garden()].into());
    assert_eq!(pending_records(&db).len(), 1, "the circle's wait is recorded as a pending record");
    db.close();
}

#[test]
fn a_waiting_raise_captures_the_marker_too() {
    let (_store, db) = migrated();
    let before = raise_captures(&db);
    assert!(!before.is_empty(), "the migration captured the store");
    begin_reading_garden(&db);
    let marker = db.records().last().unwrap().header.position;
    for capture in raise_captures(&db) {
        assert_eq!(capture.through, marker, "no raise goes out ahead of the rebuild's marker");
    }
    db.close();
}

#[test]
fn a_raise_below_the_stores_own_state_keeps_its_marker_and_its_capture() {
    let (_store, db) = migrated();
    let queued = db.records();
    let captures = raise_captures(&db);
    assert!(captures.iter().any(|c| c.audience == Audience::Store));
    db.store.on_writer(|connection, call| {
        let store = Below { audience: Audience::Store, newly_readable: false };
        begin::<Record>(connection, call, &db.store.schema, std::time::SystemTime::now(), &[store])
            .unwrap();
    });
    assert_eq!(db.records().len(), queued.len(), "the migration's marker is the rebuild's");
    let marker = queued.last().unwrap().header.position;
    assert_eq!(
        rebuilds_waiting(&db)[&Audience::Store],
        RebuildWait { marker: Some(marker), failed: None }
    );
    let kept: Vec<_> = raise_captures(&db).into_iter().map(|c| (c.audience, c.through)).collect();
    let before: Vec<_> = captures.into_iter().map(|c| (c.audience, c.through)).collect();
    assert_eq!(kept, before, "the writes after the marker still wait for the raise");
    db.close();
}

#[test]
fn a_reload_replaces_a_rebuild_wait() {
    let (_store, db) = migrated();
    begin_reading_garden(&db);
    db.store.on_writer(|connection, call| {
        coven_database_base::reload_gate::require_reload::<Record>(connection, call, &garden())
            .unwrap();
    });
    assert!(rebuilds_waiting(&db).is_empty());
    assert_eq!(reloading_audiences(&db), [garden()].into());
    db.close();
}

#[test]
fn a_rebuild_that_failed_keeps_its_record_until_the_store_opens() {
    let (_store, db) = migrated();
    begin_reading_garden(&db);
    let marker = rebuilds_waiting(&db)[&garden()].marker.unwrap();
    let waiting = pending_records(&db);
    let failed =
        Record { reason: crate::test_support::pending::Reason::Refused, ..waiting[0].clone() };
    db.store.on_writer(|connection, call| {
        coven_database_base::reload_gate::fail_rebuild(
            connection,
            call,
            &garden(),
            marker,
            &failed,
        )
        .unwrap();
    });
    assert_eq!(rebuilds_waiting(&db)[&garden()].failed, Some(marker));
    assert_eq!(pending_records(&db), [failed]);
    db.store.on_writer(|connection, _| {
        coven_database_base::reload_gate::retry_rebuilds(connection).unwrap();
    });
    assert_eq!(
        rebuilds_waiting(&db)[&garden()],
        RebuildWait { marker: Some(marker), failed: None }
    );
    assert_eq!(pending_records(&db), waiting);
    db.close();
}

#[test]
fn a_breaking_migration_is_one_more_step_of_a_waiting_rebuild() {
    let (store, db) = migrated();
    begin_reading_garden(&db);
    let first = rebuilds_waiting(&db)[&garden()].marker.unwrap();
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
    assert_eq!(rebuilds_waiting(&db)[&garden()].marker, Some(first));
    let steps = db
        .store
        .on_writer(|connection, _| markers(connection, first.device, first.number).unwrap());
    let steps: Vec<_> = steps.into_iter().map(|step| (step.write, step.breaking)).collect();
    assert_eq!(steps, [(first, 2), (marker.header.position, 3)]);
    db.close();
}
