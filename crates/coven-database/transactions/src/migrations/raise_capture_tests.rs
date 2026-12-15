use crate::test_support::{notes, Migrated, MigrationStore, NOTES};
use crate::{Migration, RaiseCapture};
use coven_format::write::WriteDisposition;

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
        Vec::new(),
    )
}

fn queue(db: &Migrated) -> Vec<(u64, Vec<u8>, Option<Vec<u8>>)> {
    db.store.on_writer(|db, _| {
        db.query("SELECT u.number,u.record,k.sealing_keys FROM _coven_uploads u LEFT JOIN _coven_upload_keys k USING(device,number) ORDER BY u.number", [], |r| {
            Ok((coven_database_base::write_encoding::counter(r.get(0)?)?, r.get(1)?, r.get(2)?))
        })
        .unwrap()
    })
}

fn raise_captures(db: &Migrated) -> Vec<RaiseCapture> {
    db.store.on_writer(|connection, call| {
        crate::migrations::raise_capture::captures(connection, call.local_device().unwrap())
            .unwrap()
    })
}

#[test]
fn without_a_store_nothing_is_captured_and_no_raise_is_intended() {
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.sql("INSERT INTO notes VALUES('n','title','body')").unwrap();
    db.close();
    let db = store
        .migrate(notes(), vec![initial(), index(2, coven_database_base::OldWrites::Drop)])
        .open()
        .unwrap();
    assert!(raise_captures(&db).is_empty());
    assert_eq!(raise_captures(&db).first().map_or(0, |c| c.version), 0);
    assert_eq!(db.records()[1].header.disposition, WriteDisposition::Migration);
    db.close();
}

#[test]
fn a_failed_migration_leaves_no_capture() {
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.connect();
    db.sql("INSERT INTO notes VALUES('n','title','body')").unwrap();
    let original = queue(&db);
    db.close();
    assert!(store
        .migrate(
            notes(),
            vec![
                initial(),
                index(2, coven_database_base::OldWrites::Drop),
                Migration::breaking(
                    3,
                    "broken",
                    "CREATE INDEX broken ON missing(x)",
                    coven_database_base::OldWrites::Drop,
                    notes()
                )
            ]
        )
        .open()
        .is_err());
    let db = store.schema(notes(), NOTES).unwrap();
    assert!(raise_captures(&db).is_empty());
    assert_eq!(queue(&db), original);
    db.close();
}
