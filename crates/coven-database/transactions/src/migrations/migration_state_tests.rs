//! A local breaking migration leaves every queued original record as it was
//! authored (§18.5); only the local state and its marker change.
use crate::test_support::{notes, Migrated, MigrationStore, NOTES};
use crate::{Migration, RaiseCapture};
use coven_database_base::DbError;
use coven_database_domains::NewOperation;
use coven_format::{value::Value as WireValue, write::WriteDisposition};
use coven_merge::{RowId, RowState};

fn queued_bytes(db: &Migrated) -> Vec<Vec<u8>> {
    db.store.on_writer(|db, _| {
        db.query("SELECT record FROM _coven_uploads ORDER BY number", [], |r| r.get(0)).unwrap()
    })
}

fn initial() -> Migration {
    Migration::addition(1, "notes", NOTES)
}

fn state(db: &Migrated, row: &RowId) -> RowState<WireValue> {
    db.store.on_writer(|connection, call| {
        let app = coven_database_base::write_rows::AppView::after(connection, &db.store.schema);
        coven_database_domains::merge::merge_store::MergeStore::new(connection, call, &app)
            .row(row)
            .unwrap()
            .state
    })
}

fn raise_captures(db: &Migrated) -> Vec<RaiseCapture> {
    db.store.on_writer(|connection, call| {
        crate::migrations::raise_capture::captures(connection, call.local_device().unwrap())
            .unwrap()
    })
}

fn operations(db: &Migrated) -> Vec<coven_database_domains::OperationRecord> {
    db.store.on_writer(|connection, _| {
        coven_database_domains::sending::operation::read(connection).unwrap()
    })
}

#[test]
fn neither_additions_nor_breaking_changes_touch_queued_records_or_call_converters() {
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.sql("INSERT INTO notes VALUES('42','one','body')").unwrap();
    // A chunked record keeps its bytes as one write.
    db.sql("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1200) INSERT INTO notes SELECT printf('%04d',i),'title',zeroblob(256) FROM n").unwrap();
    let original = queued_bytes(&db);
    assert!(original[1].len() > 4 * coven_format::chunks::CHUNK_SIZE);
    db.close();
    let migrations = || {
        vec![
            initial(),
            Migration::addition(2, "color", "ALTER TABLE notes ADD COLUMN color TEXT"),
            Migration::breaking(
                3,
                "rename",
                "ALTER TABLE notes RENAME COLUMN title TO name",
                coven_database_base::OldWrites::Convert(std::sync::Arc::new(|_| {
                    panic!("a local migration never converts the queue")
                })),
                notes(),
            ),
        ]
    };
    let db = store.migrate(notes(), migrations()).open().unwrap();
    assert_eq!(queued_bytes(&db)[..2], original[..]);
    assert_eq!(db.records()[2].header.disposition, WriteDisposition::Migration);
    db.close();
    let db = store.migrate(notes(), migrations()).open().unwrap();
    assert_eq!(queued_bytes(&db)[..2], original[..]);
    db.close();
}

#[test]
fn removed_and_added_columns_take_new_setters_without_reusing_positions() {
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.sql("INSERT INTO notes VALUES('42','one','body')").unwrap();
    let original = queued_bytes(&db);
    db.close();
    let db = store
        .migrate(
            notes(),
            vec![
                initial(),
                Migration::breaking(
                    2,
                    "replace body",
                    "ALTER TABLE notes DROP COLUMN body; ALTER TABLE notes ADD COLUMN extra TEXT",
                    coven_database_base::OldWrites::Drop,
                    notes(),
                ),
            ],
        )
        .open()
        .unwrap();
    assert_eq!(queued_bytes(&db)[..1], original[..]);
    let queue = db.records();
    let current = state(&db, &queue[0].parts[0].rows[0].row);
    assert!(!current.cells().contains_key("body"));
    assert_eq!(current.cells()["title"].write, queue[0].header.position);
    assert_eq!(current.cells()["extra"].write, queue[1].header.position);
    assert_eq!(current.cells()["extra"].value.value, WireValue::Null);
    db.sql("UPDATE notes SET extra='edited'").unwrap();
    db.close();
}

#[test]
fn additions_around_the_breaking_change_keep_their_distinct_setters() {
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.connect();
    db.sql("INSERT INTO notes VALUES('42','one','body')").unwrap();
    db.close();
    let db = store
        .migrate(
            notes(),
            vec![
                initial(),
                Migration::addition(2, "color", "ALTER TABLE notes ADD COLUMN color TEXT DEFAULT 'blue'"),
                Migration::breaking(3, "rename and index", "ALTER TABLE notes RENAME COLUMN title TO name; CREATE UNIQUE INDEX colors ON notes(color)", coven_database_base::OldWrites::Drop, notes()),
                Migration::addition(4, "length", "ALTER TABLE notes ADD COLUMN length INTEGER DEFAULT 7"),
            ],
        )
        .open()
        .unwrap();
    let actual = db.records();
    // The original record keeps its schema; the batch raises once, to 4.
    assert_eq!(actual[0].header.schema_version, 1);
    assert_eq!(raise_captures(&db).first().map_or(0, |c| c.version), 4);
    let current = state(&db, &actual[0].parts[0].rows[0].row);
    assert!(!current.cells().contains_key("color"));
    assert_eq!(current.cells()["length"].write, actual[1].header.position);
    assert_eq!(
        db.store.on_writer(|sql, _| sql
            .query_row("SELECT color,length FROM notes", [], |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?
            )))
            .unwrap()),
        ("blue".into(), 7)
    );
    db.sql("UPDATE notes SET name='two'").unwrap();
    db.close();
}

#[test]
fn publication_intent_commits_with_the_schema_queue_and_migration_write() {
    let migrations = || {
        vec![
            Migration::addition(1, "notes", NOTES),
            Migration::breaking(
                2,
                "rename",
                "ALTER TABLE notes RENAME COLUMN title TO name",
                coven_database_base::OldWrites::Drop,
                notes(),
            ),
        ]
    };
    let store = MigrationStore::new();
    let db = store.schema(notes(), NOTES).unwrap();
    db.connect();
    db.sql("INSERT INTO notes VALUES('42','title','body')").unwrap();
    let original = db.records();
    db.close();
    assert!(store
        .migrate(notes(), migrations())
        .migration_operation(|_| Err(DbError::ClockOutOfRange))
        .open()
        .is_err());
    let db = store.schema(notes(), NOTES).unwrap();
    assert_eq!(db.schema_version(), 1);
    assert_eq!(db.records(), original);
    assert!(operations(&db).is_empty());
    assert!(raise_captures(&db).is_empty());
    assert_eq!(raise_captures(&db).first().map_or(0, |c| c.version), 0);
    db.close();
    let db = store
        .migrate(notes(), migrations())
        .migration_operation(|version| {
            Ok(NewOperation {
                kind: "test-publication".into(),
                data: version.to_be_bytes().to_vec(),
                started_by: "coven".into(),
                pauses_writes: false,
            })
        })
        .open()
        .unwrap();
    let pending = operations(&db).remove(0);
    assert_eq!(pending.last_step, 1);
    assert_eq!(pending.data, 2u32.to_be_bytes());
    assert_eq!(db.schema_version(), 2);
    assert_eq!(db.records().last().unwrap().header.disposition, WriteDisposition::Migration);
    assert_eq!(raise_captures(&db).len(), 1);
    db.close();
    let db = store
        .migrate(notes(), migrations())
        .migration_operation(|_| panic!("already committed"))
        .open()
        .unwrap();
    assert_eq!(operations(&db)[0].id, pending.id);
    db.close();
}
