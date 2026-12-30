//! What a migration run does to rows, their deletions and their unique constraints:
//! hidden rows deleted at their generation, frozen old names, and renamed unique
//! constraints.

use coven_database::test_support::{count, notes, records, sql, TestStore};
use coven_database::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_format::write::WriteDisposition;
use std::collections::BTreeMap;

fn setters(db: &StoreDatabase, table: &str, key: &str) -> BTreeMap<String, u64> {
    let key = coven_database::test_support::text_key(key);
    db.inspect_writer(|db, _| db.query(&format!("SELECT c.column_name,w.number FROM {cells} v JOIN _coven_columns c ON c.id=v.column_id JOIN _coven_writes w ON w.id=v.write_id JOIN _coven_rows r ON r.id=v.row_id WHERE r.table_name=?1 AND r.key=?2 ORDER BY c.column_name", cells = coven_database_base::internal_schema::CELL_WRITERS_SQL), sqlive::rusqlite::params![table,key], |r| Ok((r.get(0)?, coven_database_base::write_encoding::counter(r.get(1)?)?))).unwrap().into_iter().collect())
}

#[tokio::test]
async fn a_hidden_row_is_deleted_at_its_generation_and_reinsertion_follows_it() {
    use coven_format::{
        value::Value,
        write::{RowChange, WriteHeader, WritePart, WriteRecord},
    };
    use coven_foundation::id_source::DeviceId;
    use coven_merge::{Audience, Change, ColumnValue, Operation, Timestamp, WriteId};
    const INITIAL: &str =
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT CHECK(title<>'bad'),body TEXT)";
    let store = TestStore::new();
    let db = store.schema(notes(), INITIAL).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('n','good','body')").await.unwrap();
    let original = records(&db).remove(0);
    db.receive(original.clone().into()).await.unwrap();
    let id = WriteId { device: DeviceId(99), number: 1 };
    let record = WriteRecord {
        header: WriteHeader {
            position: id,
            timestamp: Timestamp::new(original.header.timestamp.milliseconds() + 1, 0, id.device)
                .unwrap(),
            read_through: 1,
            schema_version: 1,
            disposition: WriteDisposition::Apply,
        },
        parts: vec![WritePart {
            executions: Vec::new(),
            dismissals: Vec::new(),
            audience: Audience::Store,
            rows: vec![RowChange {
                creator: None,
                execution: Default::default(),
                row: original.parts[0].rows[0].row.clone(),
                change: Change {
                    generation: 1,
                    operation: Operation::Update(
                        [(
                            "title".into(),
                            ColumnValue {
                                value: Value::Text("bad".into()),
                                parents: BTreeMap::new(),
                            },
                        )]
                        .into(),
                    ),
                },
                old: BTreeMap::new(),
                sources: coven_format::write_sources::WriteSources {
                    generation: Some(coven_format::write_sources::ChangeId {
                        write: original.header.position,
                        row: original.parts[0].rows[0].row.clone(),
                    }),
                    setters: [(
                        "title".into(),
                        coven_format::write_sources::CellSource {
                            change: coven_format::write_sources::ChangeId {
                                write: original.header.position,
                                row: original.parts[0].rows[0].row.clone(),
                            },
                            column: "title".into(),
                        },
                    )]
                    .into(),
                },
            }],
        }],
    };
    db.receive(record.into()).await.unwrap();
    assert_eq!(count(&db, "notes"), 0);
    let lost = db.lost_values().await.unwrap();
    assert_eq!(lost.len(), 1);
    db.close().await.unwrap();
    let migrations = || {
        vec![Migration::addition(1, "initial", INITIAL),Migration::breaking(2, "drop check", "DROP TABLE notes; CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT,body TEXT)", coven_database_base::OldWrites::Drop, notes())]
    };
    let db = store.builder(notes(), migrations()).open().await.unwrap();
    // The migration write deletes the hidden row at its generation and keeps
    // its written values and setters in one frozen loss (§18.7).
    let migrated = db.lost_values().await.unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(
        migrated[0].replaced_by,
        coven_database_base::Replacement::SchemaChange { version: 2 }
    );
    assert_eq!(
        (&migrated[0].table, &migrated[0].key, &migrated[0].lost),
        (&lost[0].table, &lost[0].key, &lost[0].lost)
    );
    assert_eq!(count(&db, "_coven_rows"), 2, "both generations stay");
    let cells = format!("{} w", coven_database_base::internal_schema::CELL_WRITERS_SQL);
    for table in ["notes", cells.as_str(), "_coven_references", "_coven_claims"] {
        assert_eq!(count(&db, table), 0, "{table}");
    }
    sql(&db, "INSERT INTO notes VALUES('n','new','new')").await.unwrap();
    assert_same_loss_values(&db.lost_values().await.unwrap(), &migrated);
    assert_eq!(records(&db).last().unwrap().parts[0].rows[0].change.generation, 2);
    db.close().await.unwrap();
    let db = store.builder(notes(), migrations()).open().await.unwrap();
    assert_same_loss_values(&db.lost_values().await.unwrap(), &migrated);
    sql(&db, "UPDATE notes SET title='later'").await.unwrap();
    assert_eq!(count(&db, "notes"), 1);
    let historical = db.lost_values().await.unwrap();
    db.dismiss_lost_values(&historical).await.unwrap();
    assert!(db.lost_values().await.unwrap().is_empty());
    assert_eq!(count(&db, "notes"), 1);
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_deleted_hidden_row_freezes_old_names_and_its_delete_reads_the_cell_loss() {
    const INITIAL: &str =
        "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,title TEXT CHECK(title<>'bad'),body TEXT)";
    let store = TestStore::new();
    let db = store.schema(notes(), INITIAL).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('removed','good','body'),('live','good','body')")
        .await
        .unwrap();
    let original = records(&db).remove(0);
    db.receive(original.clone().into()).await.unwrap();
    sql(&db, "UPDATE notes SET title='concurrent' WHERE id='removed'").await.unwrap();
    let latest = records(&db).pop().unwrap();
    let remote =
        downloaded_update(original, "removed", latest.header.timestamp, &[("title", "bad")]);
    db.receive(remote.into()).await.unwrap();
    let lost = db.lost_values().await.unwrap();
    assert_eq!(lost.len(), 2);
    db.close().await.unwrap();
    let db = store.builder(vec![SyncedTable::new("renamed",RowIdentity::SharedKey)],vec![Migration::addition(1, "initial", INITIAL),Migration::breaking(2, "rename", "ALTER TABLE notes RENAME TO renamed; ALTER TABLE renamed RENAME COLUMN title TO name", coven_database_base::OldWrites::Drop, vec![SyncedTable::new("notes",RowIdentity::SharedKey)])]).open().await.unwrap();
    let removed = lost
        .iter()
        .find(|loss| matches!(loss.replaced_by, coven_database_base::Replacement::Rules(_)))
        .unwrap();
    let cell = lost
        .iter()
        .find(|loss| matches!(loss.replaced_by, coven_database_base::Replacement::Write(_)))
        .unwrap();
    // The migration write read the concurrent title, so its delete
    // acknowledges that cell loss; the frozen whole-row loss keeps the old
    // table and column names (§8.3, §18.7).
    let check = |migrated: Vec<coven_database_base::LostValue>| {
        assert_eq!(migrated.len(), 1);
        assert_eq!(
            migrated[0].replaced_by,
            coven_database_base::Replacement::SchemaChange { version: 2 }
        );
        assert_eq!(
            (&migrated[0].table, &migrated[0].key, &migrated[0].lost),
            (&removed.table, &removed.key, &removed.lost)
        );
        assert!(cell.table == "notes");
    };
    check(db.lost_values().await.unwrap());
    assert_eq!(setters(&db, "renamed", "live")["name"], 1);
    assert!(setters(&db, "renamed", "removed").is_empty());
    sql(&db, "UPDATE renamed SET name='later' WHERE id='live'").await.unwrap();
    check(db.lost_values().await.unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn a_renamed_unique_constraint_replaces_the_dropped_columns_constraint() {
    const INITIAL: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,x TEXT,y TEXT); CREATE UNIQUE INDEX x_index ON notes(x); CREATE UNIQUE INDEX y_index ON notes(y)";
    let store = TestStore::new();
    let db = store.schema(notes(), INITIAL).await.unwrap();
    sql(&db, "INSERT INTO notes VALUES('a','x','y'),('b','other-x','other-y')").await.unwrap();
    let original = records(&db).remove(0);
    db.receive(original.clone().into()).await.unwrap();
    let timestamp = original.header.timestamp;
    let remote = downloaded_update(original, "b", timestamp, &[("x", "x"), ("y", "y")]);
    db.receive(remote.into()).await.unwrap();
    assert_eq!(count(&db, "_coven_constraints"), 2);
    let original = db.inspect_writer(|db, _| {
        db.query_row(
            "SELECT id FROM _coven_constraints WHERE identity=?1",
            [coven_format::merge_fields::encode_unique_constraint(&["x"].into()).unwrap()],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    });
    let lost = db.lost_values().await.unwrap();
    db.close().await.unwrap();
    let db = store.builder(notes(),vec![Migration::addition(1, "initial", INITIAL),Migration::breaking(2, "replace column", "DROP INDEX y_index; ALTER TABLE notes DROP COLUMN y; ALTER TABLE notes RENAME COLUMN x TO y", coven_database_base::OldWrites::Drop, notes())]).open().await.unwrap();
    // The losing row is deleted at its generation; its frozen loss keeps the
    // old x and y values with their setters (§18.7).
    let migrated = db.lost_values().await.unwrap();
    assert_eq!(migrated.len(), 1);
    assert_eq!(
        migrated[0].replaced_by,
        coven_database_base::Replacement::SchemaChange { version: 2 }
    );
    assert_eq!(
        (&migrated[0].table, &migrated[0].key, &migrated[0].lost),
        (&lost[0].table, &lost[0].key, &lost[0].lost)
    );
    assert_eq!(count(&db, "_coven_constraints"), 1);
    db.inspect_writer(|db, _| {
        let (id, identity) = db
            .query_row("SELECT id,identity FROM _coven_constraints", [], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
            })
            .unwrap();
        assert_eq!(id, original);
        assert_eq!(
            coven_format::merge_fields::decode_unique_constraint(&identity).unwrap(),
            ["y"].into()
        );
    });
    assert_eq!(count(&db, "notes"), 1);
    db.close().await.unwrap();
}

fn downloaded_update(
    mut original: coven_format::write::WriteRecord,
    key: &str,
    after: coven_merge::Timestamp,
    columns: &[(&str, &str)],
) -> coven_format::write::WriteRecord {
    use coven_format::value::Value;
    use coven_foundation::id_source::DeviceId;
    use coven_merge::{Change, ColumnValue, Operation, Timestamp, WriteId};
    let past = original.header.position;
    let id = WriteId { device: DeviceId(99), number: 1 };
    original.header.position = id;
    original.header.timestamp = Timestamp::new(after.milliseconds() + 1, 0, id.device).unwrap();
    original.header.read_through = past.number;
    let key = coven_database::test_support::text_key(key);
    original.parts[0].rows.retain(|row| row.row.key == key);
    assert_eq!(original.parts[0].rows.len(), 1);
    let row = &mut original.parts[0].rows[0];
    row.change = Change {
        generation: row.change.generation + 1,
        operation: Operation::Update(
            columns
                .iter()
                .map(|(name, value)| {
                    (
                        (*name).into(),
                        ColumnValue {
                            value: Value::Text((*value).into()),
                            parents: BTreeMap::new(),
                        },
                    )
                })
                .collect(),
        ),
    };
    row.old.clear();
    row.sources.generation =
        Some(coven_format::write_sources::ChangeId { write: past, row: row.row.clone() });
    row.sources.setters = columns
        .iter()
        .map(|(column, _)| {
            (
                (*column).into(),
                coven_format::write_sources::CellSource {
                    change: row.sources.generation.clone().unwrap(),
                    column: (*column).into(),
                },
            )
        })
        .collect();
    original
}

fn assert_same_loss_values(
    actual: &[coven_database_base::LostValue],
    expected: &[coven_database_base::LostValue],
) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(
            (&actual.table, &actual.key, &actual.lost, &actual.replaced_by),
            (&expected.table, &expected.key, &expected.lost, &expected.replaced_by)
        );
    }
}
