use crate::test_support::coven_tables;
use coven_database_base::{DbError, Lost, LostCell, RemovalRule, Replacement};
use coven_format::{
    key::encode_key,
    loss::{Loss, LossCause, LossValues},
    merge_fields::*,
    value::Value as WireValue,
};
use coven_foundation::id_source::{DeviceId, FileId};
use coven_merge::{Cell, ColumnValue, Rule, WriteId};
use sqlive::rusqlite::types::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A loss of a row whose generation was never accepted is stored and stays
/// frozen: the losses' table asks for no generation of the row.
#[test]
fn a_lost_row_does_not_require_an_accepted_generation() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let key =
        encode_key(&[WireValue::Text("f47ac10b-58cc-4372-a567-0e02b2c3d479".into())]).unwrap();
    let write = WriteId { device: DeviceId(u64::MAX), number: u64::MAX };
    let values = BTreeMap::from([(
        "title".into(),
        ColumnValue { value: WireValue::Text("lost".into()), parents: BTreeMap::new() },
    )]);
    let setters = BTreeMap::from([("title".into(), write)]);
    for cause in [1, u32::MAX] {
        sql.execute("INSERT INTO _coven_lost(table_name,key,audience,generation,value,set_by,replacement_kind,replaced_by,frozen) VALUES (?1,?2,?3,?4,?5,?6,'excluded',?7,1)",
            ("notes", &key, "store", 0u64.to_be_bytes().to_vec(), encode_columns(&values).unwrap(), encode_setters(&setters).unwrap(), encode_exclusion(write, cause).unwrap())).unwrap();
        let stored = sql
            .query_row(
                "SELECT replaced_by FROM _coven_lost WHERE id=last_insert_rowid()",
                [],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .unwrap();
        assert_eq!(decode_exclusion(&stored).unwrap().1, cause);
        assert!(sql
            .execute("UPDATE _coven_lost SET frozen=0 WHERE id=last_insert_rowid()", [])
            .is_err());
        assert_eq!(
            sql.query_row("SELECT count(*) FROM _coven_rows", [], |r| r.get::<_, i64>(0)).unwrap(),
            0
        );
    }
}

fn cell(value: WireValue) -> ColumnValue<WireValue> {
    ColumnValue { value, parents: BTreeMap::new() }
}

fn setter(number: u64) -> WriteId {
    WriteId { device: DeviceId(u64::MAX), number }
}

#[test]
fn wrong_column_table_is_a_damaged_database() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    sql.batch("CREATE TABLE notes(title NOT NULL PRIMARY KEY)").unwrap();
    let column =
        coven_database_base::row_queries::frozen_column(&sql, "other_table", "title").unwrap();
    super::insert_note_loss(
        &sql,
        encode_key(&[WireValue::Text("id".into())]).unwrap(),
        Some(column),
        encode_column_value(&cell(WireValue::Null)).unwrap(),
        encode_write_id(&setter(1)).unwrap(),
        "write",
        encode_write_id(&setter(2)).unwrap(),
    );
    let read = super::lost_values(&sql);
    assert!(matches!(read, Err(DbError::DamagedDatabase)), "{read:?}");
}

/// A row has at most one active rules loss; a second is a damaged store,
/// which a read reports as `DamagedDatabase` (§19.3), not a panic.
#[test]
fn a_second_rules_loss_for_one_row_is_damaged_database() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    let key = encode_key(&[WireValue::Text("id".into())]).unwrap();
    let values = BTreeMap::from([("a".to_owned(), cell(WireValue::Integer(1)))]);
    let setters = BTreeMap::from([("a".to_owned(), setter(1))]);
    for _ in 0..2 {
        super::insert_note_loss(
            &sql,
            key.clone(),
            None,
            encode_columns(&values).unwrap(),
            encode_setters(&setters).unwrap(),
            "rules",
            encode_rules(&BTreeSet::from([Rule::OtherAudience])).unwrap(),
        );
    }
    let row =
        coven_merge::RowId { table: "notes".into(), key, audience: coven_merge::Audience::Store };
    assert!(matches!(super::removed(&sql, &row, 0), Err(DbError::DamagedDatabase)));
}

fn key() -> Vec<u8> {
    encode_key(&[
        WireValue::Text("id\0é".into()),
        WireValue::Integer(i64::MIN),
        WireValue::Blob(vec![0, 255]),
    ])
    .unwrap()
}

/// Store a loss as coven does.
fn insert(
    sql: &coven_database_base::sqlite::StoreSql,
    column: Option<i64>,
    value: Vec<u8>,
    setters: Vec<u8>,
    kind: &str,
    replacement: Vec<u8>,
) {
    super::insert_note_loss(sql, key(), column, value, setters, kind, replacement);
}

#[test]
fn losses_preserve_storage_classes_each_setter_and_every_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let sql = coven_tables(&path);
    sql.batch("CREATE TABLE notes(title NOT NULL PRIMARY KEY)").unwrap();
    let title = coven_database_base::row_queries::frozen_column(&sql, "notes", "title").unwrap();
    insert(
        &sql,
        Some(title),
        encode_column_value(&cell(WireValue::Blob(vec![0, 255]))).unwrap(),
        encode_write_id(&setter(u64::MAX)).unwrap(),
        "write",
        encode_write_id(&setter(2)).unwrap(),
    );
    let entry = coven_merge::slot(u64::MAX);
    let values: BTreeMap<String, ColumnValue<WireValue>> = BTreeMap::from([
        ("a".into(), cell(WireValue::Null)),
        ("b".into(), cell(WireValue::Integer(i64::MIN))),
        ("c".into(), cell(WireValue::Real(1.25f64.to_bits()))),
        ("d".into(), cell(WireValue::Text("text\0é".into()))),
        ("e".into(), cell(WireValue::Blob(vec![]))),
    ]);
    let setters: BTreeMap<String, WriteId> = values
        .keys()
        .enumerate()
        .map(|(i, column)| (column.clone(), setter(i as u64 + 1)))
        .collect();
    insert(
        &sql,
        None,
        encode_columns(&values).unwrap(),
        encode_setters(&setters).unwrap(),
        "rules",
        encode_rules(&BTreeSet::from([
            Rule::Check("positive".into()),
            Rule::DeletedCircle(entry),
            Rule::OtherAudience,
        ]))
        .unwrap(),
    );
    insert(
        &sql,
        None,
        encode_columns(&values).unwrap(),
        encode_setters(&setters).unwrap(),
        "excluded",
        encode_exclusion(setter(1), u32::MAX).unwrap(),
    );
    // A dependent change names its failed sources in role order, with repeats.
    let source = |write| coven_format::write_sources::ChangeId {
        write,
        row: coven_merge::RowId {
            table: "notes".into(),
            key: key(),
            audience: coven_merge::Audience::Store,
        },
    };
    insert(
        &sql,
        None,
        encode_columns(&values).unwrap(),
        encode_setters(&setters).unwrap(),
        "dependency",
        coven_format::merge_fields::encode_dependency(
            setter(1),
            &[source(setter(7)), source(setter(7)), source(setter(8))],
        )
        .unwrap(),
    );
    let losses = super::lost_values(&sql).unwrap();
    assert_eq!(losses.len(), 4);
    // Excluded and dependent losses keep old-shape values, frozen (§18.7).
    assert_eq!(
        losses.iter().map(|loss| loss.frozen).collect::<Vec<_>>(),
        [false, false, true, true]
    );
    assert_eq!(
        losses[0].key.values(),
        [Value::Text("id\0é".into()), Value::Integer(i64::MIN), Value::Blob(vec![0, 255])]
    );
    assert_eq!(
        losses[0].lost,
        Lost::Cell(LostCell {
            column: "title".into(),
            value: Value::Blob(vec![0, 255]),
            set_by: setter(u64::MAX)
        })
    );
    assert_eq!(losses[0].replaced_by, Replacement::Write(setter(2)));
    let expected: Vec<_> = [
        Value::Null,
        Value::Integer(i64::MIN),
        Value::Real(1.25),
        Value::Text("text\0é".into()),
        Value::Blob(vec![]),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, value)| LostCell {
        column: char::from(b'a' + i as u8).to_string(),
        value,
        set_by: setter(i as u64 + 1),
    })
    .collect();
    for loss in &losses[1..] {
        assert_eq!(loss.lost, Lost::Row(expected.clone()));
    }
    assert_eq!(
        losses[1].replaced_by,
        Replacement::Rules(vec![
            RemovalRule::Check { constraint: "positive".into() },
            RemovalRule::DeletedCircle { entry },
            RemovalRule::OtherAudience
        ])
    );
    assert_eq!(losses[2].replaced_by, Replacement::SchemaChange { version: u32::MAX });
    let named = |write| coven_database_base::ChangeSource {
        write,
        table: "notes".into(),
        key: losses[3].key.clone(),
        audience: coven_merge::Audience::Store,
    };
    assert_eq!(
        losses[3].replaced_by,
        Replacement::DataDependency {
            write: setter(1),
            sources: vec![named(setter(7)), named(setter(7)), named(setter(8))]
        }
    );
    drop(sql);
    let functions = crate::SqlFunctions::default();
    let read_only = coven_database_base::sqlite::StoreSql::open(
        &path,
        true,
        coven_database_base::app_policy::CovenPolicy::new(&[]),
        &coven_database_base::SqliteSettings::default(),
        &crate::sql::connection_setup::setup(&functions, None),
    )
    .unwrap();
    assert_eq!(super::lost_values(&read_only).unwrap(), losses);
}

#[test]
fn removal_rules_retain_their_identities_without_an_app_schema() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let sql = coven_tables(&path);
    sql.batch("CREATE TABLE notes(title NOT NULL PRIMARY KEY)").unwrap();
    let values = BTreeMap::from([("title".into(), cell(WireValue::Text("lost".into())))]);
    let setters = BTreeMap::from([("title".into(), setter(1))]);
    let rules = BTreeSet::from([
        Rule::ForeignKey(coven_merge::ForeignKey::new(["a", "b"], "parents", ["x", "y"])),
        Rule::ForeignKey(coven_merge::ForeignKey::new(["a", "b"], "other_parents", ["x", "y"])),
        Rule::Unique(coven_merge::UniqueConstraint {
            terms: vec!["lower(title)".into(), "author".into()],
            partial: Some("deleted = 0".into()),
        }),
    ]);
    insert(
        &sql,
        None,
        encode_columns(&values).unwrap(),
        encode_setters(&setters).unwrap(),
        "rules",
        encode_rules(&rules).unwrap(),
    );
    assert_eq!(
        super::lost_values(&sql).unwrap()[0].replaced_by,
        Replacement::Rules(vec![
            RemovalRule::ForeignKey {
                columns: vec!["a".into(), "b".into()],
                parent: "other_parents".into(),
                parent_columns: vec!["x".into(), "y".into()]
            },
            RemovalRule::ForeignKey {
                columns: vec!["a".into(), "b".into()],
                parent: "parents".into(),
                parent_columns: vec!["x".into(), "y".into()]
            },
            RemovalRule::Unique {
                terms: vec!["lower(title)".into(), "author".into()],
                partial: Some("deleted = 0".into())
            },
        ])
    );
}

/// Record each of `files`, which nothing references.
fn record_files(sql: &coven_database_base::sqlite::StoreSql, files: &[FileId]) {
    for file in files {
        sql.execute(
            "INSERT INTO coven_files(id,audience,size,coordinates,namespace)
             VALUES(?1,'store',1,'device 1','files')",
            [file],
        )
        .unwrap();
    }
}

/// A frozen lost row of `notes` whose cells are `files`' ids, by column.
fn late_row(files: &[(&str, FileId)]) -> Loss {
    let cells = files
        .iter()
        .map(|(column, file)| {
            let value = cell(WireValue::Text(file.0.to_string()));
            ((*column).to_owned(), Cell { write: setter(1), value })
        })
        .collect();
    Loss {
        row: coven_merge::RowId {
            table: "notes".into(),
            key: key(),
            audience: coven_merge::Audience::Store,
        },
        generation: 1,
        frozen: true,
        values: LossValues::Row(cells),
        cause: LossCause::Excluded { write: setter(1), version: 2 },
    }
}

fn named(sql: &coven_database_base::sqlite::StoreSql) -> Vec<(FileId, i64)> {
    sql.query("SELECT file,lost FROM _coven_lost_files ORDER BY file", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
    .unwrap()
}

fn listed(sql: &coven_database_base::sqlite::StoreSql) -> Vec<FileId> {
    sql.query("SELECT file FROM _coven_unreferenced_files ORDER BY file", [], |r| r.get(0)).unwrap()
}

fn stored_id(sql: &coven_database_base::sqlite::StoreSql) -> i64 {
    sql.query_row("SELECT id FROM _coven_lost", [], |r| r.get(0)).unwrap()
}

fn file(n: u128) -> FileId {
    FileId(uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 | n))
}

#[test]
fn a_deleted_frozen_lost_value_lists_its_file() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    record_files(&sql, &[file(1)]);
    coven_database_base::store_call::outside_store(|call| {
        super::put(&sql, call, &late_row(&[("a", file(1))]), None).unwrap();
    });
    let id = stored_id(&sql);
    assert_eq!(named(&sql), [(file(1), id)]);
    assert_eq!(listed(&sql), []);
    super::delete(&sql, id).unwrap();
    assert_eq!(named(&sql), []);
    assert_eq!(listed(&sql), [file(1)]);
}

#[test]
fn a_lost_row_without_one_of_its_cells_names_the_files_of_the_others() {
    let directory = tempfile::tempdir().unwrap();
    let sql = coven_tables(&directory.path().join("store.db"));
    record_files(&sql, &[file(1), file(2)]);
    coven_database_base::store_call::outside_store(|call| {
        super::put(&sql, call, &late_row(&[("a", file(1)), ("b", file(2))]), None).unwrap();
        let id = stored_id(&sql);
        assert_eq!(named(&sql), [(file(1), id), (file(2), id)]);
        super::put(&sql, call, &late_row(&[("a", file(1))]), Some(id)).unwrap();
        assert_eq!(named(&sql), [(file(1), id)]);
    });
    assert_eq!(listed(&sql), [file(2)]);
}
