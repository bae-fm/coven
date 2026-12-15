use crate::sql::connection_setup::tests::coven_tables;
use coven_database_base::DbError;
use coven_format::{key::encode_key, merge_fields::*, value::Value as WireValue};
use coven_foundation::id_source::DeviceId;
use coven_merge::{ColumnValue, Rule, WriteId};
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
