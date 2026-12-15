//! The record a store keeps of each lost cell.
use coven_database::test_support::TestStore;
use coven_database::StoreDatabase;
use coven_database_base::{DbError, WriteId};
use coven_format::{key::encode_key, merge_fields::*, value::Value as WireValue};
use coven_foundation::clock::HANG_GUARD;
use coven_foundation::id_source::DeviceId;
use coven_merge::{ColumnValue, Rule};
use std::collections::{BTreeMap, BTreeSet};

fn setter(number: u64) -> WriteId {
    WriteId { device: DeviceId(u64::MAX), number }
}
fn cell(value: WireValue) -> ColumnValue<WireValue> {
    ColumnValue { value, parents: BTreeMap::new() }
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
    db: &StoreDatabase,
    column: Option<i64>,
    value: Vec<u8>,
    setters: Vec<u8>,
    kind: &str,
    replacement: Vec<u8>,
) {
    db.commit_writer(|sql, _| {
        coven_database_domains::merge::loss_record::insert_note_loss(
            sql,
            key(),
            column,
            value,
            setters,
            kind,
            replacement,
        )
    });
}

#[tokio::test]
async fn corrupt_values_fail_typed_and_live_losses_recover_after_repair() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let mut query = db.subscribe_lost_values();
    assert!(query.next_inline().await.expect("the live query answers").unwrap().is_empty());
    let values: BTreeMap<String, ColumnValue<WireValue>> =
        BTreeMap::from([("title".into(), cell(WireValue::Text("lost".into())))]);
    let setters = BTreeMap::from([("title".into(), setter(1))]);
    let rules = encode_rules(&BTreeSet::from([Rule::DeletedCircle(coven_merge::slot(1))])).unwrap();
    insert(
        &db,
        None,
        encode_columns(&values).unwrap(),
        encode_setters(&BTreeMap::from([("other".into(), setter(1))])).unwrap(),
        "rules",
        rules,
    );
    assert!(matches!(
        tokio::time::timeout(HANG_GUARD, query.next_inline())
            .await
            .unwrap()
            .expect("the live query answers"),
        Err(DbError::DamagedDatabase)
    ));
    db.commit_writer(|sql, _| {
        coven_database_domains::merge::loss_record::replace_setters(
            sql,
            encode_setters(&setters).unwrap(),
        )
    });
    assert_eq!(
        tokio::time::timeout(HANG_GUARD, query.next_inline())
            .await
            .unwrap()
            .expect("the live query answers")
            .unwrap()
            .len(),
        1
    );
    db.commit_writer(|sql, _| coven_database_domains::merge::loss_record::damage_values(sql));
    assert!(matches!(
        query.next_inline().await.expect("the live query answers"),
        Err(DbError::DamagedDatabase)
    ));
    db.commit_writer(|sql, _| coven_database_domains::merge::loss_record::delete_all(sql));
    assert!(query.next_inline().await.expect("the live query answers").unwrap().is_empty());
    db.close().await.unwrap();
}
