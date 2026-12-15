//! The rows a store lost and a store whose removed note a unique title hides.

use crate::test_support::{count, sql};
use crate::StoreDatabase;
use coven_format::{merge_fields, value::Value};
use coven_merge::{ColumnValue, Rule};
use std::collections::{BTreeMap, BTreeSet};

pub type RemovedRow = (String, BTreeMap<String, ColumnValue<Value>>, BTreeSet<Rule>);

pub fn losses(database: &StoreDatabase) -> Vec<RemovedRow> {
    database.inspect_writer(|db, _| db.query("SELECT table_name,value,replaced_by FROM _coven_lost WHERE column_id IS NULL ORDER BY table_name,key", [], |r| Ok((r.get(0)?, merge_fields::decode_columns(&r.get::<_, Vec<u8>>(1)?).unwrap(), merge_fields::decode_rules(&r.get::<_, Vec<u8>>(2)?).unwrap()))).unwrap())
}

pub async fn hidden_plan_note(db: &StoreDatabase) {
    sql(
        db,
        "INSERT INTO notes VALUES('1','Ideas',NULL); INSERT INTO notes VALUES('3','Plan',NULL)",
    )
    .await
    .unwrap();
    sql(db, "INSERT INTO notes VALUES('2','Draft','1')").await.unwrap();
    crate::test_support::remote_update(db, "notes", "2", &[("title", Value::Text("Plan".into()))])
        .await;
    assert_eq!(count(db, "notes"), 2);
    assert_eq!(losses(db)[0].2, [Rule::Unique(["title"].into())].into());
}
