//! The removed rows a test makes and reads.

use crate::test_support::{count, sql};
use crate::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::merge_fields;
use coven_format::value::Value;
use coven_merge::{ColumnValue, Rule};
use std::collections::{BTreeMap, BTreeSet};

pub fn materialize_deleted(
    db: &crate::StoreDatabase,
    table: &str,
    keys: &[&str],
    circle: coven_foundation::id_source::CircleId,
) -> Result<(), coven_database_base::DbError> {
    db.inspect_writer_schema(|db, call, schema| {
        db.transaction(|db| {
            db.batch("PRAGMA defer_foreign_keys=ON")?;
            let app = coven_database_base::write_rows::AppView::after(db, schema);
            let store = coven_database_domains::merge::merge_store::MergeStore::new(db, call, &app);
            let updates = std::collections::BTreeMap::new();
            let deleted = [(circle, deleting_entry())].into();
            let view = coven_database_domains::history::removal_view::DatabaseRemovalView::new(
                db, call, &store, schema, &app, &updates, &deleted, None,
            )?;
            let rows = keys.iter().map(|key| coven_merge::RowId {
                table: table.into(),
                key: crate::test_support::text_key(key),
                audience: coven_merge::Audience::Circle(circle),
            });
            let result = match coven_merge::recompute(&view, &view, rows, []) {
                Ok(result) => result,
                Err(coven_database_domains::history::removal_view::RemovalFailure::Database(
                    error,
                )) => return Err(error),
                Err(coven_database_domains::history::removal_view::RemovalFailure::Merge(
                    error,
                )) => {
                    panic!("database removal view: {error}")
                }
            };
            coven_database_domains::apply::removal::materialize(
                db,
                call,
                schema,
                &app,
                &view,
                &result,
                &std::collections::BTreeMap::new(),
            )
        })
    })
}

/// A competing title hides the child while its parent remains writable.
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

pub fn deleting_entry() -> coven_database_base::Slot {
    coven_merge::slot(1)
}

pub fn table(name: &str) -> SyncedTable {
    SyncedTable::new(name, RowIdentity::SharedKey)
}

pub type RemovedRow = (String, BTreeMap<String, ColumnValue<Value>>, BTreeSet<Rule>);

pub fn losses(database: &StoreDatabase) -> Vec<RemovedRow> {
    database.inspect_writer(|db, _| db.query("SELECT table_name,value,replaced_by FROM _coven_lost WHERE column_id IS NULL ORDER BY table_name,key", [], |r| Ok((r.get(0)?, merge_fields::decode_columns(&r.get::<_, Vec<u8>>(1)?).unwrap(), merge_fields::decode_rules(&r.get::<_, Vec<u8>>(2)?).unwrap()))).unwrap())
}
