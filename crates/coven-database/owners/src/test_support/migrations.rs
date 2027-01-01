//! Stores that a breaking migration has audiences to capture in.

use crate::test_support::lean::insert;
use crate::test_support::TestStore;
use crate::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_format::value::Value as Scalar;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::CircleId;
use coven_merge::{Audience, ColumnValue, Operation};
use std::collections::BTreeMap;

/// Make this database's own device the creator of a store, so a breaking
/// migration has audiences to capture.
pub async fn connect(db: &StoreDatabase) {
    let device = db.local_device().unwrap();
    TestStore::register(db, device, 1);
    let mut state = db.store_state().await.unwrap();
    state.store = Some(coven_database_base::StoreIdentity {
        id: crate::test_support::store_id(),
        name: crate::test_support::STORE_NAME.into(),
        named_at: coven_merge::slot(1),
    });
    db.admin_fixture(
        coven_format::admin::StoreChange::AddDevice {
            name: "Local".into(),
            replaces: None,
            keeps: None,
        },
        state,
        None,
    )
    .await
    .unwrap();
}

pub const MIGRATION_SCHEMA: &str = "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER CHECK(a>=0),b TEXT,parent TEXT REFERENCES rows(id) ON DELETE CASCADE,UNIQUE(audience,b)); CREATE INDEX rows_parent ON rows(parent)";

pub fn migration_tables() -> Vec<SyncedTable> {
    vec![SyncedTable::new("rows", RowIdentity::IndependentUuid).audience_column("audience")]
}

pub fn circle_id() -> CircleId {
    CircleId(uuid::Uuid::from_u128(1))
}

pub fn migration_insert(n: u64, key: usize, audience: Audience) -> WriteRecord {
    let mut write = insert(n, key);
    let key =
        uuid::Uuid::from_u128(0x00000000000040008000000000000000 + key as u128 + 1).to_string();
    let row = &mut write.parts[0].rows[0];
    row.row.key = crate::test_support::text_key(&key);
    row.row.audience = audience.clone();
    let Operation::Insert(cols) = &mut row.change.operation else { unreachable!() };
    cols.get_mut("id").unwrap().value = Scalar::Text(key);
    cols.get_mut("a").unwrap().value = Scalar::Integer(1);
    cols.insert("parent".into(), ColumnValue { value: Scalar::Null, parents: BTreeMap::new() });
    cols.insert(
        "audience".into(),
        ColumnValue { value: Scalar::Text(audience.to_string()), parents: BTreeMap::new() },
    );
    write.parts[0].audience = audience;
    write
}

pub fn setters(loss: &coven_database_base::LostValue) -> Vec<(String, coven_merge::WriteId)> {
    let mut cells: Vec<_> = match &loss.lost {
        coven_database_base::Lost::Cell(cell) => vec![(cell.column.clone(), cell.set_by)],
        coven_database_base::Lost::Row(cells) => {
            cells.iter().map(|c| (c.column.clone(), c.set_by)).collect()
        }
    };
    cells.sort();
    cells
}

pub fn circle_tables() -> Vec<SyncedTable> {
    migration_tables()
}

/// The circle fixture schema, optionally with a droppable column `c`.
pub fn circle_schema(with_c: bool) -> &'static str {
    if with_c {
        "CREATE TABLE rows(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER CHECK(a>=0),b TEXT,parent TEXT REFERENCES rows(id) ON DELETE CASCADE,c TEXT,UNIQUE(audience,b)); CREATE INDEX rows_parent ON rows(parent)"
    } else {
        MIGRATION_SCHEMA
    }
}

/// One circle row setting every column of `circle_schema(true)`.
pub fn circle_row() -> WriteRecord {
    let mut write = migration_insert(0, 0, Audience::Circle(circle_id()));
    let Operation::Insert(columns) = &mut write.parts[0].rows[0].change.operation else {
        unreachable!()
    };
    columns.insert(
        "c".into(),
        ColumnValue { value: Scalar::Text("extra".into()), parents: BTreeMap::new() },
    );
    write
}
